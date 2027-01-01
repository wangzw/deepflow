package registry_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/registry"
)

var externalSentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrRegistrationRefused,
	external.ErrUnknownForge, external.ErrTokenInvalid, external.ErrRateLimited,
	external.ErrUnreachable, external.ErrUnknown, external.ErrNotFound,
	external.ErrRejected, external.ErrMismatch, external.ErrNotApplied,
}

// repoOf returns the forge repository of a test project.
func repoOf(p external.Project) forge.RepoInfo {
	return forge.RepoInfo{ID: "id-" + p.Name, Path: "owner/" + p.Name, DefaultBranch: p.DefaultBranch}
}

// remoteOf returns the origin remote of a test project on the forge at url.
func remoteOf(url string, p external.Project) string {
	return url + "/owner/" + p.Name + ".git"
}

// TestNewValidatesOptions checks that New accepts complete options and names
// every problem of incomplete ones in one error.
func TestNewValidatesOptions(t *testing.T) {
	r := newRig(t)
	if _, err := registry.New(r.options()); err != nil {
		t.Fatalf("New(valid options) = %v", err)
	}
	dup := forgetest.NewForge(forgeURL, r.clock)
	withProblems := r.options(nil, dup)
	withProblems.ProjectRoots = []string{"projects", "/srv/../projects", ""}
	withProblems.MemoryRoot = "memory"
	uncleanMemory := r.options()
	uncleanMemory.MemoryRoot = r.memoryRoot + "/./m"

	for _, tc := range []struct {
		name string
		o    registry.Options
		want []string
	}{
		{"empty", registry.Options{}, []string{
			"no store", "no tokens", "no credentials", "no clock", "no forge",
			"no project root", "memory root is empty",
		}},
		{"forges and directories", withProblems, []string{
			"forge 1 is nil", "two forges with URL " + forgeURL,
			`project root "projects" is not absolute`, `project root "/srv/../projects" is not clean`,
			"project root is empty", `memory root "memory" is not absolute`,
		}},
		{"unclean memory root", uncleanMemory, []string{`memory root "` + uncleanMemory.MemoryRoot + `" is not clean`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg, err := registry.New(tc.o)
			if err == nil || reg != nil {
				t.Fatalf("New = %v, %v; want an error", reg, err)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not name %q", err, w)
				}
			}
		})
	}
}

// TestMethodsNeedTenant checks that every method but the wait for change
// refuses a context without a tenant with an error outside external's
// sentinels and calls nothing.
func TestMethodsNeedTenant(t *testing.T) {
	r := newRig(t)
	id := ids.New[ids.ProjectID]()
	for name, call := range map[string]func(context.Context) error{
		"Confirm":        func(ctx context.Context) error { return r.reg.Confirm(ctx, id) },
		"Withdraw":       func(ctx context.Context) error { return r.reg.Withdraw(ctx, id) },
		"SetObservation": func(ctx context.Context) error { return r.reg.SetObservation(ctx, id, time.Minute) },
		"Project": func(ctx context.Context) error {
			_, err := r.reg.Project(ctx, nil, id)
			return err
		},
		"ProjectByName": func(ctx context.Context) error {
			_, err := r.reg.ProjectByName(ctx, nil, "name")
			return err
		},
		"ListProjects": func(ctx context.Context) error {
			_, err := r.reg.ListProjects(ctx, nil)
			return err
		},
		"RemoteURL": func(ctx context.Context) error {
			_, err := r.reg.RemoteURL(ctx, nil, id)
			return err
		},
		"ForgeGuide": func(ctx context.Context) error {
			_, err := r.reg.ForgeGuide(ctx, nil, id)
			return err
		},
		"BranchURL": func(ctx context.Context) error {
			_, err := r.reg.BranchURL(ctx, nil, id, "main")
			return err
		},
		"Forges": func(ctx context.Context) error {
			_, err := r.reg.Forges(ctx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call(context.Background())
			if err == nil {
				t.Fatal("no error without a tenant")
			}
			for _, s := range externalSentinels {
				if errors.Is(err, s) {
					t.Errorf("error %v matches %v", err, s)
				}
			}
		})
	}
	if calls := r.store.callLog(); len(calls) != 0 {
		t.Errorf("store calls = %v, want none", calls)
	}
	if calls := r.creds.called(); len(calls) != 0 || r.tokens.RefreshCalls() != 0 {
		t.Errorf("credential calls = %v, token refreshes = %d; want none", calls, r.tokens.RefreshCalls())
	}
	if entries, err := os.ReadDir(r.memoryRoot); err != nil || len(entries) != 0 {
		t.Errorf("memory root holds %v (%v), want nothing", entries, err)
	}
}

// TestConfirmCreatesMemoryDirFirst checks that Confirm creates the memory
// directory before the store confirms, at the clock's instant, and that a
// directory it cannot create or an unknown project leaves the store alone.
func TestConfirmCreatesMemoryDirFirst(t *testing.T) {
	t.Run("first registration", func(t *testing.T) {
		r := newRig(t)
		p := r.project("one")
		p.MemoryDir = filepath.Join(r.memoryRoot, "nested", string(p.ID))
		r.store.addPending(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
		var seenMode os.FileMode
		r.store.onCall(mConfirm, func() {
			if info, err := os.Stat(p.MemoryDir); err == nil && info.IsDir() {
				seenMode = info.Mode().Perm()
			}
		})
		if err := r.reg.Confirm(r.ctx, p.ID); err != nil {
			t.Fatalf("Confirm = %v", err)
		}
		if seenMode != 0o700 {
			t.Errorf("memory directory mode when the store confirmed = %v, want 0700", seenMode)
		}
		calls := r.store.callsTo(mConfirm)
		if len(calls) != 1 || !calls[0].at.Equal(start) || calls[0].at.Location() != time.UTC {
			t.Errorf("store Confirm calls = %v, want one at %v", calls, start)
		}
		if got, err := r.reg.Project(r.ctx, nil, p.ID); err != nil || got.Pending {
			t.Errorf("Project after Confirm = %+v, %v; want confirmed", got, err)
		}
	})

	t.Run("file in its place", func(t *testing.T) {
		r := newRig(t)
		p := r.project("one")
		r.store.addPending(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
		if err := os.WriteFile(p.MemoryDir, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := r.reg.Confirm(r.ctx, p.ID); err == nil {
			t.Fatal("Confirm over a file succeeded")
		}
		if calls := r.store.callsTo(mConfirm); len(calls) != 0 {
			t.Errorf("store Confirm calls = %v, want none", calls)
		}
	})

	t.Run("outside the memory root", func(t *testing.T) {
		r := newRig(t)
		p := r.project("one")
		p.MemoryDir = filepath.Join(t.TempDir(), string(p.ID))
		r.store.addPending(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
		if err := r.reg.Confirm(r.ctx, p.ID); err == nil {
			t.Fatal("Confirm outside the memory root succeeded")
		}
		if _, err := os.Stat(p.MemoryDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("memory directory outside the root: %v, want not created", err)
		}
		if calls := r.store.callsTo(mConfirm); len(calls) != 0 {
			t.Errorf("store Confirm calls = %v, want none", calls)
		}
	})

	t.Run("already confirmed", func(t *testing.T) {
		r := newRig(t)
		p := r.project("one")
		r.store.addProject(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
		if err := r.reg.Confirm(r.ctx, p.ID); err != nil {
			t.Fatalf("Confirm = %v, want nil", err)
		}
		if info, err := os.Stat(p.MemoryDir); err != nil || !info.IsDir() {
			t.Errorf("memory directory: %v, want a directory", err)
		}
	})

	t.Run("unknown project", func(t *testing.T) {
		r := newRig(t)
		if err := r.reg.Confirm(r.ctx, ids.New[ids.ProjectID]()); !errors.Is(err, external.ErrProjectNotFound) {
			t.Fatalf("Confirm = %v, want ErrProjectNotFound", err)
		}
		if entries, err := os.ReadDir(r.memoryRoot); err != nil || len(entries) != 0 {
			t.Errorf("memory root holds %v (%v), want nothing", entries, err)
		}
		if calls := r.store.callsTo(mConfirm); len(calls) != 0 {
			t.Errorf("store Confirm calls = %v, want none", calls)
		}
	})
}

// TestConfirmErrorsNameNoMemoryRoot checks that Confirm's failures on the
// memory directory name the project but neither the memory root nor the
// memory directory, in their texts and causes, and that a failure of the file
// system keeps its category.
func TestConfirmErrorsNameNoMemoryRoot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *rig, p *external.Project) (*registry.Registry, string)
		cause error
	}{
		{"memory directory outside the memory root", func(t *testing.T, r *rig, p *external.Project) (*registry.Registry, string) {
			p.MemoryDir = filepath.Join(t.TempDir(), string(p.ID))
			return r.reg, r.memoryRoot
		}, nil},
		{"memory root that cannot be opened", func(t *testing.T, r *rig, p *external.Project) (*registry.Registry, string) {
			o := r.options()
			o.MemoryRoot = filepath.Join(t.TempDir(), "missing")
			p.MemoryDir = filepath.Join(o.MemoryRoot, string(p.ID))
			reg, err := registry.New(o)
			if err != nil {
				t.Fatal(err)
			}
			return reg, o.MemoryRoot
		}, fs.ErrNotExist},
		{"memory directory that cannot be created", func(t *testing.T, r *rig, p *external.Project) (*registry.Registry, string) {
			if err := os.WriteFile(p.MemoryDir, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			return r.reg, r.memoryRoot
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			p := r.project("alpha")
			reg, memoryRoot := tc.setup(t, r, &p)
			r.store.addPending(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
			err := reg.Confirm(r.ctx, p.ID)
			wantNoPath(t, err, "", memoryRoot, p.MemoryDir)
			if !strings.Contains(err.Error(), p.Name) {
				t.Errorf("error %q does not name the project %s", err, p.Name)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("error %v does not match %v", err, tc.cause)
			}
			if calls := r.store.callsTo(mConfirm); len(calls) != 0 {
				t.Errorf("store Confirm calls = %v, want none", calls)
			}
		})
	}
}

// TestWithdraw checks that Withdraw drops a pending registration, keeps a
// confirmed project, accepts an id with nothing pending and returns the
// store's error unchanged.
func TestWithdraw(t *testing.T) {
	r := newRig(t)
	first := r.project("first")
	r.store.addPending(r.ctx, first, forgeURL, repoOf(first), remoteOf(forgeURL, first))
	if err := r.reg.Withdraw(r.ctx, first.ID); err != nil {
		t.Fatalf("Withdraw(first registration) = %v", err)
	}
	if _, err := r.reg.Project(r.ctx, nil, first.ID); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Project after Withdraw = %v, want ErrProjectNotFound", err)
	}

	confirmed := r.project("confirmed")
	r.store.addProject(r.ctx, confirmed, forgeURL, repoOf(confirmed), remoteOf(forgeURL, confirmed))
	update := confirmed
	update.Name = "renamed"
	if err := r.store.SavePending(r.ctx, update, remoteOf(forgeURL, update), forgeURL, repoOf(confirmed), false, start); err != nil {
		t.Fatal(err)
	}
	if err := r.reg.Withdraw(r.ctx, confirmed.ID); err != nil {
		t.Fatalf("Withdraw(update) = %v", err)
	}
	if r.store.hasPending(r.ctx, confirmed.ID) {
		t.Error("the update is still pending")
	}
	if got, err := r.reg.Project(r.ctx, nil, confirmed.ID); err != nil || got != confirmed {
		t.Errorf("Project after Withdraw = %+v, %v; want %+v", got, err, confirmed)
	}

	if err := r.reg.Withdraw(r.ctx, ids.New[ids.ProjectID]()); err != nil {
		t.Errorf("Withdraw(nothing pending) = %v, want nil", err)
	}

	boom := errors.New("store down")
	r.store.failNext(mDeletePending, boom)
	if err := r.reg.Withdraw(r.ctx, first.ID); !errors.Is(err, boom) || err.Error() != boom.Error() {
		t.Errorf("Withdraw with a failing store = %v, want %v", err, boom)
	}
}

// TestSetObservation checks the interval validation and that confirmed
// projects and pending first registrations take the interval.
func TestSetObservation(t *testing.T) {
	r := newRig(t)
	confirmed := r.project("confirmed")
	r.store.addProject(r.ctx, confirmed, forgeURL, repoOf(confirmed), remoteOf(forgeURL, confirmed))
	first := r.project("first")
	r.store.addPending(r.ctx, first, forgeURL, repoOf(first), remoteOf(forgeURL, first))

	for _, d := range []time.Duration{0, -time.Second} {
		if err := r.reg.SetObservation(r.ctx, confirmed.ID, d); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("SetObservation(%v) = %v, want ErrInvalid", d, err)
		}
	}
	if calls := r.store.callsTo(mSetInterval); len(calls) != 0 {
		t.Errorf("store SetInterval calls = %v after invalid intervals, want none", calls)
	}
	for _, p := range []external.Project{confirmed, first} {
		if err := r.reg.SetObservation(r.ctx, p.ID, 5*time.Minute); err != nil {
			t.Errorf("SetObservation(%s) = %v", p.Name, err)
		}
		if got := r.store.interval(r.ctx, p.ID); got != 5*time.Minute {
			t.Errorf("interval of %s = %v, want 5m", p.Name, got)
		}
	}
	if err := r.reg.SetObservation(r.ctx, ids.New[ids.ProjectID](), time.Minute); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("SetObservation(unknown) = %v, want ErrProjectNotFound", err)
	}
}

// TestQueriesPassCallerTx checks that the queries hand the caller's
// transaction to the store and that an empty name is ErrInvalid.
func TestQueriesPassCallerTx(t *testing.T) {
	r := newRig(t)
	p := r.project("one")
	r.store.addProject(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
	tx := &gorm.DB{}
	for method, call := range map[string]func() error{
		mProject: func() error {
			_, err := r.reg.Project(r.ctx, tx, p.ID)
			return err
		},
		mProjectByName: func() error {
			_, err := r.reg.ProjectByName(r.ctx, tx, p.Name)
			return err
		},
		mListProjects: func() error {
			_, err := r.reg.ListProjects(r.ctx, tx)
			return err
		},
		mRemoteURL: func() error {
			_, err := r.reg.RemoteURL(r.ctx, tx, p.ID)
			return err
		},
		mProjectRepo: func() error {
			_, err := r.reg.ForgeGuide(r.ctx, tx, p.ID)
			return err
		},
	} {
		if err := call(); err != nil {
			t.Errorf("%s: %v", method, err)
		}
		calls := r.store.callsTo(method)
		if len(calls) != 1 || calls[0].tx != tx {
			t.Errorf("store %s calls = %v, want one with the caller's tx", method, calls)
		}
	}

	if _, err := r.reg.BranchURL(r.ctx, tx, p.ID, "main"); err != nil {
		t.Errorf("BranchURL: %v", err)
	}
	if calls := r.store.callsTo(mProjectRepo); len(calls) != 2 || calls[1].tx != tx {
		t.Errorf("store %s calls after BranchURL = %v, want the second with the caller's tx", mProjectRepo, calls)
	}

	before := len(r.store.callLog())
	if _, err := r.reg.ProjectByName(r.ctx, tx, ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("ProjectByName(\"\") = %v, want ErrInvalid", err)
	}
	if after := len(r.store.callLog()); after != before {
		t.Errorf("ProjectByName(\"\") reached the store")
	}
}

// TestForgeGuide checks that ForgeGuide gives the repository paragraph of the
// project's forge and fails for a forge no longer configured or an unknown
// project.
func TestForgeGuide(t *testing.T) {
	const otherURL = "https://other.test"
	other := forgetest.NewForge(otherURL, nil)
	r := newRig(t, other)
	onOther := r.project("on-other")
	r.store.addProject(r.ctx, onOther, otherURL, repoOf(onOther), remoteOf(otherURL, onOther))
	first := r.project("first")
	r.store.addPending(r.ctx, first, forgeURL, repoOf(first), remoteOf(forgeURL, first))
	gone := r.project("gone")
	r.store.addProject(r.ctx, gone, "https://gone.test", repoOf(gone), remoteOf("https://gone.test", gone))

	onOtherRepo, firstRepo := repoOf(onOther), repoOf(first)
	for _, tc := range []struct {
		p    external.Project
		want string
	}{
		{onOther, other.Guide(&onOtherRepo)},
		{first, r.forge.Guide(&firstRepo)},
	} {
		if got, err := r.reg.ForgeGuide(r.ctx, nil, tc.p.ID); err != nil || got != tc.want {
			t.Errorf("ForgeGuide(%s) = %q, %v; want %q", tc.p.Name, got, err, tc.want)
		}
	}
	if _, err := r.reg.ForgeGuide(r.ctx, nil, gone.ID); !errors.Is(err, external.ErrUnknownForge) {
		t.Errorf("ForgeGuide(forge not configured) = %v, want ErrUnknownForge", err)
	}
	if _, err := r.reg.ForgeGuide(r.ctx, nil, ids.New[ids.ProjectID]()); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("ForgeGuide(unknown) = %v, want ErrProjectNotFound", err)
	}
}

// TestBranchURL checks that BranchURL forms the link from the registration
// of a confirmed project, a pending first registration and a project on a
// second forge, and fails for an unknown project, a forge no longer
// configured and an empty branch.
func TestBranchURL(t *testing.T) {
	const otherURL = "https://other.test"
	other := forgetest.NewForge(otherURL, nil)
	r := newRig(t, other)
	confirmed := r.project("confirmed")
	r.store.addProject(r.ctx, confirmed, forgeURL, repoOf(confirmed), remoteOf(forgeURL, confirmed))
	first := r.project("first")
	r.store.addPending(r.ctx, first, forgeURL, repoOf(first), remoteOf(forgeURL, first))
	onOther := r.project("on-other")
	r.store.addProject(r.ctx, onOther, otherURL, repoOf(onOther), remoteOf(otherURL, onOther))
	gone := r.project("gone")
	r.store.addProject(r.ctx, gone, "https://gone.test", repoOf(gone), remoteOf("https://gone.test", gone))

	for _, tc := range []struct {
		p      external.Project
		branch string
		want   string
	}{
		{confirmed, "main", forgeURL + "/owner/confirmed/tree/main"},
		{first, "release/1.0", forgeURL + "/owner/first/tree/release/1.0"},
		{onOther, "feat x", otherURL + "/owner/on-other/tree/feat%20x"},
	} {
		if got, err := r.reg.BranchURL(r.ctx, nil, tc.p.ID, tc.branch); err != nil || got != tc.want {
			t.Errorf("BranchURL(%s, %q) = %q, %v; want %q", tc.p.Name, tc.branch, got, err, tc.want)
		}
	}
	if _, err := r.reg.BranchURL(r.ctx, nil, gone.ID, "main"); !errors.Is(err, external.ErrUnknownForge) {
		t.Errorf("BranchURL(forge not configured) = %v, want ErrUnknownForge", err)
	}
	if _, err := r.reg.BranchURL(r.ctx, nil, ids.New[ids.ProjectID](), "main"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("BranchURL(unknown) = %v, want ErrProjectNotFound", err)
	}
	before := len(r.store.callLog())
	if _, err := r.reg.BranchURL(r.ctx, nil, confirmed.ID, ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("BranchURL(empty branch) = %v, want ErrInvalid", err)
	}
	if after := len(r.store.callLog()); after != before {
		t.Errorf("BranchURL(empty branch) reached the store")
	}
}

// TestForges checks that Forges lists the configured forges in their order
// with their URL, tool and forge-level paragraph.
func TestForges(t *testing.T) {
	other := forgetest.NewForge("https://other.test", nil)
	r := newRig(t, other)
	got, err := r.reg.Forges(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []external.Forge{
		{URL: r.forge.URL(), CLI: r.forge.CLI(), Guide: r.forge.Guide(nil)},
		{URL: other.URL(), CLI: other.CLI(), Guide: other.Guide(nil)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Forges = %+v, want %+v", got, want)
	}
}

// TestWaitChangeDelegates checks that the registry's wait for change follows
// the store's sequence.
func TestWaitChangeDelegates(t *testing.T) {
	r := newRig(t)
	seen := r.reg.ChangeSeq()
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	done := make(chan uint64, 1)
	go func() {
		n, err := r.reg.WaitChange(ctx, seen)
		if err != nil {
			t.Errorf("WaitChange = %v", err)
		}
		done <- n
	}()
	r.store.bump()
	if n := <-done; n <= seen || n != r.store.seq.ChangeSeq() || r.reg.ChangeSeq() != n {
		t.Errorf("WaitChange = %d after a bump from %d; ChangeSeq = %d", n, seen, r.reg.ChangeSeq())
	}
}
