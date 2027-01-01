package cred

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
)

const (
	tenantA tenant.ID = "t1"
	tenantB tenant.ID = "t2"
)

const (
	mList    = credfake.MethodList
	mCreate  = credfake.MethodCreate
	mReplace = credfake.MethodReplace
	mEnable  = credfake.MethodEnable
	mDisable = credfake.MethodDisable
	mHold    = credfake.MethodHold
	mValue   = credfake.MethodValue
)

type fixture struct {
	t    *testing.T
	fake *credfake.Fake
	s    *Service
	dir  string
	ctx  context.Context
}

func newFixture(t *testing.T, opts ...Option) *fixture {
	t.Helper()
	fake := credfake.New()
	dir := t.TempDir()
	return &fixture{
		t:    t,
		fake: fake,
		s:    New(exec.Options{CredentialDir: dir}, fake.Credentials(), fake.Uses(), opts...),
		dir:  dir,
		ctx:  tenanttest.Enter(t, context.Background(), tenantA),
	}
}

// useDir points the service at dir, keeping the credential module.
func (x *fixture) useDir(dir string, opts ...Option) {
	x.s = New(exec.Options{CredentialDir: dir}, x.fake.Credentials(), x.fake.Uses(), opts...)
}

func (x *fixture) write(name, content string) {
	x.t.Helper()
	if err := os.WriteFile(filepath.Join(x.dir, name), []byte(content), 0o600); err != nil {
		x.t.Fatal(err)
	}
}

func (x *fixture) register(ctx context.Context, name, value string) credential.Credential {
	x.t.Helper()
	c, err := x.fake.Credentials().Create(ctx, credential.Spec{
		Name: "named:" + name, Kind: "static", Fields: map[string][]byte{"value": []byte(value)},
	})
	if err != nil {
		x.t.Fatal(err)
	}
	return c
}

func (x *fixture) disable(c credential.Credential) {
	x.t.Helper()
	if err := x.fake.Credentials().Disable(x.ctx, c.ID); err != nil {
		x.t.Fatal(err)
	}
}

func (x *fixture) stored(tn tenant.ID, name string) (credfake.Stored, bool) {
	for _, s := range x.fake.Stored() {
		if s.Tenant == tn && s.Credential.Name == "named:"+name {
			return s, true
		}
	}
	return credfake.Stored{}, false
}

// wantStored checks the tenant-owned static credential of name: its value
// and why it is unavailable.
func (x *fixture) wantStored(tn tenant.ID, name, value string, unavailable credential.Unavailable) credfake.Stored {
	x.t.Helper()
	s, ok := x.stored(tn, name)
	if !ok {
		x.t.Fatalf("tenant %s has no credential named:%s", tn, name)
	}
	if s.Credential.Kind != "static" || s.Credential.Owner != (credential.Owner{}) {
		x.t.Errorf("named:%s is of kind %q owned by %+v, want the tenant's static credential", name,
			s.Credential.Kind, s.Credential.Owner)
	}
	if got := s.Fields["value"]; !bytes.Equal(got, []byte(value)) {
		x.t.Errorf("field value of named:%s has %d bytes that differ from the %d expected", name, len(got), len(value))
	}
	if s.Credential.Unavailable != unavailable {
		x.t.Errorf("named:%s unavailable %q, want %q", name, s.Credential.Unavailable, unavailable)
	}
	return s
}

func (x *fixture) mark() int { return len(x.fake.Calls()) }

func (x *fixture) wantCalls(from int, want ...credfake.Method) {
	x.t.Helper()
	var got []credfake.Method
	for _, c := range x.fake.Calls()[from:] {
		got = append(got, c.Method)
	}
	if !slices.Equal(got, want) {
		x.t.Errorf("calls %v, want %v", got, want)
	}
}

func (x *fixture) sync(names ...string) (map[string]string, []exec.MissingCredential) {
	x.t.Helper()
	ids, missing, err := x.s.Sync(x.ctx, names)
	if err != nil {
		x.t.Fatalf("Sync(%v): %v", names, err)
	}
	return ids, missing
}

func wantMissing(t *testing.T, got []exec.MissingCredential, want ...exec.MissingCredential) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("missing %v, want %v", got, want)
	}
}

func wantIDs(t *testing.T, got, want map[string]string) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("ids %v, want %v", got, want)
	}
}

func TestSyncTable(t *testing.T) {
	t.Run("present, not registered: register", func(t *testing.T) {
		x := newFixture(t)
		x.write("A", "v1\n")
		ids, missing := x.sync("A")
		x.wantCalls(0, mList, mCreate)
		s := x.wantStored(tenantA, "A", "v1", "")
		wantMissing(t, missing)
		wantIDs(t, ids, map[string]string{"A": s.Credential.ID})
	})

	t.Run("present, same value: leave", func(t *testing.T) {
		x := newFixture(t)
		c := x.register(x.ctx, "A", "v1")
		x.write("A", "v1")
		m := x.mark()
		ids, missing := x.sync("A")
		x.wantCalls(m, mList, mHold, mValue)
		if s := x.wantStored(tenantA, "A", "v1", ""); s.Credential.Version != 1 {
			t.Errorf("version %d, want 1", s.Credential.Version)
		}
		wantMissing(t, missing)
		wantIDs(t, ids, map[string]string{"A": c.ID})
		h := x.fake.Holdings()
		if len(h) != 1 || h[0].Tenant != tenantA || h[0].Holder != (credential.Holder{Kind: "exec", ID: "named:A"}) ||
			len(h[0].Uses) != 1 || h[0].Uses["A"].Credential != c.ID {
			t.Errorf("holdings %+v, want holder exec/named:A using %s under alias A", h, c.ID)
		}
	})

	t.Run("present, different value: replace", func(t *testing.T) {
		x := newFixture(t)
		c := x.register(x.ctx, "A", "v0")
		x.write("A", "v1")
		m := x.mark()
		ids, missing := x.sync("A")
		x.wantCalls(m, mList, mHold, mValue, mReplace)
		if s := x.wantStored(tenantA, "A", "v1", ""); s.Credential.Version != 2 {
			t.Errorf("version %d, want 2", s.Credential.Version)
		}
		wantMissing(t, missing)
		wantIDs(t, ids, map[string]string{"A": c.ID})
	})

	t.Run("present, disabled: replace then enable", func(t *testing.T) {
		x := newFixture(t)
		c := x.register(x.ctx, "A", "v0")
		x.disable(c)
		x.write("A", "v1")
		m := x.mark()
		ids, missing := x.sync("A")
		x.wantCalls(m, mList, mReplace, mEnable)
		x.wantStored(tenantA, "A", "v1", "")
		wantMissing(t, missing)
		wantIDs(t, ids, map[string]string{"A": c.ID})
	})

	t.Run("absent, registered: disable", func(t *testing.T) {
		x := newFixture(t)
		x.register(x.ctx, "A", "v0")
		m := x.mark()
		ids, missing := x.sync("A")
		x.wantCalls(m, mList, mDisable)
		x.wantStored(tenantA, "A", "v0", credential.UnavailableDisabled)
		wantMissing(t, missing, exec.MissingCredential{Name: "A", Reason: exec.MissingAbsent})
		wantIDs(t, ids, map[string]string{})
	})

	t.Run("absent, disabled: leave", func(t *testing.T) {
		x := newFixture(t)
		x.disable(x.register(x.ctx, "A", "v0"))
		m := x.mark()
		_, missing := x.sync("A")
		x.wantCalls(m, mList)
		wantMissing(t, missing, exec.MissingCredential{Name: "A", Reason: exec.MissingAbsent})
	})

	t.Run("absent, not registered: leave", func(t *testing.T) {
		x := newFixture(t)
		_, missing := x.sync("A")
		x.wantCalls(0, mList)
		wantMissing(t, missing, exec.MissingCredential{Name: "A", Reason: exec.MissingAbsent})
		if len(x.fake.Stored()) != 0 {
			t.Error("an absent name was registered")
		}
	})

	t.Run("unreadable: leave", func(t *testing.T) {
		x := newFixture(t)
		x.register(x.ctx, "A", "v0")
		if err := os.Mkdir(filepath.Join(x.dir, "A"), 0o700); err != nil {
			t.Fatal(err)
		}
		x.write("TARGET", "v1")
		if err := os.Symlink("TARGET", filepath.Join(x.dir, "B")); err != nil {
			t.Fatal(err)
		}
		m := x.mark()
		_, missing := x.sync("A", "B")
		x.wantCalls(m, mList)
		x.wantStored(tenantA, "A", "v0", "")
		wantMissing(t, missing,
			exec.MissingCredential{Name: "A", Reason: exec.MissingUnreadable},
			exec.MissingCredential{Name: "B", Reason: exec.MissingUnreadable})
		if _, ok := x.stored(tenantA, "B"); ok {
			t.Error("an unreadable name was registered")
		}
	})

	t.Run("present, unavailable for another reason: leave", func(t *testing.T) {
		x := newFixture(t)
		c := x.register(x.ctx, "A", "v0")
		if err := x.fake.SetUnavailable(tenantA, c.ID, credential.UnavailableKindMissing); err != nil {
			t.Fatal(err)
		}
		x.write("A", "v1")
		m := x.mark()
		_, missing := x.sync("A")
		x.wantCalls(m, mList)
		x.wantStored(tenantA, "A", "v0", credential.UnavailableKindMissing)
		wantMissing(t, missing, exec.MissingCredential{Name: "A", Reason: exec.MissingUnavailable})
	})

	t.Run("present, registered by someone else meanwhile: continue as registered", func(t *testing.T) {
		x := newFixture(t)
		x.write("A", "v1")
		release := make(chan struct{})
		entered := x.fake.BlockNext(mCreate, release)
		type result struct {
			ids map[string]string
			err error
		}
		done := make(chan result, 1)
		go func() {
			ids, _, err := x.s.Sync(x.ctx, []string{"A"})
			done <- result{ids, err}
		}()
		<-entered
		c := x.register(x.ctx, "A", "v0")
		close(release)
		r := <-done
		if r.err != nil {
			t.Fatal(r.err)
		}
		wantIDs(t, r.ids, map[string]string{"A": c.ID})
		x.wantStored(tenantA, "A", "v1", "")
	})

	t.Run("other tenant's credential: not used", func(t *testing.T) {
		x := newFixture(t)
		x.register(tenanttest.Enter(t, context.Background(), tenantB), "A", "v0")
		x.write("A", "v1")
		x.sync("A")
		x.wantStored(tenantA, "A", "v1", "")
		x.wantStored(tenantB, "A", "v0", "")
	})

	t.Run("error of the credential module: returned, repeat completes", func(t *testing.T) {
		x := newFixture(t)
		c := x.register(x.ctx, "A", "v0")
		x.disable(c)
		x.write("A", "v1")
		injected := fmt.Errorf("credfake: injected failure: %w", credential.ErrUpstream)
		x.fake.FailNext(mEnable, injected)
		_, _, err := x.s.Sync(x.ctx, []string{"A"})
		if !errors.Is(err, credential.ErrUpstream) {
			t.Fatalf("error %v, want the injected one's class", err)
		}
		wantNoExecSentinel(t, err)
		x.wantStored(tenantA, "A", "v1", credential.UnavailableDisabled)
		m := x.mark()
		ids, missing := x.sync("A")
		x.wantCalls(m, mList, mReplace, mEnable)
		x.wantStored(tenantA, "A", "v1", "")
		wantMissing(t, missing)
		wantIDs(t, ids, map[string]string{"A": c.ID})
	})
}

func wantNoExecSentinel(t *testing.T, err error) {
	t.Helper()
	for _, s := range []error{
		exec.ErrInvalidRequest, exec.ErrNoSuchSandbox, exec.ErrSandboxDestroyed, exec.ErrDedicatedExists,
		exec.ErrNoSuchCommand, exec.ErrNoSuchProject, exec.ErrIdempotencyConflict, exec.ErrBackendUnavailable,
		exec.ErrNoQuota, exec.ErrCommandsRunning, exec.ErrImageUnusable, exec.ErrFileNotFound,
		exec.ErrPathNotAllowed, exec.ErrSymlink, exec.ErrNotRunning, exec.ErrStdinClosed, exec.ErrNotStarted,
		exec.ErrMountRejected, exec.ErrPrepareFailed, exec.ErrDirNotAllowed, exec.ErrBadName,
	} {
		if errors.Is(err, s) {
			t.Errorf("error %v matches %v", err, s)
		}
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// overlap starts a Check of A that blocks inside Replace, calls between once
// it does, then starts a second Check of A and waits until that one has
// listed the credentials and waits for the lock of A. The returned function
// releases the first call and waits for both.
func overlap(x *fixture, between func()) (second <-chan error, finish func()) {
	x.t.Helper()
	check := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := x.s.Check(x.ctx, []string{"A"})
			done <- err
		}()
		return done
	}
	release := make(chan struct{})
	entered := x.fake.BlockNext(mReplace, release)
	first := check()
	<-entered
	between()
	second = check()
	waitUntil(x.t, "the second call waits for the lock of A", func() bool {
		x.s.locks.mu.Lock()
		defer x.s.locks.mu.Unlock()
		e := x.s.locks.held[nameKey{tenant: tenantA, name: "A"}]
		return e != nil && e.refs == 2
	})
	return second, func() {
		x.t.Helper()
		close(release)
		for _, done := range []<-chan error{first, second} {
			if err := <-done; err != nil {
				x.t.Fatal(err)
			}
		}
	}
}

func TestSameNameSerialized(t *testing.T) {
	t.Run("later file value stored, other names not held up", func(t *testing.T) {
		x := newFixture(t)
		x.register(x.ctx, "A", "v0")
		x.write("A", "v1")
		second, finish := overlap(x, func() { x.write("A", "v2") })

		x.write("B", "w")
		ctx, cancel := context.WithTimeout(x.ctx, 10*time.Second)
		defer cancel()
		if missing, err := x.s.Check(ctx, []string{"B"}); err != nil || len(missing) != 0 {
			t.Fatalf("a call for B while A is held: missing %v, error %v", missing, err)
		}
		select {
		case err := <-second:
			t.Fatalf("the second call for A ended while the first held A: %v", err)
		default:
		}

		finish()
		if s := x.wantStored(tenantA, "A", "v2", ""); s.Credential.Version != 3 {
			t.Errorf("version %d, want 3", s.Credential.Version)
		}
	})

	t.Run("state the first call changed read again", func(t *testing.T) {
		x := newFixture(t)
		x.disable(x.register(x.ctx, "A", "v0"))
		x.write("A", "v1")
		_, finish := overlap(x, func() {
			if err := os.Remove(filepath.Join(x.dir, "A")); err != nil {
				t.Fatal(err)
			}
		})
		finish()
		x.wantStored(tenantA, "A", "v1", credential.UnavailableDisabled)
	})
}

func TestCheckReturnsMissing(t *testing.T) {
	x := newFixture(t)
	if missing, err := x.s.Check(x.ctx, nil); err != nil || missing != nil || len(x.fake.Calls()) != 0 {
		t.Fatalf("an empty list: missing %v, error %v, calls %v", missing, err, x.fake.Calls())
	}

	d := x.register(x.ctx, "D", "v")
	if err := x.fake.SetUnavailable(tenantA, d.ID, credential.UnavailableKindMissing); err != nil {
		t.Fatal(err)
	}
	e := x.register(x.ctx, "E", "v")
	for _, n := range []string{"A", "D", "E"} {
		x.write(n, "v")
	}
	if err := os.Mkdir(filepath.Join(x.dir, "B"), 0o700); err != nil {
		t.Fatal(err)
	}
	names := []string{"C", "A", "B", "D", "E"}
	want := []exec.MissingCredential{
		{Name: "C", Reason: exec.MissingAbsent},
		{Name: "B", Reason: exec.MissingUnreadable},
		{Name: "D", Reason: exec.MissingUnavailable},
	}

	missing, err := x.s.Check(x.ctx, names)
	if err != nil {
		t.Fatal(err)
	}
	wantMissing(t, missing, want...)
	a := x.wantStored(tenantA, "A", "v", "")

	ids, missing := x.sync(names...)
	wantMissing(t, missing, want...)
	wantIDs(t, ids, map[string]string{"A": a.Credential.ID, "E": e.ID})
}

func TestCheckRejectsBadNames(t *testing.T) {
	x := newFixture(t)
	// The directory does not exist: a check that opened it before looking at
	// the names would fail with another error.
	x.useDir(filepath.Join(x.dir, "missing"))
	if err := x.s.DeclareVariables(x.ctx, "agent", []string{"HOME"}, []string{"GIT_"}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		names []string
		bad   *exec.BadNameError
	}{
		{[]string{"A", "B", "A"}, nil},
		{[]string{"OK", "1A"}, &exec.BadNameError{Name: "1A", Reason: exec.NameSyntax}},
		{[]string{"HOME"}, &exec.BadNameError{Name: "HOME", Reason: exec.NameReserved, Module: "agent"}},
		{[]string{"OK", "GIT_X"}, &exec.BadNameError{Name: "GIT_X", Reason: exec.NameReserved, Module: "agent"}},
	} {
		missing, err := x.s.Check(x.ctx, c.names)
		if !errors.Is(err, exec.ErrInvalidRequest) || missing != nil {
			t.Errorf("Check(%v): missing %v, error %v, want ErrInvalidRequest", c.names, missing, err)
			continue
		}
		if c.bad == nil {
			continue
		}
		var b *exec.BadNameError
		if !errors.As(err, &b) || *b != *c.bad {
			t.Errorf("Check(%v): error %v does not carry %+v", c.names, err, *c.bad)
		}
	}
	if calls := x.fake.Calls(); len(calls) != 0 {
		t.Errorf("refused names reached the credential module: %v", calls)
	}
	if missing, err := x.s.Check(x.ctx, []string{}); err != nil || missing != nil {
		t.Errorf("an empty list: missing %v, error %v", missing, err)
	}
}

func TestCheckNeedsTenant(t *testing.T) {
	x := newFixture(t)
	x.write("A", "v")
	for _, names := range [][]string{{"A"}, nil} {
		_, err := x.s.Check(context.Background(), names)
		if !errors.Is(err, tenant.ErrNoTenantInContext) || err.Error() != tenant.ErrNoTenantInContext.Error() {
			t.Errorf("Check(%v) without a tenant: error %v, want %v unchanged", names, err,
				tenant.ErrNoTenantInContext)
		}
	}
	if calls := x.fake.Calls(); len(calls) != 0 {
		t.Errorf("a call without a tenant reached the credential module: %v", calls)
	}
}

func TestCheckDirectoryUnavailable(t *testing.T) {
	for _, c := range []struct {
		name string
		dir  func(x *fixture) string
	}{
		{"missing", func(x *fixture) string { return filepath.Join(x.dir, "missing") }},
		{"not a directory", func(x *fixture) string {
			x.write("file", "")
			return filepath.Join(x.dir, "file")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newFixture(t)
			x.register(x.ctx, "A", "v")
			x.useDir(c.dir(x))
			m := x.mark()
			missing, err := x.s.Check(x.ctx, []string{"A"})
			if err == nil || missing != nil || errors.Is(err, exec.ErrInvalidRequest) {
				t.Errorf("missing %v, error %v, want an error for the directory", missing, err)
			}
			x.wantCalls(m)
			x.wantStored(tenantA, "A", "v", "")
		})
	}
}

func TestSyncSkipsPrefix(t *testing.T) {
	const prefix = "DEEPFLOW_RUN_TOKEN_"
	x := newFixture(t, WithSkipPrefix(prefix))
	if err := x.s.DeclareVariables(x.ctx, "agent", nil, []string{prefix}); err != nil {
		t.Fatal(err)
	}
	run := x.register(x.ctx, prefix+"0a1b", "v")
	off := x.register(x.ctx, prefix+"2c3d", "v")
	x.disable(off)
	x.write("A", "w")
	m := x.mark()
	ids, missing := x.sync(prefix+"0a1b", "A", prefix+"2c3d", prefix+"ffff")
	x.wantCalls(m, mList, mCreate)
	x.wantStored(tenantA, prefix+"0a1b", "v", "")
	a := x.wantStored(tenantA, "A", "w", "")
	wantIDs(t, ids, map[string]string{prefix + "0a1b": run.ID, "A": a.Credential.ID})
	wantMissing(t, missing,
		exec.MissingCredential{Name: prefix + "2c3d", Reason: exec.MissingUnavailable},
		exec.MissingCredential{Name: prefix + "ffff", Reason: exec.MissingAbsent})
	if _, ok := x.stored(tenantA, prefix+"ffff"); ok {
		t.Error("a skipped name was registered")
	}

	x.useDir(filepath.Join(x.dir, "missing"), WithSkipPrefix(prefix))
	if missing, err := x.s.Check(x.ctx, []string{prefix + "0a1b"}); err != nil || len(missing) != 0 {
		t.Errorf("skipped names alone without a directory: missing %v, error %v", missing, err)
	}
	if _, err := x.s.Check(x.ctx, []string{prefix + "-x"}); !errors.Is(err, exec.ErrInvalidRequest) {
		t.Errorf("a skipped name with bad syntax: error %v, want ErrInvalidRequest", err)
	}
	x.wantStored(tenantA, prefix+"0a1b", "v", "")
}

// speedText is the text a fake speed error carries; neither it nor the host path may reach a caller.
const speedText = "SPEEDTEXT /srv/secret/credentials"

func speedFailure(class error) error { return fmt.Errorf("%s: %w", speedText, class) }

func wantNoSpeedText(t *testing.T, err error) {
	t.Helper()
	if err != nil && (strings.Contains(err.Error(), "SPEEDTEXT") || strings.Contains(err.Error(), "/srv/secret")) {
		t.Errorf("error %q carries speed's text or a host path", err)
	}
}

func TestSyncTextsCarryNoPathOrSpeedText(t *testing.T) {
	for _, c := range []struct {
		name  string
		fail  credfake.Method
		err   error
		class error
		setup func(x *fixture)
	}{
		{"list", mList, speedFailure(credential.ErrUpstream), credential.ErrUpstream, func(x *fixture) { x.write("A", "v") }},
		{"create", mCreate, speedFailure(credential.ErrQuotaExceeded), credential.ErrQuotaExceeded, func(x *fixture) { x.write("A", "v") }},
		{
			"create name taken by another credential", mCreate, speedFailure(credential.ErrNameTaken), credential.ErrNameTaken,
			func(x *fixture) { x.write("A", "v") },
		},
		{"replace", mReplace, speedFailure(credential.ErrRejected), credential.ErrRejected, func(x *fixture) {
			x.register(x.ctx, "A", "old")
			x.write("A", "new")
		}},
		{"replace a disabled one", mReplace, speedFailure(credential.ErrRejected), credential.ErrRejected, func(x *fixture) {
			x.disable(x.register(x.ctx, "A", "old"))
			x.write("A", "new")
		}},
		{"enable", mEnable, speedFailure(credential.ErrUpstream), credential.ErrUpstream, func(x *fixture) {
			x.disable(x.register(x.ctx, "A", "old"))
			x.write("A", "new")
		}},
		{"disable", mDisable, speedFailure(credential.ErrUpstream), credential.ErrUpstream, func(x *fixture) {
			x.register(x.ctx, "A", "old")
		}},
		{"hold", mHold, speedFailure(credential.ErrInUse), credential.ErrInUse, func(x *fixture) {
			x.register(x.ctx, "A", "old")
			x.write("A", "old")
		}},
		{"value", mValue, speedFailure(credential.ErrUpstream), credential.ErrUpstream, func(x *fixture) {
			x.register(x.ctx, "A", "old")
			x.write("A", "old")
		}},
		{
			"value disabled between list and value", mValue, speedFailure(credential.ErrUnavailable), credential.ErrUnavailable,
			func(x *fixture) {
				x.register(x.ctx, "A", "old")
				x.write("A", "old")
			},
		},
		{"unclassified", mList, errors.New(speedText), nil, func(x *fixture) { x.write("A", "v") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newFixture(t)
			c.setup(x)
			x.fake.FailNext(c.fail, c.err)
			_, _, err := x.s.Sync(x.ctx, []string{"A"})
			if err == nil {
				t.Fatal("Sync succeeded, want an error")
			}
			wantNoSpeedText(t, err)
			if c.class != nil && !errors.Is(err, c.class) {
				t.Errorf("error %q does not match %v", err, c.class)
			}
			wantNoExecSentinel(t, err)
		})
	}

	t.Run("directory", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			dir   func(x *fixture) string
			class error
		}{
			{"missing", func(x *fixture) string { return filepath.Join(x.dir, "missing") }, syscall.ENOENT},
			{"not a directory", func(x *fixture) string {
				x.write("file", "")
				return filepath.Join(x.dir, "file")
			}, syscall.ENOTDIR},
		} {
			x := newFixture(t)
			dir := c.dir(x)
			x.useDir(dir)
			_, err := x.s.Check(x.ctx, []string{"A"})
			if err == nil || strings.Contains(err.Error(), dir) || strings.Contains(err.Error(), x.dir) {
				t.Errorf("%s: error %v, want one without the directory", c.name, err)
			}
			if !errors.Is(err, c.class) {
				t.Errorf("%s: error %v does not match %v", c.name, err, c.class)
			}
		}
	})
}
