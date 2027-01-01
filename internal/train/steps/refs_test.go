package steps

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"
)

func holdAction(r *runner) config.ClientAction  { return r.hold }
func dropAction(r *runner) config.ClientAction  { return r.drop }
func sweepAction(r *runner) config.ClientAction { return r.sweep }

// trainRefs is the snapshot prefix list that leaves out the refs hold, drop and sweep own.
var trainRefs = []string{buildRefPrefix, fixedRefPrefix}

// refsFixture is a fixture with a commit w1 on the unit's branch.
func refsFixture(t *testing.T) (*fixture, string) {
	t.Helper()
	f := newFixture(t)
	return f, f.commit(f.loc, "w1", map[string]string{"w.txt": "w1\n"})
}

// lockRef holds the lock of the loose ref ref in the main clone and checks with plain git
// that the lock stops an update. It returns the lock file.
func (f *fixture) lockRef(ref string) string {
	f.t.Helper()
	f.write(f.main, ".git/"+ref+".lock", "")
	if _, err := f.run(f.main, nil, "update-ref", ref, f.base); err == nil {
		f.t.Fatalf("control: update-ref %s succeeded while its lock is held", ref)
	}
	return filepath.Join(f.main, ".git", ref+".lock")
}

// trainRefList returns the refs under the two train namespaces with their objects.
func (f *fixture) trainRefList() string {
	f.t.Helper()
	return f.git(f.main, "for-each-ref", "--format=%(refname) %(objectname)", buildRefPrefix, fixedRefPrefix)
}

func assertRefs(t *testing.T, run stepRun, n Name, want RefsResult) {
	t.Helper()
	d := run.document(t, n)
	if d.Outcome != OutcomeOK || d.Build != "" || d.Refs == nil || !reflect.DeepEqual(*d.Refs, want) {
		t.Fatalf("document %+v, refs %+v, want %+v", d, d.Refs, want)
	}
}

// TestHoldDropSweep checks that train-hold writes and moves a fixed ref, that train-drop
// deletes the named train refs that exist, that train-sweep deletes every train ref not
// kept, and that none of them changes another ref.
func TestHoldDropSweep(t *testing.T) {
	t.Run("sweep listing bound", func(t *testing.T) {
		f, _ := refsFixture(t)
		for _, b := range []string{"b1", "b2", "b3"} {
			f.git(f.main, "update-ref", BuildRef(b), f.base)
		}
		saved := maxDeletedListed
		maxDeletedListed = 1
		defer func() { maxDeletedListed = saved }()
		assertRefs(t, runStep(t, f.env, sweepAction, SweepRequest{Repo: f.main}.Args()...), Sweep,
			RefsResult{Deleted: []string{BuildRef("b1")}, DeletedTotal: 3})
	})

	t.Run("hold", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		before := f.snapshot(f.main, trainRefs...)
		ref := FixedRef("e-1")
		q := HoldRequest{Repo: f.main, Entry: "e-1", Commit: f.base}
		run := runStep(t, f.env, holdAction, q.Args()...)
		if strings.Contains(run.stdout, f.root) {
			t.Errorf("stdout %q holds a path of the fixture", run.stdout)
		}
		assertRefs(t, run, Hold, RefsResult{Ref: &RefUpdate{Name: ref, New: f.base}})
		q.Commit = w1
		assertRefs(t, runStep(t, f.env, holdAction, q.Args()...), Hold, RefsResult{Ref: &RefUpdate{Name: ref, Old: f.base, New: w1}})
		assertRefs(t, runStep(t, f.env, holdAction, q.Args()...), Hold, RefsResult{Ref: &RefUpdate{Name: ref, Old: w1, New: w1}})
		if got := f.trainRefList(); got != ref+" "+w1 {
			t.Fatalf("train refs %q, want %s at w1", got, ref)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, trainRefs...))
	})

	t.Run("hold over a symbolic ref", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.git(f.main, "symbolic-ref", FixedRef("e-1"), "refs/heads/other")
		before := f.snapshot(f.main, trainRefs...)
		assertRefs(t, runStep(t, f.env, holdAction, HoldRequest{Repo: f.main, Entry: "e-1", Commit: w1}.Args()...), Hold,
			RefsResult{Ref: &RefUpdate{Name: FixedRef("e-1"), Old: f.base, New: w1}})
		if _, err := f.run(f.main, nil, "symbolic-ref", "-q", FixedRef("e-1")); err == nil {
			t.Error("the fixed ref is still a symbolic ref")
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, trainRefs...))
	})

	t.Run("hold unknown commit", func(t *testing.T) {
		t.Parallel()
		f, _ := refsFixture(t)
		before := f.snapshot(f.main)
		q := HoldRequest{Repo: f.main, Entry: "e-1", Commit: strings.Repeat("0123456789", 4)}
		assertError(t, runStep(t, f.env, holdAction, q.Args()...).document(t, Hold), ReasonObjectError)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("hold held ref lock", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.lockRef(FixedRef("e-1"))
		before := f.snapshot(f.main)
		run := runStep(t, f.env, holdAction, HoldRequest{Repo: f.main, Entry: "e-1", Commit: w1}.Args()...)
		assertError(t, run.document(t, Hold), ReasonRefUpdateFailed)
		if !strings.Contains(run.stderr, "cannot lock ref") {
			t.Errorf("stderr %q lacks git's message", run.stderr)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("drop", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.git(f.main, "update-ref", BuildRef("b1"), w1)
		f.git(f.main, "update-ref", BuildRef("b2"), w1)
		f.git(f.main, "update-ref", FixedRef("e1"), f.base)
		before := f.snapshot(f.main, trainRefs...)
		q := DropRequest{Repo: f.main, Builds: []string{"b1", "b3", "b1"}, Entries: []string{"e1"}}
		assertRefs(t, runStep(t, f.env, dropAction, q.Args()...), Drop,
			RefsResult{Deleted: []string{BuildRef("b1"), FixedRef("e1")}, DeletedTotal: 2})
		if got := f.trainRefList(); got != BuildRef("b2")+" "+w1 {
			t.Fatalf("train refs %q, want only b2", got)
		}
		assertRefs(t, runStep(t, f.env, dropAction, q.Args()...), Drop, RefsResult{Deleted: []string{}})
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, trainRefs...))
	})

	t.Run("drop held ref lock", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.git(f.main, "update-ref", BuildRef("b1"), w1)
		f.git(f.main, "update-ref", BuildRef("b2"), w1)
		lock := f.lockRef(BuildRef("b2"))
		before := f.snapshot(f.main, trainRefs...)
		q := DropRequest{Repo: f.main, Builds: []string{"b1", "b2"}}
		run := runStep(t, f.env, dropAction, q.Args()...)
		assertError(t, run.document(t, Drop), ReasonRefDeleteFailed)
		if !strings.Contains(run.stderr, "cannot lock ref") {
			t.Errorf("stderr %q lacks git's message", run.stderr)
		}
		if got := f.trainRefList(); got != BuildRef("b2")+" "+w1 {
			t.Fatalf("train refs %q after the failure, want only b2", got)
		}
		if err := os.Remove(lock); err != nil {
			t.Fatal(err)
		}
		assertRefs(t, runStep(t, f.env, dropAction, q.Args()...), Drop,
			RefsResult{Deleted: []string{BuildRef("b2")}, DeletedTotal: 1})
		if got := f.trainRefList(); got != "" {
			t.Fatalf("train refs %q after the redo", got)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, trainRefs...))
	})

	t.Run("sweep", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		for _, b := range []string{"b1", "b2", "b3"} {
			f.git(f.main, "update-ref", BuildRef(b), w1)
		}
		for _, e := range []string{"e1", "e2"} {
			f.git(f.main, "update-ref", FixedRef(e), w1)
		}
		f.git(f.main, "symbolic-ref", BuildRef("sym"), "refs/heads/other")
		for _, ref := range []string{"refs/deepflow/train/buildx/z", "refs/deepflow/other/b2", "refs/remotes/origin/main", "refs/notes/b2"} {
			f.git(f.main, "update-ref", ref, w1)
		}
		f.git(f.main, "tag", "b2", w1)
		before := f.snapshot(f.main, trainRefs...)
		q := SweepRequest{Repo: f.main, KeepBuilds: []string{"b1", "b9"}, KeepEntries: []string{"e2"}}
		assertRefs(t, runStep(t, f.env, sweepAction, q.Args()...), Sweep, RefsResult{
			Deleted:      []string{BuildRef("b2"), BuildRef("b3"), BuildRef("sym"), FixedRef("e1")},
			DeletedTotal: 4, KeptTotal: 2,
		})
		if got, want := f.trainRefList(), BuildRef("b1")+" "+w1+"\n"+FixedRef("e2")+" "+w1; got != want {
			t.Fatalf("train refs %q, want %q", got, want)
		}
		assertRefs(t, runStep(t, f.env, sweepAction, q.Args()...), Sweep, RefsResult{Deleted: []string{}, KeptTotal: 2})
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, trainRefs...))
	})

	t.Run("refused repository key", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.git(f.main, "update-ref", BuildRef("b1"), w1)
		f.refuseKey(f.main)
		before := f.snapshot(f.main)
		for _, c := range []struct {
			action func(*runner) config.ClientAction
			args   []string
		}{
			{holdAction, HoldRequest{Repo: f.main, Entry: "e1", Commit: w1}.Args()},
			{dropAction, DropRequest{Repo: f.main, Builds: []string{"b1"}}.Args()},
			{sweepAction, SweepRequest{Repo: f.main}.Args()},
		} {
			assertUnsafe(t, runStep(t, f.env, c.action, c.args...), Name(c.args[0]))
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})
}
