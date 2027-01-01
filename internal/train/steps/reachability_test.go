package steps

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// exists reports whether the object is in the repository dir.
func (f *fixture) exists(dir, object string) bool {
	f.t.Helper()
	_, err := f.run(dir, nil, "cat-file", "-e", object)
	return err == nil
}

// orphan writes a commit on top of parent that no ref reaches, as a replay does before
// it writes the build ref.
func (f *fixture) orphan(parent, message string) string {
	f.t.Helper()
	out, err := f.run(f.main, f.identity(), "commit-tree", parent+"^{tree}", "-p", parent, "-m", message)
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

// TestReachabilityRefs checks that the refs the steps write keep commits alive under gc
// run from another worktree, that the steps' ref names are not touched by fetch and push
// of the main clone, and that the commits go when the refs do.
func TestReachabilityRefs(t *testing.T) {
	t.Run("G1 build ref keeps commits until drop", func(t *testing.T) {
		t.Parallel()
		f, _ := refsFixture(t)
		c := f.orphan(f.base, "replayed")
		if _, err := f.run(f.other, nil, "gc", "--prune=now", "-q"); err != nil {
			t.Fatal(err)
		}
		if f.exists(f.main, c) {
			t.Fatal("control: an unreferenced commit survived gc --prune=now")
		}
		c = f.orphan(f.base, "replayed again")
		f.git(f.main, "update-ref", BuildRef("b1"), c)
		f.git(f.other, "gc", "--prune=now", "-q")
		if !f.exists(f.main, c) {
			t.Fatal("the commit was pruned while the build ref exists")
		}
		assertRefs(t, runStep(t, f.env, dropAction, DropRequest{Repo: f.main, Builds: []string{"b1"}}.Args()...), Drop,
			RefsResult{Deleted: []string{BuildRef("b1")}, DeletedTotal: 1})
		f.git(f.other, "gc", "--prune=now", "-q")
		if f.exists(f.main, c) {
			t.Fatal("the commit survived gc after train-drop")
		}
	})

	t.Run("G2 aged objects follow the ref", func(t *testing.T) {
		t.Parallel()
		f, _ := refsFixture(t)
		kept, lost := f.orphan(f.base, "kept"), f.orphan(f.base, "lost")
		f.git(f.main, "update-ref", BuildRef("b1"), kept)
		old := time.Now().Add(-30 * 24 * time.Hour)
		for _, c := range []string{kept, lost} {
			path := filepath.Join(f.main, ".git", "objects", c[:2], c[2:])
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
		f.git(f.other, "gc", "-q")
		if !f.exists(f.main, kept) {
			t.Error("an aged commit under the build ref was pruned")
		}
		if f.exists(f.main, lost) {
			t.Error("control: an aged commit without a ref survived gc")
		}
	})

	t.Run("G3 hold keeps a fixed segment", func(t *testing.T) {
		t.Parallel()
		f, _ := refsFixture(t)
		fix := func(message string) string {
			f.git(f.loc, "switch", "-q", "--detach")
			c := f.commit(f.loc, message, map[string]string{message + ".txt": message + "\n"})
			f.git(f.loc, "switch", "-q", "unit")
			f.git(f.loc, "reflog", "expire", "--expire=all", "--all")
			return c
		}
		unheld := fix("unheld")
		f.git(f.other, "gc", "--prune=now", "-q")
		if f.exists(f.main, unheld) {
			t.Fatal("control: a fixed segment without a ref survived gc")
		}
		held := fix("held")
		assertRefs(t, runStep(t, f.env, holdAction, HoldRequest{Repo: f.main, Entry: "e1", Commit: held}.Args()...), Hold,
			RefsResult{Ref: &RefUpdate{Name: FixedRef("e1"), New: held}})
		f.git(f.other, "gc", "--prune=now", "-q")
		if !f.exists(f.main, held) {
			t.Fatal("the held fixed segment was pruned")
		}
		assertRefs(t, runStep(t, f.env, sweepAction, SweepRequest{Repo: f.main, KeepEntries: []string{"e2"}}.Args()...), Sweep,
			RefsResult{Deleted: []string{FixedRef("e1")}, DeletedTotal: 1})
		f.git(f.other, "gc", "--prune=now", "-q")
		if f.exists(f.main, held) {
			t.Fatal("the fixed segment survived gc after the sweep dropped it")
		}
	})

	t.Run("R1 fetch and push leave the train refs alone", func(t *testing.T) {
		t.Parallel()
		f, w1 := refsFixture(t)
		f.git(f.main, "update-ref", BuildRef("b1"), w1)
		f.git(f.main, "update-ref", FixedRef("e1"), w1)
		want := f.trainRefList()
		f.git(f.main, "fetch", "-q", "origin")
		f.git(f.main, "fetch", "-q", "--prune", "origin")
		f.git(f.main, "fetch", "-q", "--prune", f.url)
		f.git(f.main, "push", "-q", f.url, targetBranch)
		f.git(f.main, "push", "-q", "--all", f.url)
		if got := f.trainRefList(); got != want {
			t.Errorf("train refs changed:\n%s\nwant\n%s", got, want)
		}
		for _, remote := range []string{f.remote, f.decoy} {
			if got := f.git(remote, "for-each-ref", "refs/deepflow"); got != "" {
				t.Errorf("%s received %q", remote, strings.TrimSpace(got))
			}
		}
	})
}
