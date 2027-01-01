package steps

import (
	"os"
	"strings"
	"testing"
)

// TestWorktreeCreate checks that flow-worktree-create creates the branch and its worktree
// at a start commit or the target's fetched tip, finishes what an interrupted run left,
// recreates an unstarted branch at a new start only from Replace, and refuses a branch at
// another commit, an occupied path and a missing start.
func TestWorktreeCreate(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	path := f.path(".workflow/worktrees/u-1")
	q := WorktreeCreateRequest{Repo: f.repo, Worktree: path, Branch: "unit/u-1", Start: f.base}
	check := func(what string, d Document, want WorktreeCreateResult) {
		t.Helper()
		if *d.WorktreeCreate != want {
			t.Fatalf("%s: %+v, want %+v", what, *d.WorktreeCreate, want)
		}
		head := f.git(path, "rev-parse", "--symbolic-full-name", "HEAD") + " " + f.git(path, "rev-parse", "HEAD")
		if head != "refs/heads/unit/u-1 "+want.Start || f.git(path, "status", "--porcelain") != "" {
			t.Fatalf("%s: worktree at %q with status %q", what, head, f.git(path, "status", "--porcelain"))
		}
	}

	created := WorktreeCreateResult{Branch: "unit/u-1", Path: path, Start: f.base}
	check("first run", f.ok(q), created)
	check("redo", f.ok(q), WorktreeCreateResult{Branch: "unit/u-1", Path: path, Start: f.base, AlreadyPresent: true})
	f.git(f.repo, "worktree", "remove", path)
	check("branch without worktree", f.ok(q), created)
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	check("deleted worktree directory", f.ok(q), created)

	tip := f.advance("main", map[string]string{"b.txt": "b\n"})
	f.write(path, "x.txt", "uncommitted\n")
	byTarget := WorktreeCreateRequest{Repo: f.repo, Worktree: path, Branch: "unit/u-1", Target: "main", URL: f.url}
	f.failed(byTarget, ReasonBranchExists)
	byTarget.Replace = f.base
	check("replaced", f.ok(byTarget), WorktreeCreateResult{Branch: "unit/u-1", Path: path, Start: tip, Replaced: true})
	check("replaced redo", f.ok(byTarget), WorktreeCreateResult{Branch: "unit/u-1", Path: path, Start: tip, AlreadyPresent: true})

	other := f.path(".workflow/worktrees/u-2")
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: path, Branch: "unit/u-2", Start: f.base}, ReasonPathOccupied)
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: other, Branch: "unit/u-1", Start: tip}, ReasonWorktreeFailed)
	f.write(other, "file", "x\n")
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: other, Branch: "unit/u-2", Start: f.base}, ReasonPathOccupied)
	if f.git(f.repo, "branch", "--list", "unit/u-2") != "" {
		t.Error("a refused run left branch unit/u-2")
	}
	third := f.path(".workflow/worktrees/u-3")
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: third, Branch: "u-3", Start: strings.Repeat("0f", 20)}, ReasonObjectError)
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: third, Branch: "u-3", Target: "nosuch", URL: f.url}, ReasonTargetMissing)
	f.failed(WorktreeCreateRequest{Repo: f.repo, Worktree: third, Branch: "u-3", Target: "main", URL: "file://" + f.root + "/no.git"}, ReasonFetchFailed)
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}
}

// TestWorktreeCheckAndRemove checks that flow-worktree-check reports the branch and the
// worktree, rebuilds a missing worktree only when asked, and that flow-worktree-remove
// removes both, counts absent ones as removed and leaves another branch's worktree alone.
func TestWorktreeCheckAndRemove(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	path := f.path(".workflow/worktrees/u-1")
	check := WorktreeCheckRequest{Repo: f.repo, Worktree: path, Branch: "u-1"}
	remove := WorktreeRemoveRequest{Repo: f.repo, Worktree: path, Branch: "u-1"}
	expect := func(what string, q request, want any) {
		t.Helper()
		d := f.ok(q)
		var got any
		if d.WorktreeCheck != nil {
			got = *d.WorktreeCheck
		} else {
			got = *d.WorktreeRemove
		}
		if got != want {
			t.Fatalf("%s: %+v, want %+v", what, got, want)
		}
	}

	rebuild := check
	rebuild.Rebuild = true
	expect("no branch", rebuild, WorktreeCheckResult{Branch: "u-1", Path: path})
	f.git(f.repo, "worktree", "add", "-q", "-b", "u-1", path, f.base)
	f.write(path, "x.txt", "uncommitted\n")
	expect("present", rebuild, WorktreeCheckResult{Branch: "u-1", Path: path, BranchExists: true, Tip: f.base, WorktreeExisted: true})
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	missing := WorktreeCheckResult{Branch: "u-1", Path: path, BranchExists: true, Tip: f.base}
	expect("missing", check, missing)
	if _, err := os.Lstat(path); err == nil {
		t.Fatal("a check without rebuild added the worktree")
	}
	missing.Rebuilt = true
	expect("rebuilt", rebuild, missing)
	if f.git(path, "rev-parse", "--abbrev-ref", "HEAD") != "u-1" {
		t.Fatal("the rebuilt worktree is not on the branch")
	}

	f.write(path, "x.txt", "uncommitted\n")
	expect("remove", remove, WorktreeRemoveResult{Branch: "u-1", Path: path, WorktreeRemoved: true, BranchDeleted: true})
	if _, err := os.Lstat(path); err == nil || f.git(f.repo, "branch", "--list", "u-1") != "" {
		t.Fatalf("worktree or branch left: %v", err)
	}
	expect("remove again", remove, WorktreeRemoveResult{Branch: "u-1", Path: path})

	f.git(f.repo, "worktree", "add", "-q", "-b", "u-1", path, f.base)
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	expect("remove a deleted worktree", remove, WorktreeRemoveResult{Branch: "u-1", Path: path, WorktreeRemoved: true, BranchDeleted: true})

	f.git(f.repo, "worktree", "add", "-q", "-b", "other", path, f.base)
	f.failed(remove, ReasonPathOccupied)
	f.failed(WorktreeCheckRequest{Repo: f.repo, Worktree: path, Branch: "main", Rebuild: true}, ReasonPathOccupied)
	f.failed(WorktreeRemoveRequest{Repo: f.repo, Worktree: f.path(".workflow/worktrees/none"), Branch: "main"}, ReasonRefDeleteFailed)
}
