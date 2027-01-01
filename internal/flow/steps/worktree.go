package steps

import (
	"context"

	"github.com/vislake/speed/pkg/config"
)

// worktreeCreate is the action of flow-worktree-create: it creates the work branch at the
// start, the request's commit or the target's tip after a fetch, and adds its worktree.
// A redo finds what an earlier run did and finishes it. A branch at Replace is moved to
// the start by compare-and-swap after its worktree is removed, and the worktree is added
// again.
func (r *runner) worktreeCreate(ctx context.Context, in config.Invocation) error {
	var q WorktreeCreateRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	fail := func(err error, reason Reason, detail string) error {
		return r.gitFailed(WorktreeCreate, err, reason, detail)
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return fail(err, ReasonWorktreeFailed, "git cannot be set up")
	}
	start := q.Start
	if q.Target != "" {
		var exists map[string]bool
		if exists, err = fetchTargets(ctx, g, q.Repo, []string{q.Target}); err != nil {
			return fail(err, ReasonFetchFailed, "git fetch failed")
		}
		if !exists[q.Target] {
			return fail(nil, ReasonTargetMissing, "the remote has no branch "+q.Target)
		}
		if start, err = readPresentRef(ctx, g, q.Repo, trackingRef(q.Target)); err != nil {
			return fail(err, ReasonTargetMissing, "the remote-tracking ref cannot be read")
		}
	} else if err = verifyCommits(ctx, g, q.Repo, start); err != nil {
		return fail(err, ReasonObjectError, "commit "+start+" is not in the repository")
	}
	head := branchRef(q.Branch)
	tip, err := readRef(ctx, g, q.Repo, head)
	if err != nil {
		return fail(err, ReasonRefUpdateFailed, "the work branch cannot be read")
	}
	list, err := listWorktrees(ctx, g, q.Repo)
	if err != nil {
		return fail(err, ReasonWorktreeFailed, "the worktrees cannot be listed")
	}
	at := worktreeAt(list, q.Worktree)
	live := at != nil && !at.prunable
	if live && at.branch != head {
		return fail(nil, ReasonPathOccupied, "another worktree is at the path")
	}
	if checkedOutElsewhere(list, head, q.Worktree) {
		return fail(nil, ReasonWorktreeFailed, "branch "+q.Branch+" is checked out in another worktree")
	}
	if taken, why := occupied(q.Repo, q.Worktree); taken && !live {
		return fail(why, ReasonPathOccupied, "something other than the worktree is at the path")
	}
	res := &WorktreeCreateResult{Branch: q.Branch, Path: q.Worktree, Start: start}
	switch {
	case tip == start && live:
		res.AlreadyPresent = true
		return r.emit(Document{Step: WorktreeCreate, Outcome: OutcomeOK, WorktreeCreate: res})
	case tip == start:
	case tip == "":
		if _, err = g.Run(ctx, q.Repo, "update-ref", head, start, ""); err != nil {
			return fail(err, ReasonRefUpdateFailed, "the work branch cannot be created")
		}
	case q.Replace != "" && tip == q.Replace:
		if live {
			if _, err = g.Run(ctx, q.Repo, "worktree", "remove", "--force", q.Worktree); err != nil {
				return fail(err, ReasonWorktreeFailed, "the worktree at the replaced start cannot be removed")
			}
		}
		if _, err = g.Run(ctx, q.Repo, "update-ref", head, start, q.Replace); err != nil {
			return fail(err, ReasonRefUpdateFailed, "the work branch cannot be moved to the new start")
		}
		res.Replaced = true
	default:
		return fail(nil, ReasonBranchExists, "branch "+q.Branch+" is at "+tip)
	}
	return r.addWorktree(ctx, WorktreeCreate, q.Repo, q.Worktree, q.Branch, list, func() error {
		return r.emit(Document{Step: WorktreeCreate, Outcome: OutcomeOK, WorktreeCreate: res})
	})
}

// addWorktree adds the worktree of branch at path, which holds no worktree whose directory
// exists, and calls done. It refuses a path that holds anything but an empty directory and
// a branch checked out in another worktree; --force lets git reuse a registration whose
// directory is gone.
func (r *runner) addWorktree(ctx context.Context, step Name, repo, path, branch string, list []gitWorktree, done func() error) error {
	if checkedOutElsewhere(list, branchRef(branch), path) {
		return r.fail(step, ReasonWorktreeFailed, "branch "+branch+" is checked out in another worktree")
	}
	if taken, err := occupied(repo, path); taken {
		return r.gitFailed(step, err, ReasonPathOccupied, "something other than the worktree is at the path")
	}
	g, err := r.newGit("")
	if err == nil {
		_, err = g.Run(ctx, repo, "worktree", "add", "--quiet", "--force", path, branch)
	}
	if err != nil {
		return r.gitFailed(step, err, ReasonWorktreeFailed, "the worktree cannot be added")
	}
	return done()
}

// worktreeCheck is the action of flow-worktree-check: it reports whether the work branch
// and its worktree exist and, when asked, adds the missing worktree from the branch.
func (r *runner) worktreeCheck(ctx context.Context, in config.Invocation) error {
	var q WorktreeCheckRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(WorktreeCheck, err, ReasonWorktreeFailed, "git cannot be set up")
	}
	head := branchRef(q.Branch)
	res := &WorktreeCheckResult{Branch: q.Branch, Path: q.Worktree}
	if res.Tip, err = readRef(ctx, g, q.Repo, head); err != nil {
		return r.gitFailed(WorktreeCheck, err, ReasonWorktreeFailed, "the work branch cannot be read")
	}
	list, err := listWorktrees(ctx, g, q.Repo)
	if err != nil {
		return r.gitFailed(WorktreeCheck, err, ReasonWorktreeFailed, "the worktrees cannot be listed")
	}
	at := worktreeAt(list, q.Worktree)
	res.BranchExists = res.Tip != ""
	res.WorktreeExisted = at != nil && !at.prunable && at.branch == head
	done := func() error { return r.emit(Document{Step: WorktreeCheck, Outcome: OutcomeOK, WorktreeCheck: res}) }
	if !q.Rebuild || !res.BranchExists || res.WorktreeExisted {
		return done()
	}
	if at != nil && !at.prunable {
		return r.fail(WorktreeCheck, ReasonPathOccupied, "another worktree is at the path")
	}
	res.Rebuilt = true
	return r.addWorktree(ctx, WorktreeCheck, q.Repo, q.Worktree, q.Branch, list, done)
}

// worktreeRemove is the action of flow-worktree-remove: it removes the worktree at the
// path, with its uncommitted changes, and deletes the work branch; an absent worktree or
// branch counts as removed. A worktree of another branch at the path is left alone.
func (r *runner) worktreeRemove(ctx context.Context, in config.Invocation) error {
	var q WorktreeRemoveRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(WorktreeRemove, err, ReasonWorktreeFailed, "git cannot be set up")
	}
	list, err := listWorktrees(ctx, g, q.Repo)
	if err != nil {
		return r.gitFailed(WorktreeRemove, err, ReasonWorktreeFailed, "the worktrees cannot be listed")
	}
	head := branchRef(q.Branch)
	res := &WorktreeRemoveResult{Branch: q.Branch, Path: q.Worktree}
	if at := worktreeAt(list, q.Worktree); at != nil {
		if at.branch != "" && at.branch != head {
			return r.fail(WorktreeRemove, ReasonPathOccupied, "a worktree of another branch is at the path")
		}
		args := []string{"worktree", "remove", "--force", q.Worktree}
		if at.prunable {
			args = []string{"worktree", "prune"}
		}
		if _, err = g.Run(ctx, q.Repo, args...); err != nil {
			return r.gitFailed(WorktreeRemove, err, ReasonWorktreeFailed, "the worktree cannot be removed")
		}
		res.WorktreeRemoved = true
	}
	tip, err := readRef(ctx, g, q.Repo, head)
	if err == nil && tip != "" {
		_, err = g.Run(ctx, q.Repo, "branch", "--delete", "--force", q.Branch)
		res.BranchDeleted = err == nil
	}
	if err != nil {
		return r.gitFailed(WorktreeRemove, err, ReasonRefDeleteFailed, "the work branch cannot be deleted")
	}
	return r.emit(Document{Step: WorktreeRemove, Outcome: OutcomeOK, WorktreeRemove: res})
}
