package steps

import (
	"context"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// fetchOptions keep a fetch from writing tags or FETCH_HEAD.
var fetchOptions = []string{"--quiet", "--no-tags", "--no-write-fetch-head"}

// fetchTargets asks the registered remote which of targets it has, updates
// refs/remotes/origin/<target> of repo for each of those, and reports which it has. The
// remote-tracking refs of the others are left as they were.
func fetchTargets(ctx context.Context, g *stepkit.Git, repo string, targets []string) (map[string]bool, error) {
	heads := make([]string, len(targets))
	for i, t := range targets {
		heads[i] = branchRef(t)
	}
	out, err := g.LsRemote(ctx, repo, nil, heads...)
	if err != nil {
		return nil, err
	}
	listed := make(map[string]bool)
	for _, line := range strings.Split(string(out), "\n") {
		if _, name, ok := strings.Cut(line, "\t"); ok {
			listed[name] = true
		}
	}
	exists := make(map[string]bool, len(targets))
	var refspecs []string
	for _, t := range targets {
		if listed[branchRef(t)] {
			exists[t] = true
			refspecs = append(refspecs, "+"+branchRef(t)+":"+trackingRef(t))
		}
	}
	if len(refspecs) > 0 {
		if _, err = g.Fetch(ctx, repo, fetchOptions, refspecs...); err != nil {
			return nil, err
		}
	}
	return exists, nil
}

// checkTarget is the action of flow-check-target: it fetches the target and reports
// whether the remote has it and whether the path names an entry of its tree.
func (r *runner) checkTarget(ctx context.Context, in config.Invocation) error {
	var q CheckTargetRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(CheckTarget, err, ReasonFetchFailed, "git cannot be set up")
	}
	exists, err := fetchTargets(ctx, g, q.Repo, []string{q.Target})
	if err != nil {
		return r.gitFailed(CheckTarget, err, ReasonFetchFailed, "git fetch failed")
	}
	res := &CheckTargetResult{Target: q.Target, Path: q.Path}
	if exists[q.Target] {
		res.Exists = true
		if res.Commit, err = readPresentRef(ctx, g, q.Repo, trackingRef(q.Target)); err != nil {
			return r.gitFailed(CheckTarget, err, ReasonObjectError, "the remote-tracking ref cannot be read")
		}
		if q.Path != "" {
			_, err = g.Run(ctx, q.Repo, "rev-parse", "--verify", "--quiet", "--end-of-options", res.Commit+":"+q.Path)
			if res.PathExists, err = exitStatus(err, 1); err != nil {
				return r.gitFailed(CheckTarget, err, ReasonObjectError, "the path cannot be looked up")
			}
		}
	}
	return r.emit(Document{Step: CheckTarget, Outcome: OutcomeOK, CheckTarget: res})
}

// fetch is the action of flow-fetch: it updates the remote-tracking refs of the targets
// and reports, for each target the remote has, which of the tips are on it.
func (r *runner) fetch(ctx context.Context, in config.Invocation) error {
	var q FetchRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(Fetch, err, ReasonFetchFailed, "git cannot be set up")
	}
	res := &FetchResult{Targets: make([]FetchedTarget, len(q.Targets))}
	for i, t := range q.Targets {
		res.Targets[i].Target = t
		if res.Targets[i].Previous, err = readRef(ctx, g, q.Repo, trackingRef(t)); err != nil {
			return r.gitFailed(Fetch, err, ReasonFetchFailed, "the remote-tracking refs cannot be read")
		}
	}
	exists, err := fetchTargets(ctx, g, q.Repo, q.Targets)
	if err != nil {
		return r.gitFailed(Fetch, err, ReasonFetchFailed, "git fetch failed")
	}
	present := make(map[string]bool, len(q.Tips))
	for _, tip := range q.Tips {
		if present[tip], err = commitExists(ctx, g, q.Repo, tip); err != nil {
			return r.gitFailed(Fetch, err, ReasonObjectError, "tip "+tip+" cannot be looked up")
		}
	}
	for i := range res.Targets {
		ft := &res.Targets[i]
		if ft.Commit, err = readRef(ctx, g, q.Repo, trackingRef(ft.Target)); err != nil {
			return r.gitFailed(Fetch, err, ReasonObjectError, "the remote-tracking refs cannot be read after the fetch")
		}
		ft.Exists, ft.Changed = exists[ft.Target], ft.Commit != ft.Previous
		for _, tip := range q.Tips {
			if !ft.Exists || !present[tip] {
				continue
			}
			on, err := isAncestor(ctx, g, q.Repo, tip, ft.Commit)
			if err != nil {
				return r.gitFailed(Fetch, err, ReasonObjectError, "tip "+tip+" cannot be compared with "+ft.Target)
			}
			if on {
				ft.Contains = append(ft.Contains, tip)
			}
		}
	}
	return r.emit(Document{Step: Fetch, Outcome: OutcomeOK, Fetch: res})
}

// checkout is the action of flow-checkout: it fetches the target and moves the target's
// shared checkout, a detached worktree of the main clone, to the remote-tracking ref,
// discarding uncommitted changes and untracked files; it creates the checkout when there
// is none. A failed fetch goes to stderr and does not fail the step.
func (r *runner) checkout(ctx context.Context, in config.Invocation) error {
	var q CheckoutRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(Checkout, err, ReasonCheckoutFailed, "git cannot be set up")
	}
	exists, err := fetchTargets(ctx, g, q.Repo, []string{q.Target})
	switch {
	case err != nil:
		_, _ = fmt.Fprintln(r.stderr, err)
	case !exists[q.Target]:
		_, _ = fmt.Fprintf(r.stderr, "%s: the remote has no branch %s\n", Checkout, q.Target)
	}
	res := &CheckoutResult{Target: q.Target, Path: q.Checkout, Fetched: err == nil && exists[q.Target]}
	if res.Commit, err = readRef(ctx, g, q.Repo, trackingRef(q.Target)); err != nil {
		return r.gitFailed(Checkout, err, ReasonCheckoutFailed, "the remote-tracking ref cannot be read")
	}
	if res.Commit == "" {
		return r.fail(Checkout, ReasonTargetMissing, "there is no remote-tracking ref of "+q.Target)
	}
	list, err := listWorktrees(ctx, g, q.Repo)
	if err != nil {
		return r.gitFailed(Checkout, err, ReasonCheckoutFailed, "the worktrees cannot be listed")
	}
	if at := worktreeAt(list, q.Checkout); at != nil && !at.prunable {
		if _, err = g.Run(ctx, q.Checkout, "checkout", "--quiet", "--force", "--detach", res.Commit); err == nil {
			_, err = g.Run(ctx, q.Checkout, "clean", "--quiet", "-d", "--force")
		}
		if err != nil {
			return r.gitFailed(Checkout, err, ReasonCheckoutFailed, "the checkout cannot be moved")
		}
		return r.emit(Document{Step: Checkout, Outcome: OutcomeOK, Checkout: res})
	}
	if taken, why := occupied(q.Repo, q.Checkout); taken {
		return r.gitFailed(Checkout, why, ReasonPathOccupied, "something other than the checkout is at the path")
	}
	if _, err = g.Run(ctx, q.Repo, "worktree", "add", "--quiet", "--force", "--detach", q.Checkout, res.Commit); err != nil {
		return r.gitFailed(Checkout, err, ReasonCheckoutFailed, "the checkout cannot be created")
	}
	res.Created = true
	return r.emit(Document{Step: Checkout, Outcome: OutcomeOK, Checkout: res})
}

// lsRemote is the action of flow-ls-remote: a read-only git ls-remote with the registered
// URL, whose failure message reaches stderr.
func (r *runner) lsRemote(ctx context.Context, in config.Invocation) error {
	var q LsRemoteRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(LsRemote, err, ReasonRemoteUnreachable, "git cannot be set up")
	}
	out, err := g.LsRemote(ctx, q.Repo, nil)
	if err != nil {
		return r.gitFailed(LsRemote, err, ReasonRemoteUnreachable, "git ls-remote failed")
	}
	return r.emit(Document{Step: LsRemote, Outcome: OutcomeOK, LsRemote: &LsRemoteResult{Refs: strings.Count(string(out), "\n")}})
}
