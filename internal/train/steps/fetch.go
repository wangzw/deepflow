package steps

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// fetchOptions keep the fetch from writing tags or FETCH_HEAD.
var fetchOptions = []string{"--quiet", "--no-tags", "--no-write-fetch-head"}

// fetch is the action of train-fetch: it updates refs/remotes/origin/<target> of the main
// clone from the registered URL and changes nothing else there.
func (r *runner) fetch(ctx context.Context, in config.Invocation) error {
	var q FetchRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(Fetch, q.Build, err, ReasonFetchFailed, "git cannot be set up")
	}
	head := "refs/heads/" + q.Target
	tracking := "refs/remotes/origin/" + q.Target
	previous, err := readRef(ctx, g, q.Repo, tracking)
	if err != nil {
		return r.gitFailed(Fetch, q.Build, err, ReasonFetchFailed, "the remote-tracking ref cannot be read")
	}
	if _, err = g.Fetch(ctx, q.Repo, fetchOptions, "+"+head+":"+tracking); err != nil {
		if r.targetMissing(ctx, g, q.Repo, head) {
			return r.gitFailed(Fetch, q.Build, err, ReasonTargetMissing, "the remote has no branch "+q.Target)
		}
		return r.gitFailed(Fetch, q.Build, err, ReasonFetchFailed, "git fetch failed")
	}
	commit, err := readRef(ctx, g, q.Repo, tracking)
	if err == nil && commit == "" {
		err = errors.New("train-fetch: the remote-tracking ref is absent after the fetch")
	}
	if err != nil {
		return r.gitFailed(Fetch, q.Build, err, ReasonFetchFailed, "the remote-tracking ref cannot be read after the fetch")
	}
	return r.emit(Document{Step: Fetch, Outcome: OutcomeOK, Build: q.Build, Fetch: &FetchResult{
		Ref: tracking, Commit: commit, Previous: previous, Changed: commit != previous,
	}})
}

// targetMissing reports whether the remote answers that it has no ref head: ls-remote
// --exit-code exits with status 2, or lists no ref of exactly that name.
func (r *runner) targetMissing(ctx context.Context, g *stepkit.Git, repo, head string) bool {
	out, err := g.LsRemote(ctx, repo, []string{"--exit-code", "--heads"}, head)
	var gitErr *stepkit.GitError
	switch {
	case err == nil:
		return remoteValue(out, head) == ""
	case errors.As(err, &gitErr) && gitErr.ExitCode == 2:
		return true
	}
	_, _ = fmt.Fprintln(r.stderr, err)
	return false
}
