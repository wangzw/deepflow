package steps

import (
	"context"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// push is the action of train-push: it creates the branch on the remote at the commit when
// the branch is absent, and writes no ref of the main clone.
func (r *runner) push(ctx context.Context, in config.Invocation) error {
	var q PushRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit(q.URL)
	if err != nil {
		return r.gitFailed(Push, q.Build, err, ReasonPushFailed, "git cannot be set up")
	}
	if err = verifyCommit(ctx, g, q.Repo, q.Commit); err != nil {
		return r.gitFailed(Push, q.Build, err, ReasonObjectError, "commit "+q.Commit+" is not in the repository")
	}
	head := "refs/heads/" + q.Branch
	tip, err := r.remoteTip(ctx, g, q.Repo, head)
	if err != nil {
		return r.gitFailed(Push, q.Build, err, ReasonRemoteUnreachable, "the remote branch cannot be read")
	}
	if done, result := r.judgePush(q, tip, true); done {
		return result
	}
	// The empty expected value of the lease creates the branch only while it is absent;
	// --no-follow-tags keeps a repository's push.followTags from sending tags along.
	options := []string{"--porcelain", "--no-follow-tags", "--force-with-lease=" + head + ":"}
	out, err := g.Push(ctx, q.Repo, options, q.Commit+":"+head)
	_, _ = r.stderr.Write(out)
	if err == nil {
		return r.pushed(q, false)
	}
	_, _ = fmt.Fprintln(r.stderr, err)
	if tip, err = r.remoteTip(ctx, g, q.Repo, head); err != nil {
		_, _ = fmt.Fprintln(r.stderr, err)
		return r.fail(Push, q.Build, ReasonPushFailed, "git push failed and the remote branch cannot be read")
	}
	if done, result := r.judgePush(q, tip, false); done {
		return result
	}
	return r.fail(Push, q.Build, ReasonPushFailed, "git push failed")
}

// judgePush decides the push from the remote branch's tip when the tip settles it: at the
// commit the push is done, at another commit the branch exists.
func (r *runner) judgePush(q PushRequest, tip string, already bool) (bool, error) {
	switch tip {
	case "":
		return false, nil
	case q.Commit:
		return true, r.pushed(q, already)
	}
	return true, r.fail(Push, q.Build, ReasonBranchExists, "branch "+q.Branch+" is at "+tip)
}

func (r *runner) pushed(q PushRequest, already bool) error {
	return r.emit(Document{Step: Push, Outcome: OutcomeOK, Build: q.Build, Push: &PushResult{
		Branch: q.Branch, Commit: q.Commit, AlreadyPresent: already,
	}})
}

// remoteTip returns the commit the remote's ref head is at, or "" when it is absent.
func (r *runner) remoteTip(ctx context.Context, g *stepkit.Git, repo, head string) (string, error) {
	out, err := g.LsRemote(ctx, repo, []string{"--heads"}, head)
	if err != nil {
		return "", err
	}
	return remoteValue(out, head), nil
}

// remoteValue returns the object ls-remote lists for exactly ref, or "". ls-remote matches
// its patterns against the ends of names, so it may list other refs too.
func remoteValue(out []byte, ref string) string {
	for _, line := range strings.Split(string(out), "\n") {
		if value, name, ok := strings.Cut(line, "\t"); ok && name == ref {
			return value
		}
	}
	return ""
}
