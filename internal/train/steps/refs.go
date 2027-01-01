package steps

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// maxDeletedListed bounds RefsResult.Deleted; DeletedTotal counts every deleted ref.
var maxDeletedListed = 200

// gitRef is a ref and the object it points to.
type gitRef struct{ name, value string }

// listRefs returns the refs of repo that for-each-ref matches with patterns, which are
// full ref names or prefixes ending in "/", sorted by name. patterns must not be empty.
func listRefs(ctx context.Context, g *stepkit.Git, repo string, patterns ...string) ([]gitRef, error) {
	out, err := g.Run(ctx, repo, append([]string{"for-each-ref", "--format=%(objectname) %(refname)"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	var refs []gitRef
	for _, line := range strings.Split(string(out), "\n") {
		if value, name, ok := strings.Cut(line, " "); ok {
			refs = append(refs, gitRef{name, value})
		}
	}
	return refs, nil
}

// readRef returns the object ref points to in repo, or "" when ref does not exist.
func readRef(ctx context.Context, g *stepkit.Git, repo, ref string) (string, error) {
	refs, err := listRefs(ctx, g, repo, ref)
	if err != nil {
		return "", err
	}
	for _, r := range refs {
		if r.name == ref {
			return r.value, nil
		}
	}
	return "", nil
}

// verifyCommit returns an error unless commit names a commit object of repo.
func verifyCommit(ctx context.Context, g *stepkit.Git, repo, commit string) error {
	_, err := g.Run(ctx, repo, "rev-parse", "--verify", "--quiet", commit+"^{commit}")
	return err
}

// hold is the action of train-hold: it points the entry's fixed ref at the commit, changing
// only that ref even when it is a symbolic ref.
func (r *runner) hold(ctx context.Context, in config.Invocation) error {
	var q HoldRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(Hold, "", err, ReasonRefUpdateFailed, "git cannot be set up")
	}
	ref := FixedRef(q.Entry)
	old, err := readRef(ctx, g, q.Repo, ref)
	if err != nil {
		return r.gitFailed(Hold, "", err, ReasonRefUpdateFailed, "the fixed ref cannot be read")
	}
	if err = verifyCommit(ctx, g, q.Repo, q.Commit); err != nil {
		return r.gitFailed(Hold, "", err, ReasonObjectError, "commit "+q.Commit+" is not in the repository")
	}
	if _, err = g.Run(ctx, q.Repo, "update-ref", "--no-deref", ref, q.Commit, old); err != nil {
		return r.gitFailed(Hold, "", err, ReasonRefUpdateFailed, "the update of "+ref+" failed")
	}
	return r.emit(Document{Step: Hold, Outcome: OutcomeOK, Refs: &RefsResult{
		Ref: &RefUpdate{Name: ref, Old: old, New: q.Commit},
	}})
}

// drop is the action of train-drop: it deletes the named build and fixed refs that exist.
func (r *runner) drop(ctx context.Context, in config.Invocation) error {
	var q DropRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	named := make(map[string]bool, len(q.Builds)+len(q.Entries))
	for _, b := range q.Builds {
		named[BuildRef(b)] = true
	}
	for _, e := range q.Entries {
		named[FixedRef(e)] = true
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(Drop, "", err, ReasonRefDeleteFailed, "git cannot be set up")
	}
	refs, err := listRefs(ctx, g, q.Repo, slices.Sorted(maps.Keys(named))...)
	if err != nil {
		return r.gitFailed(Drop, "", err, ReasonRefDeleteFailed, "the train refs cannot be read")
	}
	var doomed []gitRef
	for _, ref := range refs {
		if named[ref.name] {
			doomed = append(doomed, ref)
		}
	}
	return r.deleteRefs(ctx, g, Drop, q.Repo, doomed, 0)
}

// sweep is the action of train-sweep: it deletes every build ref and fixed ref whose id is
// not kept, and no other ref.
func (r *runner) sweep(ctx context.Context, in config.Invocation) error {
	var q SweepRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	keep := make(map[string]bool, len(q.KeepBuilds)+len(q.KeepEntries))
	for _, b := range q.KeepBuilds {
		keep[BuildRef(b)] = true
	}
	for _, e := range q.KeepEntries {
		keep[FixedRef(e)] = true
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(Sweep, "", err, ReasonRefDeleteFailed, "git cannot be set up")
	}
	refs, err := listRefs(ctx, g, q.Repo, buildRefPrefix, fixedRefPrefix)
	if err != nil {
		return r.gitFailed(Sweep, "", err, ReasonRefDeleteFailed, "the train refs cannot be read")
	}
	var doomed []gitRef
	kept := 0
	for _, ref := range refs {
		if keep[ref.name] {
			kept++
		} else {
			doomed = append(doomed, ref)
		}
	}
	return r.deleteRefs(ctx, g, Sweep, q.Repo, doomed, kept)
}

// deleteRefs deletes refs one at a time, each only while it still points where it was
// read, and stops at the first failure; the refs deleted before it stay deleted.
func (r *runner) deleteRefs(ctx context.Context, g *stepkit.Git, step Name, repo string, refs []gitRef, kept int) error {
	deleted := make([]string, 0, min(len(refs), maxDeletedListed))
	for _, ref := range refs {
		if _, err := g.Run(ctx, repo, "update-ref", "--no-deref", "-d", ref.name, ref.value); err != nil {
			return r.gitFailed(step, "", err, ReasonRefDeleteFailed, "the deletion of "+ref.name+" failed")
		}
		if len(deleted) < maxDeletedListed {
			deleted = append(deleted, ref.name)
		}
	}
	return r.emit(Document{Step: step, Outcome: OutcomeOK, Refs: &RefsResult{
		Deleted: deleted, DeletedTotal: len(refs), KeptTotal: kept,
	}})
}
