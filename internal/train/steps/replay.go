package steps

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// The bounds of a replay document: the commit lists, the conflict paths and the conflict
// subject in bytes.
var (
	maxReplayListed  = 200
	maxConflictPaths = 50
	maxSubjectBytes  = 1000
)

// The roles of replayed commits.
const (
	roleApproved = "approved"
	roleFix      = "fix"
	roleSegment  = "segment"
)

var conflictKinds = map[string]string{
	"123": "content",
	"13":  "deleted-on-base",
	"12":  "deleted-by-commit",
	"23":  "add-add",
}

// replay is the action of train-replay: it replays the approved range, or with a fixed
// segment the first fix order that succeeds, onto the base with merge-tree and
// commit-tree. It writes objects and, on success, the build ref in the main clone, and
// never touches the location's work tree, index or HEAD.
func (r *runner) replay(ctx context.Context, in config.Invocation) error {
	var q ReplayRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit("")
	if err != nil {
		return r.gitFailed(Replay, q.Build, err, ReasonObjectError, "git cannot be set up")
	}
	outcome, res, f := newReplayer(g, q).run(ctx)
	switch {
	case f == nil:
		return r.emit(Document{Step: Replay, Outcome: outcome, Build: q.Build, Replay: res})
	case f.err == nil:
		return r.fail(Replay, q.Build, f.reason, f.detail)
	}
	return r.gitFailed(Replay, q.Build, f.err, f.reason, f.detail)
}

// replayFailure ends a replay with an error document; err is the git error behind it, if
// any.
type replayFailure struct {
	reason Reason
	detail string
	err    error
}

func failure(reason Reason, detail string, err error) *replayFailure {
	return &replayFailure{reason: reason, detail: detail, err: err}
}

// commitObject is what a replay uses of a commit: author holds the GIT_AUTHOR_* entries
// that reproduce its author, empty when the author line cannot be read.
type commitObject struct {
	tree     string
	parents  []string
	author   []string
	encoding string
	message  []byte
}

// parseCommit reads a commit object as cat-file prints it.
func parseCommit(raw []byte) *commitObject {
	header, message, _ := bytes.Cut(raw, []byte("\n\n"))
	c := &commitObject{encoding: "UTF-8", message: message}
	for _, line := range strings.Split(string(header), "\n") {
		key, value, _ := strings.Cut(line, " ")
		switch key {
		case "tree":
			c.tree = value
		case "parent":
			c.parents = append(c.parents, value)
		case "encoding":
			c.encoding = value
		case "author":
			gt := strings.LastIndexByte(value, '>')
			lt := strings.LastIndexByte(value[:max(gt, 0)], '<')
			if lt >= 0 {
				// The "@" form makes git read the seconds as a timestamp whatever their size.
				c.author = []string{
					"GIT_AUTHOR_NAME=" + strings.TrimSuffix(value[:lt], " "),
					"GIT_AUTHOR_EMAIL=" + value[lt+1:gt],
					"GIT_AUTHOR_DATE=@" + strings.TrimSpace(value[gt+1:]),
				}
			}
		}
	}
	return c
}

// subject returns the first paragraph of a commit message on one line.
func subject(message []byte) string {
	para, _, _ := bytes.Cut(bytes.TrimLeft(message, "\n"), []byte("\n\n"))
	ls := strings.Split(string(para), "\n")
	for i, l := range ls {
		ls[i] = strings.TrimSpace(l)
	}
	return strings.TrimSpace(strings.Join(ls, " "))
}

// replayer runs one replay: git reads and writes objects in the location and refs in the
// main clone.
type replayer struct {
	g         *stepkit.Git
	q         ReplayRequest
	committer []string
	commits   map[string]*commitObject
	baseTree  string
	oldRef    string
}

// attempt is the state of one order: skipped with a reason, or replayed up to tip, with a
// conflict when it stopped at one.
type attempt struct {
	order        string
	skipped      string
	tip, tree    string
	replayed     []ReplayedCommit
	dropped      []DroppedCommit
	droppedFixes []DroppedCommit
	conflict     *Conflict
}

func newReplayer(g *stepkit.Git, q ReplayRequest) *replayer {
	return &replayer{g: g, q: q, commits: make(map[string]*commitObject), committer: []string{
		"GIT_COMMITTER_NAME=" + q.CommitterName,
		"GIT_COMMITTER_EMAIL=" + q.CommitterEmail,
		"GIT_COMMITTER_DATE=@" + strconv.FormatInt(q.CommitterTime.Unix(), 10) + " +0000",
	}}
}

func (p *replayer) start(order string) *attempt {
	return &attempt{order: order, tip: p.q.Base, tree: p.baseTree}
}

// run checks the input, replays and, on success, writes the build ref.
func (p *replayer) run(ctx context.Context) (Outcome, *ReplayResult, *replayFailure) {
	q := p.q
	var err error
	if p.oldRef, err = readRef(ctx, p.g, q.Repo, BuildRef(q.Build)); err != nil {
		return "", nil, failure(ReasonRefUpdateFailed, "the build ref cannot be read", err)
	}
	base, f := p.commit(ctx, q.Base)
	if f != nil {
		return "", nil, f
	}
	p.baseTree = base.tree
	approved, f := p.chain(ctx, q.Start, q.End, ReasonRangeNotAncestor, "the range start is not an ancestor of the range end")
	if f != nil {
		return "", nil, f
	}
	if q.FixedBase == "" {
		a := p.start(roleApproved)
		if f = p.replayAll(ctx, a, roleApproved, approved); f != nil {
			return "", nil, f
		}
		return p.finish(ctx, a, a)
	}
	return p.fixOrders(ctx, approved)
}

// commit reads the commit id, once per replay.
func (p *replayer) commit(ctx context.Context, id string) (*commitObject, *replayFailure) {
	if c, ok := p.commits[id]; ok {
		return c, nil
	}
	raw, err := p.g.Run(ctx, p.q.Location, "cat-file", "commit", id)
	if err != nil {
		return nil, failure(ReasonObjectError, "commit "+id+" cannot be read", err)
	}
	c := parseCommit(raw)
	p.commits[id] = c
	return c, nil
}

// chain returns the first-parent chain after from up to to, oldest first, and checks
// that from is an ancestor of to; when it is not, the failure has reason notAncestor.
func (p *replayer) chain(ctx context.Context, from, to string, notAncestor Reason, detail string) ([]string, *replayFailure) {
	out, err := p.g.Run(ctx, p.q.Location, "rev-list", "--reverse", "--topo-order", "--first-parent", from+".."+to)
	if err != nil {
		return nil, failure(ReasonObjectError, "the commits of "+from+".."+to+" cannot be listed", err)
	}
	_, err = p.g.Run(ctx, p.q.Location, "merge-base", "--is-ancestor", from, to)
	var gitErr *stepkit.GitError
	switch {
	case errors.As(err, &gitErr) && gitErr.ExitCode == 1:
		return nil, failure(notAncestor, detail, nil)
	case err != nil:
		return nil, failure(ReasonObjectError, "the ancestry of "+from+" and "+to+" cannot be read", err)
	}
	return strings.Fields(string(out)), nil
}

// replayAll replays ids in order on a, stopping at the first conflict.
func (p *replayer) replayAll(ctx context.Context, a *attempt, role string, ids []string) *replayFailure {
	for _, id := range ids {
		if a.conflict != nil {
			return nil
		}
		if f := p.apply(ctx, a, role, id); f != nil {
			return f
		}
	}
	return nil
}

// apply replays commit id on a as one commit against its first parent. A commit that
// becomes empty is dropped; one empty from the start is kept and flagged; a conflict is
// recorded on a.
func (p *replayer) apply(ctx context.Context, a *attempt, role, id string) *replayFailure {
	c, f := p.commit(ctx, id)
	if f != nil {
		return f
	}
	if len(c.parents) == 0 {
		return failure(ReasonRootCommit, "commit "+id+" has no parent", nil)
	}
	out, err := p.g.RunWith(ctx, p.q.Location, stepkit.RunOptions{
		Env:    []string{"GIT_ATTR_SOURCE=" + p.q.Base},
		Config: []string{"merge.directoryRenames=conflict"},
	}, "merge-tree", "--write-tree", "-z", "--no-messages", "--merge-base="+c.parents[0], a.tip, id)
	fields := strings.Split(string(out), "\x00")
	var gitErr *stepkit.GitError
	switch {
	case errors.As(err, &gitErr) && gitErr.ExitCode == 1:
		a.conflict = conflictOf(a.order, id, c, fields[1:])
		return nil
	case err != nil:
		return failure(ReasonMergeFailed, "merge-tree failed on commit "+id, err)
	}
	parent, f := p.commit(ctx, c.parents[0])
	if f != nil {
		return f
	}
	empty := c.tree == parent.tree
	if fields[0] == a.tree && !empty {
		d := DroppedCommit{Source: id, Reason: "empty"}
		if role == roleFix {
			a.droppedFixes = append(a.droppedFixes, d)
		} else {
			a.dropped = append(a.dropped, d)
		}
		return nil
	}
	return p.recommit(ctx, a, role, id, fields[0], len(c.parents) > 1, empty)
}

// recommit writes tree as a new commit on a's tip with the author, message and encoding of
// commit id and the build's committer.
func (p *replayer) recommit(ctx context.Context, a *attempt, role, id, tree string, merge, empty bool) *replayFailure {
	c := p.commits[id]
	if c.author == nil {
		return failure(ReasonObjectError, "the author of commit "+id+" cannot be read", nil)
	}
	out, err := p.g.RunWith(ctx, p.q.Location, stepkit.RunOptions{
		Stdin:  c.message,
		Env:    append(slices.Clone(c.author), p.committer...),
		Config: []string{"i18n.commitEncoding=" + c.encoding},
	}, "commit-tree", tree, "-p", a.tip)
	if err != nil {
		return failure(ReasonCommitFailed, "commit-tree failed on commit "+id, err)
	}
	a.tip, a.tree = strings.TrimSpace(string(out)), tree
	a.replayed = append(a.replayed, ReplayedCommit{Role: role, Source: id, Commit: a.tip, Merge: merge, Empty: empty})
	return nil
}

// conflictOf describes the conflict of commit id from merge-tree's conflicted file
// entries, "<mode> <object> <stage>\t<path>", which end at an empty field.
func conflictOf(order, id string, c *commitObject, entries []string) *Conflict {
	var paths []string
	stages := make(map[string]string)
	for _, e := range entries {
		if e == "" {
			break
		}
		info, path, _ := strings.Cut(e, "\t")
		fields := strings.Fields(info)
		if len(fields) != 3 {
			continue
		}
		if _, seen := stages[path]; !seen {
			paths = append(paths, path)
		}
		stages[path] += fields[2]
	}
	cf := &Conflict{
		Order: order, Source: id, Subject: truncate(subject(c.message), maxSubjectBytes),
		PathsTotal: len(paths), Paths: make([]ConflictPath, 0, min(len(paths), maxConflictPaths)),
	}
	for _, path := range paths[:min(len(paths), maxConflictPaths)] {
		kind, known := conflictKinds[stages[path]]
		if !known {
			kind = "other"
		}
		cf.Paths = append(cf.Paths, ConflictPath{Path: path, Stages: stages[path], Kind: kind})
	}
	return cf
}

// finish makes the result from the attempts and the reported one, a: a conflict, no
// change when a's tree is the base's, otherwise success with the changed files and the
// build ref written.
func (p *replayer) finish(ctx context.Context, a *attempt, attempts ...*attempt) (Outcome, *ReplayResult, *replayFailure) {
	res := &ReplayResult{
		Base: p.q.Base, Range: CommitRange{Start: p.q.Start, End: p.q.End},
		Files: []string{}, Attempts: make([]Attempt, 0, len(attempts)),
	}
	for _, t := range attempts {
		res.Attempts = append(res.Attempts, t.document())
	}
	res.Replayed, res.ReplayedTotal = bounded(a.replayed)
	res.Dropped, res.DroppedTotal = bounded(a.dropped)
	res.DroppedFixes, res.DroppedFixesTotal = bounded(a.droppedFixes)
	if a.conflict != nil {
		res.Conflict = a.conflict
		return OutcomeConflict, res, nil
	}
	res.Tip, res.Order = a.tip, a.order
	if a.tree == p.baseTree {
		return OutcomeNoChange, res, nil
	}
	out, err := p.g.Run(ctx, p.q.Location, "diff", "--name-only", "--no-renames", "-z", p.q.Base, a.tip)
	if err != nil {
		return "", nil, failure(ReasonObjectError, "the files changed between the base and the tip cannot be listed", err)
	}
	for _, path := range strings.Split(string(out), "\x00") {
		if path != "" {
			res.Files = append(res.Files, path)
		}
	}
	ref := BuildRef(p.q.Build)
	if _, err = p.g.Run(ctx, p.q.Repo, "update-ref", "--no-deref", ref, a.tip, p.oldRef); err != nil {
		return "", nil, failure(ReasonRefUpdateFailed, "the update of "+ref+" failed", err)
	}
	res.Ref = &RefUpdate{Name: ref, Old: p.oldRef, New: a.tip}
	return OutcomeOK, res, nil
}

func (a *attempt) document() Attempt {
	if a.skipped != "" {
		return Attempt{Order: a.order, Outcome: "skipped", Reason: a.skipped}
	}
	d := Attempt{
		Order: a.order, Outcome: "ok", Tip: a.tip,
		ReplayedTotal: len(a.replayed), DroppedTotal: len(a.dropped), DroppedFixesTotal: len(a.droppedFixes),
	}
	if a.conflict != nil {
		d.Outcome, d.Tip, d.Conflict = "conflict", "", a.conflict
	}
	return d
}

// bounded returns at most maxReplayListed entries of list, never nil, and its length.
func bounded[T any](list []T) ([]T, int) {
	n := min(len(list), maxReplayListed)
	return append(make([]T, 0, n), list[:n]...), len(list)
}
