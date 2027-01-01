package steps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// maxDirtyListed bounds VerifySubmissionResult.Dirty; DirtyTotal counts every path.
var maxDirtyListed = 100

// patchOptions make a patch independent of the repository's colour, external diff,
// text conversion and relative-path settings, with renames found.
var patchOptions = []string{"--no-color", "--no-ext-diff", "--no-textconv", "--find-renames", "--no-relative"}

// verifySubmission is the action of flow-verify-submission: it checks the work branch and
// the worktree against the submission and, when every check passes for a submission of
// commits, computes the change size between the start and the branch's tip and writes the
// export of that change.
func (r *runner) verifySubmission(ctx context.Context, in config.Invocation) error {
	var q VerifySubmissionRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	fail := func(err error, reason Reason, detail string) error {
		return r.gitFailed(VerifySubmission, err, reason, detail)
	}
	g, err := r.newGit("")
	if err != nil {
		return fail(err, ReasonObjectError, "git cannot be set up")
	}
	head := branchRef(q.Branch)
	tip, err := readRef(ctx, g, q.Repo, head)
	switch {
	case err != nil:
		return fail(err, ReasonObjectError, "the work branch cannot be read")
	case tip == "":
		return fail(nil, ReasonBranchMissing, "branch "+q.Branch+" does not exist")
	}
	if err = verifyCommits(ctx, g, q.Repo, q.Start); err != nil {
		return fail(err, ReasonObjectError, "commit "+q.Start+" is not in the repository")
	}
	list, err := listWorktrees(ctx, g, q.Repo)
	if err != nil {
		return fail(err, ReasonStatusFailed, "the worktrees cannot be listed")
	}
	at := worktreeAt(list, q.Worktree)
	if at == nil || at.prunable {
		return fail(nil, ReasonWorktreeMissing, "no worktree is at the path")
	}
	res := &VerifySubmissionResult{Branch: q.Branch, Start: q.Start, Tip: tip}
	ancestor, err := isAncestor(ctx, g, q.Repo, q.Start, tip)
	var count []byte
	if err == nil {
		count, err = g.Run(ctx, q.Repo, "rev-list", "--count", q.Start+".."+tip)
	}
	if err == nil {
		res.Commits, err = strconv.Atoi(strings.TrimSpace(string(count)))
	}
	if err != nil {
		return fail(err, ReasonObjectError, "the commits after the start cannot be counted")
	}
	status, err := g.Run(ctx, q.Worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames")
	if err != nil {
		return fail(err, ReasonStatusFailed, "the worktree's status cannot be read")
	}
	for _, entry := range strings.Split(string(status), "\x00") {
		if len(entry) > 3 {
			res.DirtyTotal++
			if len(res.Dirty) < maxDirtyListed {
				res.Dirty = append(res.Dirty, entry[3:])
			}
		}
	}
	for _, p := range []struct {
		problem Problem
		failed  bool
	}{
		{ProblemNoCommits, !q.NoCommits && res.Commits == 0},
		{ProblemHasCommits, q.NoCommits && res.Commits > 0},
		{ProblemStartNotAncestor, !ancestor},
		{ProblemTipMismatch, !q.NoCommits && q.Tip != tip},
		{ProblemWorktreeNotOnBranch, at.branch != head},
		{ProblemWorktreeDirty, res.DirtyTotal > 0},
	} {
		if p.failed {
			res.Problems = append(res.Problems, p.problem)
		}
	}
	if len(res.Problems) > 0 {
		return r.emit(Document{Step: VerifySubmission, Outcome: OutcomeCheckFailed, VerifySubmission: res})
	}
	if !q.NoCommits {
		size, err := changeSize(ctx, g, q.Repo, q.Start, tip)
		if err != nil {
			return fail(err, ReasonObjectError, "the change size cannot be computed")
		}
		res.Size = &size
		if q.Export != "" {
			args := append(append([]string{"diff"}, patchOptions...), "--patch-with-stat", q.Start, tip, "--")
			patch, err := g.Run(ctx, q.Repo, args...)
			if err != nil {
				return fail(err, ReasonObjectError, "the change cannot be exported")
			}
			if res.Export, err = writeExport(q.Repo, q.Export, patch); err != nil {
				return fail(err, ReasonExportFailed, "the export file cannot be written")
			}
		}
	}
	return r.emit(Document{Step: VerifySubmission, Outcome: OutcomeOK, VerifySubmission: res})
}

// exportFix is the action of flow-export-fix. It writes, for the mechanical-fix review,
// the commits of the fixed segment from its first listed fix on, each with its patch, and
// the conflict resolution: the difference from the mechanical replay of the approved range
// onto the segment's base, a three-way merge that keeps conflict markers, to the segment
// before its first listed fix.
func (r *runner) exportFix(ctx context.Context, in config.Invocation) error {
	var q ExportFixRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	fail := func(err error, reason Reason, detail string) error {
		return r.gitFailed(ExportFix, err, reason, detail)
	}
	g, err := r.newGit("")
	if err != nil {
		return fail(err, ReasonObjectError, "git cannot be set up")
	}
	if err = verifyCommits(ctx, g, q.Repo, append([]string{q.Start, q.End, q.Base, q.Tip}, q.Fixes...)...); err != nil {
		return fail(err, ReasonObjectError, "a commit is not in the repository")
	}
	for _, c := range []struct {
		from, to string
		reason   Reason
		detail   string
	}{
		{q.Start, q.End, ReasonRangeInvalid, "the approved range's start is not an ancestor of its end"},
		{q.Base, q.Tip, ReasonSegmentInvalid, "the fixed segment's base is not an ancestor of its tip"},
	} {
		var ok bool
		ok, err = isAncestor(ctx, g, q.Repo, c.from, c.to)
		switch {
		case err != nil:
			return fail(err, ReasonObjectError, "the ancestry of the commits cannot be checked")
		case !ok:
			return fail(nil, c.reason, c.detail)
		}
	}
	out, err := g.Run(ctx, q.Repo, "rev-list", "--first-parent", "--reverse", q.Base+".."+q.Tip)
	if err != nil {
		return fail(err, ReasonObjectError, "the fixed segment cannot be listed")
	}
	chain := strings.Fields(string(out))
	first := len(chain)
	for _, fix := range q.Fixes {
		i := slices.Index(chain, fix)
		if i < 0 {
			return fail(nil, ReasonFixNotInSegment, "fix "+fix+" is not on the fixed segment's first-parent chain")
		}
		first = min(first, i)
	}
	unfixed := q.Tip
	switch {
	case first == 0:
		unfixed = q.Base
	case first < len(chain):
		unfixed = chain[first-1]
	}
	out, err = g.Run(ctx, q.Repo, "merge-tree", "--write-tree", "--merge-base="+q.Start, q.Base, q.End)
	var gitErr *stepkit.GitError
	if errors.As(err, &gitErr) && gitErr.ExitCode == 1 {
		// Status 1 reports conflicts; the tree is written with their markers.
		err = nil
	}
	replayed, _, _ := strings.Cut(string(out), "\n")
	if err == nil && !validCommit(replayed) {
		err = fmt.Errorf("git merge-tree printed no tree")
	}
	if err != nil {
		return fail(err, ReasonObjectError, "the approved range cannot be replayed onto the base")
	}
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "# Appended fixes: the commits after %s up to %s\n", unfixed, q.Tip)
	if unfixed != q.Tip {
		args := append([]string{"log", "--format=medium", "--no-decorate", "--first-parent", "--diff-merges=first-parent", "--reverse", "--patch"},
			patchOptions...)
		if out, err = g.Run(ctx, q.Repo, append(args, unfixed+".."+q.Tip, "--")...); err != nil {
			return fail(err, ReasonObjectError, "the fixes cannot be exported")
		}
		buf.Write(out)
	}
	fmt.Fprintf(&buf, "# Conflict resolution: from %s..%s replayed onto %s to %s\n", q.Start, q.End, q.Base, unfixed)
	if out, err = g.Run(ctx, q.Repo, append(append([]string{"diff"}, patchOptions...), replayed, unfixed, "--")...); err != nil {
		return fail(err, ReasonObjectError, "the conflict resolution cannot be exported")
	}
	buf.Write(out)
	export, err := writeExport(q.Repo, q.Export, buf.Bytes())
	if err != nil {
		return fail(err, ReasonExportFailed, "the export file cannot be written")
	}
	return r.emit(Document{Step: ExportFix, Outcome: OutcomeOK, ExportFix: &ExportFixResult{Export: *export}})
}

// changeSize is the action of flow-change-size.
func (r *runner) changeSize(ctx context.Context, in config.Invocation) error {
	var q ChangeSizeRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	g, err := r.newGit("")
	if err == nil {
		err = verifyCommits(ctx, g, q.Repo, q.Base, q.Tip)
	}
	var size Size
	if err == nil {
		size, err = changeSize(ctx, g, q.Repo, q.Base, q.Tip)
	}
	if err != nil {
		return r.gitFailed(ChangeSize, err, ReasonObjectError, "the change size cannot be computed")
	}
	return r.emit(Document{Step: ChangeSize, Outcome: OutcomeOK, ChangeSize: &ChangeSizeResult{Size: size}})
}

// sizeAttributes are the git attributes that place a file in a class, read from the tip's
// tree: linguist-generated, linguist-documentation and devflow-test.
var sizeAttributes = []string{"linguist-generated", "linguist-documentation", "devflow-test"}

// checkAttrBatch bounds the paths of one git check-attr command line.
const checkAttrBatch = 500

// changeSize returns the size of the change between the trees of base and tip: renames
// count as one file under the new path, and a binary file counts as a file without lines.
func changeSize(ctx context.Context, g *stepkit.Git, dir, base, tip string) (Size, error) {
	args := append(append([]string{"diff", "--numstat", "-z", "--diff-algorithm=myers"}, patchOptions...), base, tip, "--")
	out, err := g.Run(ctx, dir, args...)
	if err != nil {
		return Size{}, err
	}
	type numstat struct {
		path           string
		added, deleted int
	}
	var files []numstat
	var fields []string
	if len(out) > 0 {
		fields = strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	}
	for i := 0; i < len(fields); i++ {
		added, rest, _ := strings.Cut(fields[i], "\t")
		deleted, name, ok := strings.Cut(rest, "\t")
		if name == "" && i+2 < len(fields) {
			name, i = fields[i+2], i+2
		}
		f := numstat{path: name}
		if added != "-" || deleted != "-" {
			f.added, err = strconv.Atoi(added)
			if err == nil {
				f.deleted, err = strconv.Atoi(deleted)
			}
		}
		if !ok || name == "" || err != nil {
			return Size{}, fmt.Errorf("git diff --numstat printed %q", fields[i])
		}
		files = append(files, f)
	}
	attrs := make(map[string]map[string]string, len(files))
	for batch := range slices.Chunk(files, checkAttrBatch) {
		args := append([]string{"check-attr", "--source=" + tip, "-z"}, sizeAttributes...)
		args = append(args, "--")
		for _, f := range batch {
			args = append(args, f.path)
		}
		if out, err = g.Run(ctx, dir, args...); err != nil {
			return Size{}, err
		}
		triples := strings.Split(string(out), "\x00")
		for i := 0; i+2 < len(triples); i += 3 {
			if attrs[triples[i]] == nil {
				attrs[triples[i]] = make(map[string]string, len(sizeAttributes))
			}
			attrs[triples[i]][triples[i+1]] = triples[i+2]
		}
	}
	var s Size
	counts := map[fileClass][2]*int{
		classCode:      {&s.CodeAdded, &s.CodeDeleted},
		classTest:      {&s.TestAdded, &s.TestDeleted},
		classDoc:       {&s.DocAdded, &s.DocDeleted},
		classGenerated: {&s.GeneratedAdded, &s.GeneratedDeleted},
	}
	for _, f := range files {
		c := counts[classify(f.path, attrs[f.path])]
		s.Files, *c[0], *c[1] = s.Files+1, *c[0]+f.added, *c[1]+f.deleted
	}
	return s, nil
}

// fileClass is the class of a changed file in a change size.
type fileClass int

const (
	classCode fileClass = iota
	classTest
	classDoc
	classGenerated
)

// classify places a file by its attributes first: linguist-generated set makes it
// generated, else linguist-documentation set a document, else devflow-test set a test.
// Otherwise its name decides, unless the attribute of that class is unset: lock files of
// package managers are generated; names with _test., .test. or .spec., Python test_*.py,
// shell tests *-test.sh, test-*.sh, test_*.sh and *.bats, and files under a directory
// named test, tests, testdata, e2e, fixtures, __tests__, __fixtures__ or __mocks__ are
// tests; *.md, *.rst, *.adoc, LICENSE* and files under a directory named docs are
// documents. Everything else is code.
func classify(file string, attrs map[string]string) fileClass {
	mark := func(attr string) int {
		switch attrs[attr] {
		case "set", "true":
			return 1
		case "unset", "false":
			return -1
		}
		return 0
	}
	generated, doc, test := mark("linguist-generated"), mark("linguist-documentation"), mark("devflow-test")
	dir, name := path.Split(file)
	dirs := strings.Split(strings.TrimSuffix(dir, "/"), "/")
	switch {
	case generated > 0:
		return classGenerated
	case doc > 0:
		return classDoc
	case test > 0:
		return classTest
	case generated == 0 && slices.Contains(lockFiles, name):
		return classGenerated
	case test == 0 && (testName(name) || slices.ContainsFunc(dirs, func(d string) bool { return slices.Contains(testDirs, d) })):
		return classTest
	case doc == 0 && (docName(name) || slices.Contains(dirs, "docs")):
		return classDoc
	}
	return classCode
}

var (
	lockFiles = []string{"go.sum", "package-lock.json", "pnpm-lock.yaml", "yarn.lock", "Cargo.lock", "poetry.lock", "uv.lock"}
	testDirs  = []string{"test", "tests", "testdata", "e2e", "fixtures", "__tests__", "__fixtures__", "__mocks__"}
)

func testName(name string) bool {
	shell := strings.HasSuffix(name, ".sh")
	return strings.Contains(name, "_test.") || strings.Contains(name, ".test.") || strings.Contains(name, ".spec.") ||
		strings.HasPrefix(name, "test_") && strings.HasSuffix(name, ".py") || strings.HasSuffix(name, ".bats") ||
		shell && (strings.HasSuffix(name, "-test.sh") || strings.HasPrefix(name, "test-") || strings.HasPrefix(name, "test_"))
}

func docName(name string) bool {
	return strings.HasSuffix(name, ".md") || strings.HasSuffix(name, ".rst") || strings.HasSuffix(name, ".adoc") ||
		strings.HasPrefix(name, "LICENSE")
}
