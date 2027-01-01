package steps

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// Subcommands returns the ten flow steps of the step program. Each writes its one result
// document to stdout and git's messages to stderr; the base environment of git is the
// process environment. Constructing the list starts nothing.
func Subcommands(stdout, stderr io.Writer) []stepkit.Subcommand {
	return (&runner{stdout: stdout, stderr: stderr}).subcommands()
}

// runner runs the actions of the steps: env is the base environment of git (nil: the
// process environment) and git the git executable (empty: git from the PATH).
type runner struct {
	stdout io.Writer
	stderr io.Writer
	env    []string
	git    string
}

func (r *runner) subcommands() []stepkit.Subcommand {
	actions := []struct {
		name   Name
		action config.ClientAction
	}{
		{CheckTarget, r.checkTarget},
		{Fetch, r.fetch},
		{Checkout, r.checkout},
		{WorktreeCreate, r.worktreeCreate},
		{WorktreeCheck, r.worktreeCheck},
		{WorktreeRemove, r.worktreeRemove},
		{VerifySubmission, r.verifySubmission},
		{ExportFix, r.exportFix},
		{ChangeSize, r.changeSize},
		{LsRemote, r.lsRemote},
	}
	subs := make([]stepkit.Subcommand, len(actions))
	for i, a := range actions {
		subs[i] = stepkit.Subcommand{Name: string(a.name), Spec: clientSpec(a.name), Action: a.action}
	}
	return subs
}

// newRequest gives each step an empty request, which is also the carrier of its
// command-line values.
var newRequest = map[Name]func() request{
	CheckTarget:      func() request { return &CheckTargetRequest{} },
	Fetch:            func() request { return &FetchRequest{} },
	Checkout:         func() request { return &CheckoutRequest{} },
	WorktreeCreate:   func() request { return &WorktreeCreateRequest{} },
	WorktreeCheck:    func() request { return &WorktreeCheckRequest{} },
	WorktreeRemove:   func() request { return &WorktreeRemoveRequest{} },
	VerifySubmission: func() request { return &VerifySubmissionRequest{} },
	ExportFix:        func() request { return &ExportFixRequest{} },
	ChangeSize:       func() request { return &ChangeSizeRequest{} },
	LsRemote:         func() request { return &LsRemoteRequest{} },
}

var shortHelp = map[Name]string{
	CheckTarget:      "Fetch a target and report whether it and a path on it exist",
	Fetch:            "Update the remote-tracking refs of targets and find tips on them",
	Checkout:         "Move a target's shared checkout to its remote-tracking ref",
	WorktreeCreate:   "Create a work branch and its worktree at a start",
	WorktreeCheck:    "Check a work branch and its worktree, rebuilding the worktree when asked",
	WorktreeRemove:   "Remove a worktree and its work branch",
	VerifySubmission: "Check a submission and export its change",
	ExportFix:        "Export the appended fixes and the conflict resolution of a fixed segment",
	ChangeSize:       "Compute the size of a change between two commits",
	LsRemote:         "List the refs of the registered remote",
}

var flagHelp = map[string][2]string{
	"repo":       {"PATH", "absolute path of the main clone"},
	"url":        {"URL", "registered address of the project's remote"},
	"target":     {"BRANCH", "target branch"},
	"path":       {"PATH", "path from the top of the target's tree"},
	"tip":        {"COMMIT", "full commit id"},
	"checkout":   {"PATH", "absolute path of the target's shared checkout"},
	"worktree":   {"PATH", "absolute path of the unit's worktree"},
	"branch":     {"BRANCH", "work branch"},
	"start":      {"COMMIT", "start of the work branch or of the approved range"},
	"replace":    {"COMMIT", "start of the unstarted branch being recreated"},
	"rebuild":    {"", "add a missing worktree from the branch"},
	"no-commits": {"", "check a report without commits"},
	"export":     {"PATH", "absolute path of the export file"},
	"end":        {"COMMIT", "end of the approved range"},
	"base":       {"COMMIT", "base commit"},
	"fix":        {"COMMIT", "appended fix in the fixed segment"},
}

// clientSpec returns the command-line specification of step n: every leaf is taken from
// the command line only and is not required, so that a missing or invalid value reaches
// the step and gives a usage document.
func clientSpec(n Name) config.ClientSpec {
	carrier := newRequest[n]()
	t := reflect.TypeOf(carrier).Elem()
	items := make(map[string]config.Item, t.NumField())
	for i := range t.NumField() {
		flag := t.Field(i).Tag.Get("config")
		items[flag] = config.Item{
			Origins: config.OriginFlag, FlagName: flag, Placeholder: flagHelp[flag][0], Description: flagHelp[flag][1],
		}
	}
	return config.ClientSpec{Short: shortHelp[n], Params: carrier, Items: items}
}

// input decodes the invocation into q and validates it. When an argument is missing or
// invalid it writes a usage document naming every such flag and returns the action's
// error.
func (r *runner) input(in config.Invocation, q request) error {
	err := in.Decode(q)
	if err == nil {
		err = q.Validate()
	}
	if err == nil {
		return nil
	}
	return r.fail(q.step(), ReasonUsage, err.Error())
}

// newGit returns the step's git runner for the registered URL, which may be empty.
func (r *runner) newGit(url string) (*stepkit.Git, error) {
	return stepkit.NewGit(stepkit.GitOptions{Executable: r.git, RemoteURL: url, Env: r.env})
}

// gitFailed writes the error document for a failed git call: reason unsafe-config with
// the refused keys when stepkit refused the repository's configuration, otherwise reason
// with detail, after err, which carries git's kept standard error, went to stderr. A nil
// err writes nothing to stderr.
func (r *runner) gitFailed(step Name, err error, reason Reason, detail string) error {
	var unsafe *stepkit.UnsafeConfigError
	if errors.As(err, &unsafe) {
		return r.fail(step, ReasonUnsafeConfig, "repository configuration sets refused keys: "+strings.Join(unsafe.Keys, ", "))
	}
	if err != nil {
		_, _ = fmt.Fprintln(r.stderr, err)
	}
	return r.fail(step, reason, detail)
}

const maxDetail = 64 << 10

// emit writes d with its schema set as the step's result document and returns the
// action's error: nil for OutcomeOK, otherwise an error carrying the outcome's exit code
// whose text reaches the step's standard error.
func (r *runner) emit(d Document) error {
	d.Schema = schemaVersion
	d.Detail = truncate(d.Detail, maxDetail)
	out, err := encodeDocument(d)
	if err == nil {
		_, err = r.stdout.Write(out)
	}
	if err != nil {
		return stepkit.Fail(stepkit.ExitStepError, fmt.Errorf("%s: write the result document: %w", d.Step, err))
	}
	code := exitCodes[d.Outcome]
	if code == stepkit.ExitOK {
		return nil
	}
	msg := string(d.Step) + ": " + string(d.Outcome)
	if d.Reason != "" {
		msg += ": " + string(d.Reason)
	}
	if d.Detail != "" {
		msg += ": " + d.Detail
	}
	if v := d.VerifySubmission; v != nil {
		msg += fmt.Sprint(": ", v.Problems)
	}
	return stepkit.Fail(code, errors.New(msg))
}

// fail writes an error document with reason and detail and returns the action's error.
func (r *runner) fail(step Name, reason Reason, detail string) error {
	return r.emit(Document{Step: step, Outcome: OutcomeError, Reason: reason, Detail: detail})
}

// truncate returns s cut to at most n bytes at a character boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func trackingRef(target string) string { return "refs/remotes/origin/" + target }

func branchRef(branch string) string { return "refs/heads/" + branch }

// readRef returns the object ref points to in dir, or "" when ref does not exist.
func readRef(ctx context.Context, g *stepkit.Git, dir, ref string) (string, error) {
	out, err := g.Run(ctx, dir, "for-each-ref", "--format=%(objectname) %(refname)", ref)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(out), "\n") {
		if value, name, ok := strings.Cut(line, " "); ok && name == ref {
			return value, nil
		}
	}
	return "", nil
}

// readPresentRef is readRef with an error for an absent ref.
func readPresentRef(ctx context.Context, g *stepkit.Git, dir, ref string) (string, error) {
	value, err := readRef(ctx, g, dir, ref)
	if err == nil && value == "" {
		err = fmt.Errorf("ref %s does not exist", ref)
	}
	return value, err
}

// commitExists reports whether commit names a commit object of dir.
func commitExists(ctx context.Context, g *stepkit.Git, dir, commit string) (bool, error) {
	_, err := g.Run(ctx, dir, "rev-parse", "--verify", "--quiet", "--end-of-options", commit+"^{commit}")
	return exitStatus(err, 1)
}

// verifyCommits returns an error naming the first of commits that is not a commit object
// of dir.
func verifyCommits(ctx context.Context, g *stepkit.Git, dir string, commits ...string) error {
	for _, c := range commits {
		ok, err := commitExists(ctx, g, dir, c)
		if err == nil && !ok {
			err = fmt.Errorf("commit %s is not in the repository", c)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// isAncestor reports whether a is an ancestor of b or b itself.
func isAncestor(ctx context.Context, g *stepkit.Git, dir, a, b string) (bool, error) {
	_, err := g.Run(ctx, dir, "merge-base", "--is-ancestor", a, b)
	return exitStatus(err, 1)
}

// exitStatus turns the error of a git call whose exit status answers a question into the
// answer: true for success, false for a *stepkit.GitError with status no, and the error
// for anything else.
func exitStatus(err error, no int) (bool, error) {
	var gitErr *stepkit.GitError
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &gitErr) && gitErr.ExitCode == no:
		return false, nil
	}
	return false, err
}

// gitWorktree is one worktree of a main clone as git worktree list reports it.
type gitWorktree struct {
	path string
	// branch is the checked-out branch as a full ref, empty for a detached HEAD.
	branch string
	// prunable reports that the worktree's directory is gone.
	prunable bool
}

// listWorktrees returns the worktrees of the main clone repo, the main worktree first.
func listWorktrees(ctx context.Context, g *stepkit.Git, repo string) ([]gitWorktree, error) {
	out, err := g.Run(ctx, repo, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return nil, err
	}
	var list []gitWorktree
	for _, field := range strings.Split(string(out), "\x00") {
		last := len(list) - 1
		switch {
		case strings.HasPrefix(field, "worktree "):
			list = append(list, gitWorktree{path: strings.TrimPrefix(field, "worktree ")})
		case last < 0:
		case strings.HasPrefix(field, "branch "):
			list[last].branch = strings.TrimPrefix(field, "branch ")
		case field == "prunable" || strings.HasPrefix(field, "prunable "):
			list[last].prunable = true
		}
	}
	return list, nil
}

// worktreeAt returns the worktree git lists at path, comparing also with path's symbolic
// links resolved, or nil.
func worktreeAt(list []gitWorktree, path string) *gitWorktree {
	forms := []string{path}
	if real, err := filepath.EvalSymlinks(path); err == nil {
		forms = append(forms, real)
	} else if dir, err := filepath.EvalSymlinks(filepath.Dir(path)); err == nil {
		forms = append(forms, filepath.Join(dir, filepath.Base(path)))
	}
	for i := range list {
		if slices.Contains(forms, list[i].path) {
			return &list[i]
		}
	}
	return nil
}

// checkedOutElsewhere reports whether a worktree whose directory exists, at another path
// than path, has branch checked out.
func checkedOutElsewhere(list []gitWorktree, branch, path string) bool {
	at := worktreeAt(list, path)
	for i := range list {
		if &list[i] != at && !list[i].prunable && list[i].branch == branch {
			return true
		}
	}
	return false
}

// occupied reports whether path, which lies inside repo, holds anything other than an
// empty directory. It reads the file system through an os.Root opened at repo.
func occupied(repo, path string) (bool, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return true, err
	}
	defer func() { _ = root.Close() }()
	rel, err := filepath.Rel(repo, path)
	if err != nil {
		return true, err
	}
	info, err := root.Lstat(rel)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	case err != nil:
		return true, err
	case !info.IsDir():
		return true, nil
	}
	dir, err := root.Open(rel)
	if err != nil {
		return true, err
	}
	defer func() { _ = dir.Close() }()
	if _, err = dir.Readdirnames(1); errors.Is(err, io.EOF) {
		return false, nil
	}
	return true, err
}

// writeExport writes content to path, which lies inside repo, through a temporary file and
// a rename in an os.Root opened at repo, creating missing directories, and describes the
// file.
func writeExport(repo, path string, content []byte) (*ExportFile, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	rel, err := filepath.Rel(repo, path)
	if err != nil {
		return nil, err
	}
	if err = root.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
		return nil, err
	}
	tmp := rel + ".tmp"
	if err = root.WriteFile(tmp, content, 0o644); err == nil {
		err = root.Rename(tmp, rel)
	}
	if err != nil {
		_ = root.Remove(tmp)
		return nil, err
	}
	sum := sha256.Sum256(content)
	return &ExportFile{Path: path, SHA256: hex.EncodeToString(sum[:]), Bytes: int64(len(content))}, nil
}
