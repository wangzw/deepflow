package steps

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// commandWaitDelay bounds how long the basic check waits for the command's output after the
// command ended or was stopped.
const commandWaitDelay = 2 * time.Second

// location is a build location that passed the location checks.
type location struct {
	dir   string
	git   *stepkit.Git
	root  *os.Root
	step  Name
	build string
}

// openLocation checks that dir is the top level of a linked worktree and opens its private
// git directory. On failure it writes the error document and returns the action's error.
func (r *runner) openLocation(ctx context.Context, step Name, build, dir string) (*location, error) {
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return nil, r.fail(step, build, ReasonLocationMissing, "the build location is not a directory")
	}
	g, err := r.newGit("")
	if err != nil {
		return nil, r.gitFailed(step, build, err, ReasonLocationInvalid, "git cannot be set up")
	}
	out, err := g.Run(ctx, dir, "rev-parse", "--path-format=absolute", "--show-toplevel", "--absolute-git-dir", "--git-common-dir")
	if err != nil {
		if ctx.Err() != nil {
			return nil, interrupted(ctx, step)
		}
		return nil, r.gitFailed(step, build, err, ReasonLocationInvalid, "the build location is not in a work tree")
	}
	var real []string
	for _, p := range append(strings.Split(strings.TrimSuffix(string(out), "\n"), "\n"), dir) {
		if resolved, rerr := filepath.EvalSymlinks(p); rerr == nil {
			real = append(real, resolved)
		}
	}
	if len(real) != 4 || real[0] != real[3] || real[1] == real[2] {
		return nil, r.fail(step, build, ReasonLocationInvalid, "the build location is not the top level of a linked worktree")
	}
	root, err := os.OpenRoot(real[1])
	if err != nil {
		return nil, r.fail(step, build, ReasonLocationInvalid, "the private git directory of the build location cannot be opened")
	}
	if !pointsBack(root, real[1], real[2], real[0]) {
		_ = root.Close()
		return nil, r.fail(step, build, ReasonLocationInvalid, "the private git directory does not belong to the build location")
	}
	return &location{dir: dir, git: g, root: root, step: step, build: build}, nil
}

// pointsBack reports whether the private git directory private, open as root, is a direct
// child of <common>/worktrees and its gitdir file names the .git file of top. A session can
// rewrite the .git file of its location, so the directory it names is not trusted until it
// names the location back.
func pointsBack(root *os.Root, private, common, top string) bool {
	if filepath.Dir(private) != filepath.Join(common, "worktrees") {
		return false
	}
	f, err := root.Open("gitdir")
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil {
		return false
	}
	back := strings.TrimSuffix(string(data), "\n")
	if !filepath.IsAbs(back) {
		back = filepath.Join(private, back)
	}
	resolved, err := filepath.EvalSymlinks(back)
	return err == nil && resolved == filepath.Join(top, ".git")
}

func (l *location) close() { _ = l.root.Close() }

// failed writes the error document for err, or writes none when the step's context ended.
func (r *runner) failed(ctx context.Context, l *location, err error, reason Reason, detail string) error {
	if ctx.Err() != nil {
		return interrupted(ctx, l.step)
	}
	return r.gitFailed(l.step, l.build, err, reason, detail)
}

// interrupted is the action's error when its context ended: no document is written and a
// marker stays for the next check or restore.
func interrupted(ctx context.Context, step Name) error {
	return stepkit.Fail(stepkit.ExitStepError, fmt.Errorf("%s: stopped: %w", step, context.Cause(ctx)))
}

// basicCheck is the action of train-basic-check: it switches the build location to the
// commit, runs the command there and puts the location back.
func (r *runner) basicCheck(ctx context.Context, in config.Invocation) error {
	var q BasicCheckRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	l, err := r.openLocation(ctx, BasicCheck, q.Build, q.Location)
	if err != nil {
		return err
	}
	defer l.close()
	m, found, err := readMarker(l.root)
	if err != nil {
		return r.failed(ctx, l, err, ReasonRestoreFailed, "the marker cannot be read; it stays")
	}
	if found {
		err = r.restoreLocation(ctx, l, m)
	} else {
		err = r.checkClean(ctx, l)
	}
	if err != nil {
		return err
	}
	if err = verifyCommit(ctx, l.git, l.dir, q.Commit); err != nil {
		return r.failed(ctx, l, err, ReasonObjectError, "commit "+q.Commit+" is not in the repository")
	}
	start, err := currentHead(ctx, l.git, l.dir)
	if err != nil {
		return r.failed(ctx, l, err, ReasonObjectError, "HEAD of the build location cannot be recorded")
	}
	start.target, start.build = q.Commit, q.Build
	if err = writeMarker(l.root, start); err != nil {
		return r.failed(ctx, l, err, ReasonSwitchFailed, "the marker cannot be written")
	}
	if _, err = l.git.Run(ctx, l.dir, "switch", "-q", "--detach", q.Commit); err != nil {
		if ctx.Err() != nil {
			return interrupted(ctx, l.step)
		}
		if rerr := r.restoreLocation(ctx, l, start); rerr != nil {
			return rerr
		}
		return r.gitFailed(l.step, l.build, err, ReasonSwitchFailed, "the build location cannot be switched to "+q.Commit)
	}
	code, runErr := r.runCommand(ctx, l.dir, q.Command)
	if ctx.Err() != nil {
		return interrupted(ctx, l.step)
	}
	if err = r.restoreLocation(ctx, l, start); err != nil {
		return err
	}
	d := Document{Step: BasicCheck, Build: q.Build, BasicCheck: &BasicCheckResult{CommandExit: code, RecoveredPrevious: found}}
	switch {
	case runErr != nil:
		_, _ = fmt.Fprintln(r.stderr, runErr)
		d.Outcome, d.Reason, d.Detail = OutcomeError, ReasonCommandNotRun, "sh cannot be started"
	case code == 0:
		d.Outcome = OutcomeOK
	case code == 126 || code == 127:
		d.Outcome, d.Reason = OutcomeError, ReasonCommandNotRun
	case code > 128:
		d.Outcome, d.Reason = OutcomeError, ReasonCommandKilled
	default:
		d.Outcome = OutcomeCheckFailed
	}
	return r.emit(d)
}

// checkClean refuses a location with a per-worktree lock file, a tracked change or an
// untracked file that is not ignored, writing the error document.
func (r *runner) checkClean(ctx context.Context, l *location) error {
	var held []string
	for _, name := range perWorktreeLocks {
		if _, err := l.root.Lstat(name); !errors.Is(err, os.ErrNotExist) {
			held = append(held, name)
		}
	}
	if len(held) > 0 {
		return r.fail(l.step, l.build, ReasonLocationLocked, "lock files in the private git directory: "+strings.Join(held, ", "))
	}
	out, err := l.git.Run(ctx, l.dir, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return r.failed(ctx, l, err, ReasonStatusFailed, "the status of the build location cannot be read")
	}
	if len(out) > 0 {
		return r.fail(l.step, l.build, ReasonLocationDirty, "the build location has uncommitted changes or untracked files that are not ignored")
	}
	return nil
}

// currentHead returns the marker's record of where HEAD of the checkout dir is.
func currentHead(ctx context.Context, g *stepkit.Git, dir string) (marker, error) {
	m := marker{kind: markerBranch}
	out, err := g.Run(ctx, dir, "symbolic-ref", "-q", "HEAD")
	if err != nil {
		m.kind = markerDetached
		if out, err = g.Run(ctx, dir, "rev-parse", "--verify", "-q", "HEAD"); err != nil {
			return m, err
		}
	}
	m.head = strings.TrimSuffix(string(out), "\n")
	if !m.valid() {
		return m, errors.New("HEAD is neither a branch nor a commit")
	}
	return m, nil
}

// runCommand runs command with sh -c in dir, with its standard input closed, its output on
// the step's standard error and the step's environment, in a process group of its own. It
// returns the command's exit status, 128 plus the signal number when a signal ended it, or
// 127 and the error when sh cannot start. When ctx ends it kills the group; after sh ends
// it kills what is left of the group.
func (r *runner) runCommand(ctx context.Context, dir, command string) (int, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", command) //nolint:gosec // G204: the basic check runs the project's own check command by design.
	cmd.Dir = dir
	cmd.Env = r.env
	cmd.Stdout, cmd.Stderr = r.stderr, r.stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return killGroup(cmd.Process.Pid) }
	cmd.WaitDelay = commandWaitDelay
	err := cmd.Run()
	if cmd.Process != nil {
		_ = killGroup(cmd.Process.Pid)
	}
	state := cmd.ProcessState
	if state == nil {
		return 127, err
	}
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal()), nil
	}
	return state.ExitCode(), nil
}

func killGroup(pgid int) error {
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}
