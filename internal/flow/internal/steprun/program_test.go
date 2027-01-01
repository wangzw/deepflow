package steprun

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
	"github.com/wangzw/deepflow/internal/flow/steps"
	"github.com/wangzw/deepflow/internal/stepkit"
)

// program runs one step's arguments, writing to stdout and stderr, and returns its exit
// code.
type program func(ctx context.Context, args []string, stdout, stderr io.Writer) int

// stepProgram is the step program's flow steps.
func stepProgram(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return stepkit.Main(ctx, steps.Subcommands(stdout, stderr), args, stdout, stderr)
}

// emulator is an in-process exec over porttest.Exec. StartStep runs the program at once
// and keeps its exit code and output as a command under the request's key: the same key
// with the same request returns that command without running it again, with another
// request it is refused. Command reports a kept command exited and ReadOutput serves its
// output.
type emulator struct {
	*porttest.Exec
	program  program
	mu       sync.Mutex
	keys     map[ids.IdempotencyKey]ids.CommandID
	commands map[ids.CommandID]*emulated
}

type emulated struct {
	req    port.StepRequest
	code   int
	stdout []byte
	stderr []byte
}

func newEmulator(p program) *emulator {
	em := &emulator{program: p, keys: map[ids.IdempotencyKey]ids.CommandID{}, commands: map[ids.CommandID]*emulated{}}
	em.Exec = &porttest.Exec{
		ResumeProjectSandboxFunc: func(context.Context, ids.ProjectID) error { return nil },
		StartStepFunc:            em.startStep,
		CommandFunc:              em.command,
		ReadOutputFunc:           em.readOutput,
	}
	return em
}

// ran returns the number of commands the emulator ran.
func (em *emulator) ran() int {
	em.mu.Lock()
	defer em.mu.Unlock()
	return len(em.commands)
}

func (em *emulator) startStep(ctx context.Context, req port.StepRequest) (port.StepStart, error) {
	em.mu.Lock()
	defer em.mu.Unlock()
	if id, ok := em.keys[req.Key]; ok {
		if !reflect.DeepEqual(em.commands[id].req, req) {
			return port.StepStart{}, port.ErrIdempotencyConflict
		}
		return port.StepStart{Command: id, State: port.CommandStateFinished}, nil
	}
	var stdout, stderr bytes.Buffer
	code := em.program(ctx, req.Args, &stdout, &stderr)
	id := ids.CommandID(fmt.Sprintf("emulated-%d", len(em.commands)+1))
	em.keys[req.Key] = id
	em.commands[id] = &emulated{req: req, code: code, stdout: stdout.Bytes(), stderr: stderr.Bytes()}
	return port.StepStart{Command: id, State: port.CommandStateStarting}, nil
}

func (em *emulator) command(_ context.Context, id ids.CommandID) (port.CommandStatus, error) {
	em.mu.Lock()
	defer em.mu.Unlock()
	c, ok := em.commands[id]
	if !ok {
		return port.CommandStatus{}, port.ErrNoSuchCommand
	}
	code := c.code
	return port.CommandStatus{
		State: port.CommandStateFinished, Reason: port.EndReasonExited, ExitCode: &code,
		ConfirmedStarted: true, BackendReachable: true,
	}, nil
}

func (em *emulator) readOutput(_ context.Context, req port.OutputRequest) (port.OutputChunk, error) {
	em.mu.Lock()
	defer em.mu.Unlock()
	c, ok := em.commands[req.Command]
	if !ok {
		return port.OutputChunk{}, port.ErrNoSuchCommand
	}
	data := c.stdout
	if req.Stream == port.StreamStderr {
		data = c.stderr
	}
	from := min(int(req.Offset), len(data))
	to := min(from+req.Limit, len(data))
	return port.OutputChunk{Data: data[from:to], Next: int64(to), End: to == len(data)}, nil
}

// isolateGit gives git an empty configuration for the step program, which reads the
// process environment, so the test that calls it cannot run in parallel. It returns the
// same environment for the test's own git commands, which start from nothing else.
func isolateGit(t *testing.T, root string) []string {
	env := []string{
		"HOME=" + t.TempDir(), "LC_ALL=C", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
		"GIT_CEILING_DIRECTORIES=" + filepath.Dir(root),
	}
	for _, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		t.Setenv(name, value)
	}
	t.Setenv("GIT_CONFIG_COUNT", "")
	return append(env, "PATH="+os.Getenv("PATH"))
}

// newRepository makes under root a bare remote and a main clone with main checked out,
// .workflow/ excluded and two commits pushed to the remote. It returns the main clone,
// the remote's URL and the two commits.
func newRepository(t *testing.T, env []string, root string) (repo, url, base, tip string) {
	remote := filepath.Join(root, "remote.git")
	repo = filepath.Join(root, "project")
	env = slices.Concat(env, []string{
		"GIT_AUTHOR_NAME=Dev", "GIT_AUTHOR_EMAIL=dev@example.invalid", "GIT_AUTHOR_DATE=1577836800 +0000",
		"GIT_COMMITTER_NAME=Dev", "GIT_COMMITTER_EMAIL=dev@example.invalid", "GIT_COMMITTER_DATE=1577836800 +0000",
	})
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	commit := func(message, content string) string {
		if err := os.WriteFile(filepath.Join(repo, "a.go"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		git(repo, "add", "a.go")
		git(repo, "commit", "-q", "-m", message)
		return git(repo, "rev-parse", "HEAD")
	}
	git(root, "init", "-q", "--bare", "-b", "main", remote)
	git(root, "init", "-q", "-b", "main", repo)
	if err := os.WriteFile(filepath.Join(repo, ".git", "info", "exclude"), []byte("/.workflow/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	base = commit("base", "package a\n")
	tip = commit("tip", "package a\n\nconst A = 1\n")
	url = "file://" + remote
	git(repo, "push", "-q", url, "main")
	return repo, url, base, tip
}

// TestRunRealProgram runs the step program's flow steps through Run and the emulator: a
// worktree is created, and created again under a new execution key as after a timeout;
// a change is measured; the remote's refs are listed with standard error asked, as
// registration does.
func TestRunRealProgram(t *testing.T) {
	root := t.TempDir()
	repo, url, base, tip := newRepository(t, isolateGit(t, root), root)
	em := newEmulator(stepProgram)
	r := New(em, clocktest.New(waitStart))
	ctx := tenantContext(t)

	run := func(key ids.IdempotencyKey, step Step, stderr bool) Result {
		t.Helper()
		req := validRequest(step)
		req.Key, req.Stderr = key, stderr
		got, err := r.Run(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if got.Ending != EndResult || !got.Done() || got.Counted() || got.Document.Outcome != steps.OutcomeOK {
			t.Fatalf("%s: Ending %s Done %v Counted %v, Detail %q", got.Step, got.Ending, got.Done(), got.Counted(), got.Detail)
		}
		return got
	}

	worktree := filepath.Join(repo, ".workflow", "worktrees", "u-1")
	create := steps.WorktreeCreateRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: base}
	first := run("action-1#0", create, false)
	want := steps.WorktreeCreateResult{Branch: "unit/u-1", Path: worktree, Start: base}
	if got := first.Document.WorktreeCreate; got == nil || *got != want {
		t.Errorf("first run: %+v, want %+v", got, want)
	}
	redo := run("action-1#1", create, false)
	want.AlreadyPresent = true
	if got := redo.Document.WorktreeCreate; got == nil || *got != want {
		t.Errorf("redo: %+v, want %+v", got, want)
	}
	if redo.Command == first.Command || em.ran() != 2 {
		t.Errorf("redo ran command %q after %q, %d commands in all", redo.Command, first.Command, em.ran())
	}

	size := run("action-2#0", steps.ChangeSizeRequest{Repo: repo, Base: base, Tip: tip}, false)
	if got := size.Document.ChangeSize; got == nil || got.Size != (steps.Size{Files: 1, CodeAdded: 2}) {
		t.Errorf("change size: %+v", got)
	}

	refs := run("register-1", steps.LsRemoteRequest{Repo: repo, URL: url}, true)
	if got := refs.Document.LsRemote; got == nil || got.Refs != 2 || len(refs.Stderr) != 0 || refs.StderrCut { // HEAD and main
		t.Errorf("ls-remote: %+v, Stderr %q, cut %v", got, refs.Stderr, refs.StderrCut)
	}

	for _, req := range startRequests(em.Calls()) {
		if req.MainClone != repo || req.Dir != repo {
			t.Errorf("%s: main clone %q, directory %q, want %q", req.Key, req.MainClone, req.Dir, repo)
		}
	}
}
