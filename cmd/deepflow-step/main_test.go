package main

import (
	"bytes"
	"debug/buildinfo"
	"debug/elf"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	flowsteps "github.com/wangzw/deepflow/internal/flow/steps"
	"github.com/wangzw/deepflow/internal/stepkit"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// buildStep builds the step program through make build-step and returns its path.
func buildStep(t *testing.T) string {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("the step program is built for linux only")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "deepflow-step")
	build := exec.Command("make", "-C", root, "build-step", "STEP_OUT="+bin)
	if out, buildErr := build.CombinedOutput(); buildErr != nil {
		t.Fatalf("make build-step: %v\n%s", buildErr, out)
	}
	return bin
}

func TestStepBinaryListsSubcommands(t *testing.T) {
	bin := buildStep(t)

	f, err := elf.Open(bin)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			t.Errorf("the program has an interpreter segment: it is not statically linked")
		}
	}
	libs, err := f.ImportedLibraries()
	if err != nil {
		t.Fatal(err)
	}
	if len(libs) != 0 {
		t.Errorf("the program needs libraries %v", libs)
	}
	info, err := buildinfo.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	cgo := ""
	for _, s := range info.Settings {
		if s.Key == "CGO_ENABLED" {
			cgo = s.Value
		}
	}
	if cgo != "0" {
		t.Errorf("build information records CGO_ENABLED=%q, want 0", cgo)
	}

	run := func(args ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		err := cmd.Run()
		code := 0
		if err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("run %v: %v", args, err)
			}
			code = exitErr.ExitCode()
		}
		return code, stdout.String(), stderr.String()
	}

	code, stdout, stderr := run("list")
	var names []string
	for _, line := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		name, _, _ := strings.Cut(line, "\t")
		names = append(names, name)
	}
	want := []string{
		"flow-change-size", "flow-check-target", "flow-checkout", "flow-export-fix", "flow-fetch",
		"flow-ls-remote", "flow-verify-submission", "flow-worktree-check", "flow-worktree-create",
		"flow-worktree-remove",
		"train-basic-check", "train-drop", "train-fetch", "train-hold", "train-push", "train-replay", "train-restore", "train-sweep",
	}
	if code != int(stepkit.ExitOK) || !slices.Equal(names, want) {
		t.Errorf("list: code %d, names %v, stderr %q; want 0 and %v", code, names, stderr, want)
	}
	code, stdout, stderr = run("--help")
	if code != int(stepkit.ExitOK) || !strings.Contains(stdout+stderr, "list") {
		t.Errorf("--help: code %d, stdout %q, stderr %q; want 0 naming list", code, stdout, stderr)
	}
	code, _, stderr = run("no-such-step")
	if code != int(stepkit.ExitStepError) || strings.TrimSpace(stderr) == "" {
		t.Errorf("unknown subcommand: code %d, stderr %q; want %d and a message", code, stderr, stepkit.ExitStepError)
	}
}

// stepEnv is a git environment that ignores the user's and the system's configuration.
func stepEnv(t *testing.T, root string) []string {
	t.Helper()
	global := filepath.Join(root, "gitconfig")
	config := "[user]\n\tname = Test\n\temail = test@example.com\n[init]\n\tdefaultBranch = main\n"
	if err := os.WriteFile(global, []byte(config), 0o644); err != nil {
		t.Fatal(err)
	}
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + root,
		"GIT_CONFIG_GLOBAL=" + global,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES=" + filepath.Dir(root),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
	}
}

// TestStepProgramRunsTrainSteps runs the built program's train steps against a bare
// remote addressed by a file URL, with the arguments the requests build, and checks that
// every result decodes, that no output shows the URL, and that the main clone changes
// only in the remote-tracking ref and the train refs.
func TestStepProgramRunsTrainSteps(t *testing.T) {
	bin := buildStep(t)
	root := t.TempDir()
	env := stepEnv(t, root)
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	remote := filepath.Join(root, "remote.git")
	mainClone := filepath.Join(root, "main")
	loc := filepath.Join(mainClone, "worktrees", "unit")
	url := "file://" + remote
	git(root, "init", "-q", "--bare", remote)
	git(root, "init", "-q", mainClone)
	if err := os.WriteFile(filepath.Join(mainClone, ".git", "info", "exclude"), []byte("/worktrees/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	commit := func(dir, name string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		git(dir, "add", name)
		git(dir, "commit", "-q", "-m", name)
		return git(dir, "rev-parse", "HEAD")
	}
	commit(mainClone, "base.txt")
	git(mainClone, "push", "-q", url, "main")
	git(mainClone, "worktree", "add", "-q", "-b", "unit", loc, "main")
	unit := commit(loc, "unit.txt")

	state := func() string {
		refs := git(mainClone, "for-each-ref", "--format=%(refname) %(objectname)")
		var kept []string
		for _, line := range strings.Split(refs, "\n") {
			if !strings.HasPrefix(line, "refs/remotes/") && !strings.HasPrefix(line, "refs/deepflow/") {
				kept = append(kept, line)
			}
		}
		return git(mainClone, "rev-parse", "HEAD") + "\n" + git(mainClone, "status", "--porcelain") + "\n" + strings.Join(kept, "\n")
	}
	before := state()

	run := func(n steps.Name, args []string, wantCode stepkit.ExitCode) steps.Document {
		t.Helper()
		var stdout, stderr bytes.Buffer
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr, cmd.Env = &stdout, &stderr, env
		err := cmd.Run()
		code := 0
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr):
			code = exitErr.ExitCode()
		case err != nil:
			t.Fatalf("%s: %v", n, err)
		}
		if strings.Contains(stdout.String(), url) {
			t.Errorf("%s: stdout shows the URL: %q", n, stdout.String())
		}
		if code != int(wantCode) {
			t.Fatalf("%s: exit %d, want %d; stdout %q, stderr %q", n, code, wantCode, stdout.String(), stderr.String())
		}
		doc, err := steps.Decode(n, code, stdout.Bytes())
		if err != nil {
			t.Fatalf("%s: %v; stdout %q", n, err, stdout.String())
		}
		return doc
	}
	ok := stepkit.ExitOK

	doc := run(steps.Fetch, steps.FetchRequest{Repo: mainClone, URL: url, Target: "main", Build: "b1"}.Args(), ok)
	if doc.Fetch == nil || doc.Fetch.Commit == "" {
		t.Errorf("fetch: %+v", doc)
	}

	base := doc.Fetch.Commit
	doc = run(steps.Replay, steps.ReplayRequest{
		Repo: mainClone, Location: loc, Build: "b1", Base: base, Start: base, End: unit,
		CommitterName: "Train", CommitterEmail: "train@example.com", CommitterTime: time.Unix(1700000000, 0),
	}.Args(), ok)
	if doc.Replay == nil || doc.Replay.Tip == "" || doc.Replay.Tip == unit || doc.Replay.ReplayedTotal != 1 {
		t.Fatalf("replay: %+v", doc)
	}
	tip := doc.Replay.Tip
	if got := git(mainClone, "rev-parse", steps.BuildRef("b1")); got != tip {
		t.Errorf("build ref at %s, want %s", got, tip)
	}

	doc = run(steps.BasicCheck, steps.BasicCheckRequest{Location: loc, Build: "b1", Commit: tip, Command: "test -f unit.txt"}.Args(), ok)
	if doc.BasicCheck == nil || doc.BasicCheck.CommandExit != 0 {
		t.Errorf("basic check: %+v", doc)
	}
	doc = run(steps.BasicCheck, steps.BasicCheckRequest{Location: loc, Build: "b1", Commit: tip, Command: "exit 3"}.Args(), stepkit.ExitCheckFailed)
	if doc.BasicCheck == nil || doc.BasicCheck.CommandExit != 3 {
		t.Errorf("failed basic check: %+v", doc)
	}
	doc = run(steps.Restore, steps.RestoreRequest{Location: loc, Build: "b1"}.Args(), ok)
	if doc.Restore == nil || doc.Restore.Restored {
		t.Errorf("restore: %+v", doc)
	}

	doc = run(steps.Push, steps.PushRequest{Repo: mainClone, URL: url, Commit: tip, Branch: steps.SegmentBranch("b1"), Build: "b1"}.Args(), ok)
	if doc.Push == nil || doc.Push.AlreadyPresent {
		t.Errorf("push: %+v", doc)
	}
	if got := git(remote, "rev-parse", "refs/heads/"+steps.SegmentBranch("b1")); got != tip {
		t.Errorf("remote branch at %s, want %s", got, tip)
	}

	doc = run(steps.Hold, steps.HoldRequest{Repo: mainClone, Entry: "e1", Commit: tip}.Args(), ok)
	if doc.Refs == nil || doc.Refs.Ref == nil || doc.Refs.Ref.New != tip {
		t.Errorf("hold: %+v", doc)
	}
	doc = run(steps.Drop, steps.DropRequest{Repo: mainClone, Builds: []string{"b1"}}.Args(), ok)
	if doc.Refs == nil || doc.Refs.DeletedTotal != 1 {
		t.Errorf("drop: %+v", doc)
	}
	doc = run(steps.Sweep, steps.SweepRequest{Repo: mainClone, KeepEntries: []string{"e1"}}.Args(), ok)
	if doc.Refs == nil || doc.Refs.DeletedTotal != 0 || doc.Refs.KeptTotal != 1 {
		t.Errorf("sweep keeping e1: %+v", doc)
	}
	doc = run(steps.Sweep, steps.SweepRequest{Repo: mainClone}.Args(), ok)
	if doc.Refs == nil || doc.Refs.DeletedTotal != 1 {
		t.Errorf("sweep: %+v", doc)
	}

	if after := state(); after != before {
		t.Errorf("the main clone changed:\nbefore %q\nafter  %q", before, after)
	}
}

// TestStepProgramRunsFlowSteps runs the built program's flow steps against a bare remote
// addressed by a file URL, with the arguments the requests build, and checks that every
// result decodes and that no output shows the URL.
func TestStepProgramRunsFlowSteps(t *testing.T) {
	bin := buildStep(t)
	root := t.TempDir()
	env := stepEnv(t, root)
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	remote := filepath.Join(root, "remote.git")
	mainClone := filepath.Join(root, "main")
	loc := filepath.Join(mainClone, "worktrees", "unit")
	url := "file://" + remote
	git(root, "init", "-q", "--bare", remote)
	git(root, "init", "-q", mainClone)
	if err := os.WriteFile(filepath.Join(mainClone, ".git", "info", "exclude"), []byte("/worktrees/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mainClone, "base.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(mainClone, "add", "base.txt")
	git(mainClone, "commit", "-q", "-m", "base")
	start := git(mainClone, "rev-parse", "HEAD")
	git(mainClone, "push", "-q", url, "main")

	run := func(n flowsteps.Name, args []string, wantCode stepkit.ExitCode) flowsteps.Document {
		t.Helper()
		var stdout, stderr bytes.Buffer
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr, cmd.Env = &stdout, &stderr, env
		err := cmd.Run()
		code := 0
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr):
			code = exitErr.ExitCode()
		case err != nil:
			t.Fatalf("%s: %v", n, err)
		}
		if strings.Contains(stdout.String(), url) {
			t.Errorf("%s: stdout shows the URL: %q", n, stdout.String())
		}
		if code != int(wantCode) {
			t.Fatalf("%s: exit %d, want %d; stdout %q, stderr %q", n, code, wantCode, stdout.String(), stderr.String())
		}
		doc, err := flowsteps.Decode(n, code, stdout.Bytes())
		if err != nil {
			t.Fatalf("%s: %v; stdout %q", n, err, stdout.String())
		}
		return doc
	}
	ok := stepkit.ExitOK

	doc := run(flowsteps.LsRemote, flowsteps.LsRemoteRequest{Repo: mainClone, URL: url}.Args(), ok)
	if doc.LsRemote == nil || doc.LsRemote.Refs < 1 {
		t.Errorf("ls-remote: %+v", doc)
	}
	doc = run(flowsteps.CheckTarget, flowsteps.CheckTargetRequest{Repo: mainClone, URL: url, Target: "main", Path: "base.txt"}.Args(), ok)
	if doc.CheckTarget == nil || !doc.CheckTarget.Exists || !doc.CheckTarget.PathExists || doc.CheckTarget.Commit != start {
		t.Errorf("check-target: %+v", doc)
	}
	doc = run(flowsteps.WorktreeCreate, flowsteps.WorktreeCreateRequest{Repo: mainClone, Worktree: loc, Branch: "unit", Start: start}.Args(), ok)
	if doc.WorktreeCreate == nil || doc.WorktreeCreate.Start != start || doc.WorktreeCreate.AlreadyPresent {
		t.Errorf("worktree-create: %+v", doc)
	}
	if err := os.WriteFile(filepath.Join(loc, "unit.txt"), []byte("unit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(loc, "add", "unit.txt")
	git(loc, "commit", "-q", "-m", "unit")
	tip := git(loc, "rev-parse", "HEAD")

	doc = run(flowsteps.VerifySubmission, flowsteps.VerifySubmissionRequest{Repo: mainClone, Worktree: loc, Branch: "unit", Start: start, Tip: tip}.Args(), ok)
	if doc.VerifySubmission == nil || doc.VerifySubmission.Commits != 1 || len(doc.VerifySubmission.Problems) != 0 {
		t.Errorf("verify-submission: %+v", doc)
	}
	if err := os.WriteFile(filepath.Join(loc, "dirty.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	doc = run(flowsteps.VerifySubmission, flowsteps.VerifySubmissionRequest{Repo: mainClone, Worktree: loc, Branch: "unit", Start: start, Tip: tip}.Args(), stepkit.ExitCheckFailed)
	if doc.VerifySubmission == nil || !slices.Contains(doc.VerifySubmission.Problems, flowsteps.ProblemWorktreeDirty) {
		t.Errorf("verify-submission on a dirty worktree: %+v", doc)
	}
	doc = run(flowsteps.ChangeSize, flowsteps.ChangeSizeRequest{Repo: mainClone, Base: start, Tip: tip}.Args(), ok)
	if doc.ChangeSize == nil || doc.ChangeSize.Size.Files != 1 {
		t.Errorf("change-size: %+v", doc)
	}
	if err := os.Remove(filepath.Join(loc, "dirty.txt")); err != nil {
		t.Fatal(err)
	}
	doc = run(flowsteps.WorktreeRemove, flowsteps.WorktreeRemoveRequest{Repo: mainClone, Worktree: loc, Branch: "unit"}.Args(), ok)
	if doc.WorktreeRemove == nil || !doc.WorktreeRemove.WorktreeRemoved || !doc.WorktreeRemove.BranchDeleted {
		t.Errorf("worktree-remove: %+v", doc)
	}
}
