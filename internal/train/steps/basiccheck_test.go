package steps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

func basicCheckAction(r *runner) config.ClientAction { return r.basicCheck }
func restoreAction(r *runner) config.ClientAction    { return r.restore }

// changes is a check command that changes a tracked file, stages a new file and adds an
// untracked file, an ignored file and a nested directory.
const changes = "echo changed >> a.txt; echo staged > s.txt; git add s.txt; echo u > u.txt; echo n > new.log; mkdir -p n/d; echo f > n/d/f.txt"

// checkFixture is a fixture with *.log ignored, an ignored file keep.log in the build
// location and a commit m1 on the target branch that the unit has not seen; it returns m1.
func checkFixture(t *testing.T) (*fixture, string) {
	t.Helper()
	f := newFixture(t)
	f.write(f.main, ".git/info/exclude", "/worktrees/\n*.log\n")
	f.write(f.loc, "keep.log", "keep\n")
	return f, f.commit(f.main, "m1", map[string]string{"m.txt": "m1\n"})
}

func (f *fixture) checkRequest(commit, command string) BasicCheckRequest {
	return BasicCheckRequest{Location: f.loc, Build: "b1", Commit: commit, Command: command}
}

func (f *fixture) privateDir() string {
	f.t.Helper()
	return f.realPath(f.git(f.loc, "rev-parse", "--absolute-git-dir"))
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// project is the state of the build location, the main clone and the second worktree.
type project struct{ loc, main, other snapshot }

func (f *fixture) project(skipRefs ...string) project {
	f.t.Helper()
	skip := append([]string{"refs/deepflow/"}, skipRefs...)
	return project{f.snapshot(f.loc, skip...), f.snapshot(f.main, skip...), f.snapshot(f.other, skip...)}
}

func assertProject(t *testing.T, before, after project) {
	t.Helper()
	assertUnchanged(t, "build location", before.loc, after.loc)
	assertUnchanged(t, "main clone", before.main, after.main)
	assertUnchanged(t, "second worktree", before.other, after.other)
}

// assertCheck fails the test unless run is a train-basic-check document of build b1 with
// outcome, reason and result, and the marker is gone.
func (f *fixture) assertCheck(t *testing.T, run stepRun, outcome Outcome, reason Reason, exit int, recovered bool) {
	t.Helper()
	d := run.document(t, BasicCheck)
	want := BasicCheckResult{CommandExit: exit, RecoveredPrevious: recovered}
	if d.Outcome != outcome || d.Reason != reason || d.Build != "b1" || d.BasicCheck == nil || *d.BasicCheck != want {
		t.Fatalf("document %+v with result %+v, want %s %q %+v (stderr %q)", d, d.BasicCheck, outcome, reason, want, run.stderr)
	}
	if exists(filepath.Join(f.privateDir(), markerName)) {
		t.Error("the marker remains")
	}
}

// lockLocation creates the lock file name in the build location's private git directory
// and checks with plain git that it stops git there.
func (f *fixture) lockLocation(name string) {
	f.t.Helper()
	f.write(f.privateDir(), name, "")
	control := map[string][]string{
		"index.lock": {"update-index", "--refresh"},
		"HEAD.lock":  {"symbolic-ref", "HEAD", "refs/heads/unit"},
	}[name]
	if _, err := f.run(f.loc, nil, control...); err == nil {
		f.t.Fatalf("control: git %v succeeded while %s is held", control, name)
	}
}

// runStepWith is runStep with a context and a git executable.
func runStepWith(ctx context.Context, env []string, git string, action func(*runner) config.ClientAction, args ...string) stepRun {
	var stdout, stderr bytes.Buffer
	r := &runner{stdout: &stdout, stderr: &stderr, env: env, git: git}
	n := Name(args[0])
	sub := stepkit.Subcommand{Name: string(n), Spec: clientSpec(n), Action: action(r)}
	code := stepkit.Main(ctx, []stepkit.Subcommand{sub}, args, &stdout, &stderr)
	return stepRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

// blockingGit returns a git executable that runs git, except that its at-th run of
// subcommand sub creates reached and waits instead.
func (f *fixture) blockingGit(sub string, at int, reached string) string {
	f.t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		f.t.Fatal(err)
	}
	count := shellQuote(filepath.Join(f.root, "count"))
	script := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = %s ]; then\n\tn=$(( $(cat %s 2>/dev/null || echo 0) + 1 ))\n\techo \"$n\" > %s\n\tif [ \"$n\" -eq %d ]; then : > %s; exec sleep 60; fi\nfi\nexec %s \"$@\"\n",
		sub, count, count, at, shellQuote(reached), shellQuote(real))
	path := filepath.Join(f.root, "blocking-git")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		f.t.Fatal(err)
	}
	// A parallel test that forks between the write and the close holds the file open for
	// writing until its child executes, and exec then fails with ETXTBSY.
	for deadline := time.Now().Add(30 * time.Second); ; {
		err := exec.Command(path, "--version").Run()
		if !errors.Is(err, syscall.ETXTBSY) {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	return path
}

// groupMember is a shell fragment that starts a background process of the command's group
// that would run for a minute, and returns once the process has written its pid to pidFile.
func groupMember(pidFile string) string {
	return "sh -c " + shellQuote("echo $$ > "+shellQuote(pidFile)+"; exec sleep 60") + " >/dev/null 2>&1 & " +
		"while [ ! -s " + shellQuote(pidFile) + " ]; do sleep 0.01; done;"
}

// waitGone fails the test unless the process whose pid is in pidFile has ended, or is only
// a zombie waiting to be reaped, within 30 seconds.
func waitGone(t *testing.T, pidFile string) {
	t.Helper()
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid := strings.TrimSpace(string(data))
	deadline := time.Now().Add(30 * time.Second)
	for {
		stat, err := os.ReadFile("/proc/" + pid + "/stat")
		if err != nil {
			return
		}
		if _, state, ok := strings.Cut(string(stat[strings.LastIndexByte(string(stat), ')'):]), " "); ok && strings.HasPrefix(state, "Z") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a process of the command's group outlived the check (pid %s)", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// checkPhases are the points at which interruptAt stops a check: the marker written, the
// location switched, the command running after it changed the location, the command
// ended, and the location switched back.
var checkPhases = []string{"marker", "switched", "command", "ran", "restored"}

// interruptAt runs train-basic-check of commit m1 until it reaches phase, ends its context
// there and checks that the check wrote no document, left the marker and ended the
// command's whole process group.
func (f *fixture) interruptAt(t *testing.T, phase, m1 string) {
	t.Helper()
	reached := filepath.Join(f.root, "reached")
	member := filepath.Join(f.root, "member.pid")
	command, git := changes, ""
	switch phase {
	case "marker":
		git = f.blockingGit("switch", 1, reached)
	case "switched":
		command = ": > " + shellQuote(reached) + "; sleep 60"
	case "command":
		command = changes + "; " + groupMember(member) + " : > " + shellQuote(reached) + "; wait"
	case "ran":
		git = f.blockingGit("clean", 1, reached)
	case "restored":
		git = f.blockingGit("clean", 2, reached)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan stepRun, 1)
	args := f.checkRequest(m1, command).Args()
	go func() { done <- runStepWith(ctx, f.env, git, basicCheckAction, args...) }()
	deadline := time.Now().Add(30 * time.Second)
	for !exists(reached) {
		select {
		case run := <-done:
			t.Fatalf("the check ended before %s: exit %d, stdout %q, stderr %q", phase, run.code, run.stdout, run.stderr)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("the check did not reach %s", phase)
		}
	}
	cancel()
	run := <-done
	if run.code != int(stepkit.ExitStepError) || run.stdout != "" {
		t.Fatalf("interrupted at %s: exit %d, stdout %q, want 1 and no document (stderr %q)", phase, run.code, run.stdout, run.stderr)
	}
	if !exists(filepath.Join(f.privateDir(), markerName)) {
		t.Fatalf("interrupted at %s: no marker", phase)
	}
	if phase == "command" {
		waitGone(t, member)
	}
}

// TestBasicCheckOnBase checks that a passing check runs the command on the commit with the
// step's environment and closed input, and puts the build location back, ignored files
// kept.
func TestBasicCheckOnBase(t *testing.T) {
	t.Parallel()

	t.Run("L1a", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		origHead := filepath.Join(f.privateDir(), "ORIG_HEAD")
		if err := os.Remove(origHead); err != nil {
			t.Fatal(err)
		}
		before := f.project()
		seen := filepath.Join(f.root, "seen")
		command := "git rev-parse HEAD > " + shellQuote(seen) + "; printf '%s\\n' \"$DEEPFLOW_CHECK_VALUE\" >> " + shellQuote(seen) +
			"; cat >> " + shellQuote(seen) + "; " + changes + "; echo to-stdout; echo to-stderr >&2"
		env := append(slices.Clone(f.env), "DEEPFLOW_CHECK_VALUE=passed")
		run := runStep(t, env, basicCheckAction, f.checkRequest(m1, command).Args()...)
		f.assertCheck(t, run, OutcomeOK, "", 0, false)
		assertProject(t, before, f.project())
		if got, _ := os.ReadFile(seen); string(got) != m1+"\npassed\n" {
			t.Errorf("the command saw %q, want HEAD %s, the step's environment and no input", got, m1)
		}
		for _, name := range []string{"keep.log", "new.log"} {
			if !exists(filepath.Join(f.loc, name)) {
				t.Errorf("ignored file %s is gone", name)
			}
		}
		if exists(origHead) {
			t.Error("ORIG_HEAD was written")
		}
		if !strings.Contains(run.stderr, "to-stdout") || !strings.Contains(run.stderr, "to-stderr") || strings.Contains(run.stdout, "to-") {
			t.Errorf("the command's output is not on the step's stderr only: stdout %q, stderr %q", run.stdout, run.stderr)
		}
	})

	t.Run("L1g", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		f.git(f.loc, "switch", "-q", "--detach")
		before := f.project()
		run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, changes).Args()...)
		f.assertCheck(t, run, OutcomeOK, "", 0, false)
		assertProject(t, before, f.project())
	})

	t.Run("files ignored only at the checked commit", func(t *testing.T) {
		t.Parallel()
		f, _ := checkFixture(t)
		m2 := f.commit(f.main, "m2", map[string]string{".gitignore": "gen/\n"})
		before := f.project()
		run := runStep(t, f.env, basicCheckAction, f.checkRequest(m2, "mkdir gen && echo x > gen/x").Args()...)
		f.assertCheck(t, run, OutcomeOK, "", 0, false)
		assertProject(t, before, f.project())
	})

	t.Run("location through a symbolic link", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		link := filepath.Join(f.root, "link")
		if err := os.Symlink(f.loc, link); err != nil {
			t.Fatal(err)
		}
		before := f.project()
		q := f.checkRequest(m1, changes)
		q.Location = link
		f.assertCheck(t, runStep(t, f.env, basicCheckAction, q.Args()...), OutcomeOK, "", 0, false)
		assertProject(t, before, f.project())
	})
}

// TestBasicCheckFailed checks that a command exit from 1 to 125 or 128 is a failed check
// with the location put back.
func TestBasicCheckFailed(t *testing.T) {
	t.Parallel()
	for _, exit := range []int{3, 128} {
		t.Run(map[int]string{3: "L1b", 128: "exit 128"}[exit], func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			before := f.project()
			run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, changes+"; exit "+strconv.Itoa(exit)).Args()...)
			f.assertCheck(t, run, OutcomeCheckFailed, "", exit, false)
			assertProject(t, before, f.project())
		})
	}
}

// TestBasicCheckStepError checks the step errors of the check: a command that did not run
// or was killed, with the location put back, and the refusals that change nothing.
func TestBasicCheckStepError(t *testing.T) {
	t.Parallel()

	commands := []struct {
		name    string
		command string
		reason  Reason
		exit    int
	}{
		{"L1c", "no-such-command-of-deepflow", ReasonCommandNotRun, 127},
		{"L1e", "exit 126", ReasonCommandNotRun, 126},
		{"L1d", "kill -KILL $$", ReasonCommandKilled, 137},
		{"L1f", "exit 255", ReasonCommandKilled, 255},
	}
	for _, c := range commands {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			before := f.project()
			run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, changes+"; "+c.command).Args()...)
			f.assertCheck(t, run, OutcomeError, c.reason, c.exit, false)
			assertProject(t, before, f.project())
		})
	}

	refusals := []struct {
		name   string
		setup  func(f *fixture, q *BasicCheckRequest)
		reason Reason
	}{
		{"L2a", func(f *fixture, _ *BasicCheckRequest) { f.write(f.loc, "a.txt", "changed\n") }, ReasonLocationDirty},
		{"L2b", func(f *fixture, _ *BasicCheckRequest) { f.write(f.loc, "u.txt", "u\n") }, ReasonLocationDirty},
		{"L2c", func(f *fixture, q *BasicCheckRequest) { q.Location = filepath.Join(f.root, "missing") }, ReasonLocationMissing},
		{"L2e", func(f *fixture, q *BasicCheckRequest) {
			q.Location = filepath.Join(f.root, "plain")
			f.write(q.Location, "p.txt", "p\n")
		}, ReasonLocationInvalid},
		{"main clone", func(f *fixture, q *BasicCheckRequest) { q.Location = f.main }, ReasonLocationInvalid},
		{"directory inside the main clone", func(f *fixture, q *BasicCheckRequest) {
			q.Location = filepath.Join(f.main, "sub")
			if err := os.Mkdir(q.Location, 0o755); err != nil {
				f.t.Fatal(err)
			}
		}, ReasonLocationInvalid},
		{"directory inside the build location", func(f *fixture, q *BasicCheckRequest) {
			q.Location = filepath.Join(f.loc, "d")
		}, ReasonLocationInvalid},
		{"git file points at another worktree", func(f *fixture, _ *BasicCheckRequest) {
			f.write(f.loc, ".git", "gitdir: "+f.realPath(f.git(f.other, "rev-parse", "--absolute-git-dir"))+"\n")
		}, ReasonLocationInvalid},
		{"L2f", func(_ *fixture, q *BasicCheckRequest) { q.Commit = strings.Repeat("e", 40) }, ReasonObjectError},
		{"L4a", func(f *fixture, _ *BasicCheckRequest) { f.lockLocation("index.lock") }, ReasonLocationLocked},
		{"L4b", func(f *fixture, _ *BasicCheckRequest) { f.lockLocation("HEAD.lock") }, ReasonLocationLocked},
		{"refused repository key", func(f *fixture, _ *BasicCheckRequest) { f.refuseKey(f.main) }, ReasonUnsafeConfig},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			q := f.checkRequest(m1, changes)
			c.setup(f, &q)
			before := f.project()
			run := runStep(t, f.env, basicCheckAction, q.Args()...)
			if c.reason == ReasonUnsafeConfig {
				assertUnsafe(t, run, BasicCheck)
			} else {
				assertError(t, run.document(t, BasicCheck), c.reason)
			}
			assertProject(t, before, f.project())
		})
	}
}

// TestBasicCheckInterrupted checks that a check stopped at any phase is repaired by a rerun
// of the check (the repair by train-restore from the same start is in TestRestore), and
// that stale per-worktree lock files beside the marker are removed: index.lock by
// train-restore (L4c), HEAD.lock by the next check (L4d).
func TestBasicCheckInterrupted(t *testing.T) {
	t.Parallel()
	for _, phase := range checkPhases {
		t.Run("L3 "+phase, func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			before := f.project()
			f.interruptAt(t, phase, m1)
			run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, "true").Args()...)
			f.assertCheck(t, run, OutcomeOK, "", 0, true)
			assertProject(t, before, f.project())
		})
	}

	t.Run("L4c", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		before := f.project()
		f.interruptAt(t, "switched", m1)
		f.lockLocation("index.lock")
		assertRestored(t, runStep(t, f.env, restoreAction, f.restoreRequest().Args()...), true)
		assertProject(t, before, f.project())
	})

	t.Run("L4d", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		before := f.project()
		f.interruptAt(t, "switched", m1)
		f.lockLocation("HEAD.lock")
		run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, "true").Args()...)
		f.assertCheck(t, run, OutcomeOK, "", 0, true)
		assertProject(t, before, f.project())
	})
}

// procStat returns the process group and the session of process pid.
func procStat(t *testing.T, pid string) (pgrp, session string) {
	t.Helper()
	data, err := os.ReadFile("/proc/" + pid + "/stat")
	if err != nil {
		t.Fatal(err)
	}
	return procStatFields(t, string(data))
}

func procStatFields(t *testing.T, stat string) (pgrp, session string) {
	t.Helper()
	fields := strings.Fields(stat[strings.LastIndexByte(stat, ')')+1:])
	if len(fields) < 4 {
		t.Fatalf("malformed stat %q", stat)
	}
	return fields[2], fields[3]
}

// TestBasicCheckConcurrency checks that shared locks and a concurrent engineer in the
// second worktree do not disturb the check, and that the command runs in a process group
// of its own inside the step's session, which is ended when the command ends.
func TestBasicCheckConcurrency(t *testing.T) {
	t.Parallel()

	locks := map[string]func(f *fixture) string{
		"L4f": func(f *fixture) string {
			f.write(f.main, ".git/packed-refs.lock", "")
			if _, err := f.run(f.main, nil, "pack-refs", "--all"); err == nil {
				f.t.Fatal("control: pack-refs succeeded while packed-refs.lock is held")
			}
			return filepath.Join(f.main, ".git", "packed-refs.lock")
		},
		"L4g": func(f *fixture) string { return f.lockRef("refs/heads/unit") },
	}
	for name, lock := range locks {
		t.Run(name+" check", func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			held := lock(f)
			before := f.project()
			f.assertCheck(t, runStep(t, f.env, basicCheckAction, f.checkRequest(m1, changes).Args()...), OutcomeOK, "", 0, false)
			assertProject(t, before, f.project())
			if !exists(held) {
				t.Error("the shared lock was removed")
			}
		})
		t.Run(name+" restore", func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			held := lock(f)
			before := f.project()
			f.interruptAt(t, "command", m1)
			assertRestored(t, runStep(t, f.env, restoreAction, f.restoreRequest().Args()...), true)
			assertProject(t, before, f.project())
			if !exists(held) {
				t.Error("the shared lock was removed")
			}
		})
	}

	t.Run("L5", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		before := f.project("refs/heads/other")
		command := "cd " + shellQuote(f.other) + " && echo c > c.txt && git add c.txt && " +
			"git -c user.name=Other -c user.email=other@example.invalid commit -q -m c && git gc -q --prune=now"
		f.assertCheck(t, runStep(t, f.env, basicCheckAction, f.checkRequest(m1, command).Args()...), OutcomeOK, "", 0, false)
		after := f.project("refs/heads/other")
		assertUnchanged(t, "build location", before.loc, after.loc)
		if parts := before.main.differs(after.main); slices.ContainsFunc(parts, func(p string) bool { return p != "private" }) {
			t.Errorf("main clone changed in %v", parts)
		}
		if got := f.git(f.other, "log", "-1", "--format=%s"); got != "c" {
			t.Errorf("the second worktree's commit is %q, want c", got)
		}
	})

	t.Run("process group", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		stat := filepath.Join(f.root, "stat")
		run := runStep(t, f.env, basicCheckAction, f.checkRequest(m1, "echo $$ > "+shellQuote(stat)+"; cat /proc/$$/stat >> "+shellQuote(stat)).Args()...)
		f.assertCheck(t, run, OutcomeOK, "", 0, false)
		data, err := os.ReadFile(stat)
		if err != nil {
			t.Fatal(err)
		}
		pid, line, _ := strings.Cut(string(data), "\n")
		pgrp, session := procStatFields(t, line)
		_, ownSession := procStat(t, "self")
		if pgrp != pid || pgrp == strconv.Itoa(syscall.Getpgrp()) || session != ownSession {
			t.Errorf("command %s in group %s and session %s, want its own group in session %s", pid, pgrp, session, ownSession)
		}
	})

	t.Run("left-over process", func(t *testing.T) {
		t.Parallel()
		f, m1 := checkFixture(t)
		before := f.project()
		member := filepath.Join(f.root, "member.pid")
		command := groupMember(member) + " :"
		f.assertCheck(t, runStep(t, f.env, basicCheckAction, f.checkRequest(m1, command).Args()...), OutcomeOK, "", 0, false)
		waitGone(t, member)
		assertProject(t, before, f.project())
	})
}
