package sandboxfake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
)

func decl(key string) sandbox.Declaration {
	return sandbox.Declaration{
		IdempotencyKey: key,
		Image:          "img",
		Mounts:         []sandbox.Mount{{Source: "s", Target: "/w"}},
		Labels:         map[string]string{"k": "v"},
		Env:            map[string]string{"A": "1"},
	}
}

func mustCreate(t *testing.T, f *Fake, d sandbox.Declaration) sandbox.Sandbox {
	t.Helper()
	sb, err := f.Create(context.Background(), d)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return sb
}

func mustRun(t *testing.T, f *Fake, id string, spec sandbox.CommandSpec) sandbox.Command {
	t.Helper()
	c, err := f.Run(context.Background(), id, spec)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return c
}

func readAll(t *testing.T, r io.Reader) string {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(b)
}

func TestFakeCreateIdempotency(t *testing.T) {
	ctx := context.Background()
	f := New()
	a := mustCreate(t, f, decl("k1"))
	d := decl("k1")
	d.Env = map[string]string{"A": "other"}
	b := mustCreate(t, f, d)
	if a.ID != b.ID {
		t.Fatalf("same key and declaration gave %s and %s", a.ID, b.ID)
	}
	d = decl("k1")
	d.Image = "img2"
	if _, err := f.Create(ctx, d); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
		t.Fatalf("different declaration: %v", err)
	}
	if err := f.Suspend(ctx, a.ID, sandbox.SuspendOptions{}); err != nil {
		t.Fatal(err)
	}
	c := mustCreate(t, f, decl("k1"))
	if c.ID != a.ID || c.State != sandbox.StateRunning || c.SuspendedAt != nil {
		t.Fatalf("suspended sandbox was not resumed: %+v", c)
	}
	f.FailNext(MethodCreate, sandbox.ErrQuotaExceeded)
	if _, err := f.Create(ctx, decl("k2")); !errors.Is(err, sandbox.ErrQuotaExceeded) {
		t.Fatalf("injected: %v", err)
	}
	if got, err := f.List(ctx, sandbox.ListQuery{Labels: map[string]string{"k": "v"}}); err != nil || len(got) != 1 {
		t.Fatalf("failed create kept a sandbox: %v %v", got, err)
	}
	if n := mustCreate(t, f, decl("k2")); n.ID == a.ID {
		t.Fatal("failed create kept its key")
	}
}

func TestFakeSuspendResumeDestroy(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	f := New(WithClock(func() time.Time { return now }))
	sb := mustCreate(t, f, decl(""))
	if !sb.CreatedAt.Equal(now) {
		t.Fatalf("clock not used: %v", sb.CreatedAt)
	}
	cmd := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"sleep"}})
	if err := f.Suspend(ctx, sb.ID, sandbox.SuspendOptions{}); !errors.Is(err, sandbox.ErrCommandsRunning) {
		t.Fatalf("suspend with running command: %v", err)
	}
	if err := f.Suspend(ctx, sb.ID, sandbox.SuspendOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	got, _ := f.Get(ctx, sb.ID)
	if got.State != sandbox.StateSuspended || got.SuspendReason != sandbox.SuspendForced || got.SuspendedAt == nil {
		t.Fatalf("after forced suspend: %+v", got)
	}
	if c, _ := f.Command(ctx, cmd.ID); c.Reason != sandbox.ReasonLost || c.State != sandbox.CommandFinished {
		t.Fatalf("running command after force: %+v", c)
	}
	if _, err := f.Run(ctx, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}}); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("run in suspended: %v", err)
	}
	if err := f.Resume(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ = f.Get(ctx, sb.ID); got.State != sandbox.StateRunning {
		t.Fatalf("after resume: %+v", got)
	}
	cmd2 := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"sleep"}})
	if err := f.Destroy(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Get(ctx, sb.ID); !errors.Is(err, sandbox.ErrSandboxNotFound) {
		t.Fatalf("get destroyed: %v", err)
	}
	if _, err := f.Command(ctx, cmd2.ID); !errors.Is(err, sandbox.ErrCommandNotFound) {
		t.Fatalf("command of destroyed sandbox: %v", err)
	}
	if err := f.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("destroy twice: %v", err)
	}
	if err := f.Destroy(ctx, "nope"); err != nil {
		t.Fatalf("destroy unknown: %v", err)
	}
	if err := f.Resume(ctx, sb.ID); !errors.Is(err, sandbox.ErrSandboxNotFound) {
		t.Fatalf("resume destroyed: %v", err)
	}
	if got, _ := f.List(ctx, sandbox.ListQuery{}); len(got) != 0 {
		t.Fatalf("list shows destroyed: %v", got)
	}
}

func TestFakeRunIdempotency(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	spec := sandbox.CommandSpec{IdempotencyKey: "r", Argv: []string{"a", "b"}, Dir: "/w", Timeout: time.Minute, Stdin: true, Env: map[string]string{"X": "1"}}
	a := mustRun(t, f, sb.ID, spec)
	spec.Env = map[string]string{"X": "2"}
	b := mustRun(t, f, sb.ID, spec)
	if a.ID != b.ID {
		t.Fatalf("same key gave %s and %s", a.ID, b.ID)
	}
	for _, mod := range []func(*sandbox.CommandSpec){
		func(s *sandbox.CommandSpec) { s.Argv = []string{"a"} },
		func(s *sandbox.CommandSpec) { s.Dir = "/x" },
		func(s *sandbox.CommandSpec) { s.Timeout = 0 },
		func(s *sandbox.CommandSpec) { s.Stdin = false },
		func(s *sandbox.CommandSpec) { s.TTY = &sandbox.TerminalSize{Rows: 1, Cols: 1} },
		func(s *sandbox.CommandSpec) { s.NoOutput = true },
	} {
		s := spec
		mod(&s)
		if _, err := f.Run(ctx, sb.ID, s); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
			t.Fatalf("changed spec %+v: %v", s, err)
		}
	}
	if _, err := f.Run(ctx, "nope", spec); !errors.Is(err, sandbox.ErrSandboxNotFound) {
		t.Fatalf("unknown sandbox: %v", err)
	}
	if got, err := f.Commands(ctx, sb.ID, sandbox.CommandQuery{State: sandbox.CommandRunning}); err != nil || len(got) != 1 {
		t.Fatalf("Commands: %v %v", got, err)
	}
	if err := f.Exit(a.ID, 3); err != nil {
		t.Fatal(err)
	}
	if c, _ := f.Command(ctx, a.ID); c.Reason != sandbox.ReasonExited || c.ExitCode != 3 || c.FinishedAt == nil {
		t.Fatalf("after exit: %+v", c)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{State: sandbox.CommandRunning}); len(got) != 0 {
		t.Fatalf("finished listed as running: %v", got)
	}
	c2 := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"t"}})
	if err := f.Timeout(c2.ID); err != nil {
		t.Fatal(err)
	}
	if c, _ := f.Command(ctx, c2.ID); c.Reason != sandbox.ReasonTimeout {
		t.Fatalf("after timeout: %+v", c)
	}
}

func TestFakeOutputDeliveredOnce(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("hello world"))
	_ = f.AppendOutput(c.ID, sandbox.Stderr, []byte("err"))

	r, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout, Offset: 2})
	if err != nil {
		t.Fatal(err)
	}
	if r.Offset() != 2 {
		t.Fatalf("offset %d", r.Offset())
	}
	if got := readAll(t, r); got != "llo world" {
		t.Fatalf("got %q", got)
	}
	_ = r.Close()

	r, _ = f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout})
	if got := readAll(t, r); got != "" {
		t.Fatalf("second read got %q", got)
	}
	_ = r.Close()

	_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("more"))
	r, _ = f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout, Offset: 0})
	buf := make([]byte, 10)
	n, _ := r.Read(buf)
	if string(buf[:n]) != "more" || r.Offset() != 15 {
		t.Fatalf("jump: %q offset %d", buf[:n], r.Offset())
	}
	_ = r.Close()

	r, _ = f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stderr})
	if got := readAll(t, r); got != "err" {
		t.Fatalf("stderr %q", got)
	}
	_ = r.Close()

	// Follow wakes on new output and ends with the command.
	r, _ = f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout, Offset: 15, Follow: true})
	done := make(chan string)
	go func() { done <- readAll(t, r) }()
	time.Sleep(20 * time.Millisecond)
	_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("tail"))
	_ = f.Exit(c.ID, 0)
	if got := <-done; got != "tail" {
		t.Fatalf("follow got %q", got)
	}
	_ = r.Close()

	// One reader per stream; a second Output waits for the first.
	r1, _ := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout})
	cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := f.Output(cctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second reader: %v", err)
	}

	// A call that waits for the open reader is one call: a failure queued
	// while it waits is not spent by its retries, and reaches the next call
	// exactly once.
	calls := f.Calls(MethodOutput)
	type result struct {
		r   sandbox.OutputReader
		err error
	}
	waiter := make(chan result)
	go func() {
		r, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout})
		waiter <- result{r, err}
	}()
	for f.Calls(MethodOutput) == calls {
		time.Sleep(time.Millisecond)
	}
	boom := errors.New("boom")
	f.FailNext(MethodOutput, boom)
	_ = r1.Close()
	w := <-waiter
	if w.err != nil {
		t.Fatalf("waiting Output spent the queued failure: %v", w.err)
	}
	_ = w.r.Close()
	if got := f.Calls(MethodOutput); got != calls+1 {
		t.Fatalf("waiting Output counted %d calls, want 1", got-calls)
	}
	if _, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout}); !errors.Is(err, boom) {
		t.Fatalf("next Output: %v, want the queued failure", err)
	}
	r3, err3 := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout})
	if err3 != nil {
		t.Fatalf("failure delivered twice: %v", err3)
	}
	_ = r3.Close()

	// A command with a terminal has one stream, and discard keeps nothing.
	c2 := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}, TTY: &sandbox.TerminalSize{Rows: 1, Cols: 1}})
	_ = f.AppendOutput(c2.ID, sandbox.Stderr, []byte("tty"))
	if b, _, _ := f.Retained(c2.ID, sandbox.Stdout); string(b) != "tty" {
		t.Fatalf("tty output %q", b)
	}
	if err := f.DiscardOutput(ctx, c2.ID); err != nil {
		t.Fatal(err)
	}
	_ = f.AppendOutput(c2.ID, sandbox.Stdout, []byte("later"))
	if b, _, _ := f.Retained(c2.ID, sandbox.Stdout); len(b) != 0 {
		t.Fatalf("kept %q after discard", b)
	}

	// Output needs a running sandbox.
	_ = f.Suspend(ctx, sb.ID, sandbox.SuspendOptions{Force: true})
	if _, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Stream: sandbox.Stdout}); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("output in suspended: %v", err)
	}
}

func TestFakeWriteInputAndCancel(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	noIn := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	if _, err := f.WriteInput(ctx, noIn.ID, strings.NewReader("a"), false); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("no stdin: %v", err)
	}
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"cat"}, Stdin: true})
	n, err := f.WriteInput(ctx, c.ID, strings.NewReader("abc"), false)
	if err != nil || n != 3 {
		t.Fatalf("write: %d %v", n, err)
	}
	if n, err = f.WriteInput(ctx, c.ID, nil, true); err != nil || n != 0 {
		t.Fatalf("close: %d %v", n, err)
	}
	if data, closed, _ := f.Input(c.ID); string(data) != "abc" || !closed {
		t.Fatalf("input %q closed=%v", data, closed)
	}
	if _, err := f.WriteInput(ctx, c.ID, strings.NewReader("d"), false); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("closed: %v", err)
	}

	// A blocked reader returns on ctx.
	c3 := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"cat"}, Stdin: true})
	pr, pw := io.Pipe()
	defer pw.Close()
	cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := f.WriteInput(cctx, c3.ID, pr, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked write: %v", err)
	}

	if err := f.Cancel(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.Command(ctx, c.ID); got.Reason != sandbox.ReasonCancelled {
		t.Fatalf("cancel: %+v", got)
	}
	if err := f.Cancel(ctx, c.ID); err != nil {
		t.Fatalf("cancel finished: %v", err)
	}
	if got, _ := f.Command(ctx, c.ID); got.Reason != sandbox.ReasonCancelled {
		t.Fatal("cancel of finished changed it")
	}
	if _, err := f.WriteInput(ctx, c.ID, nil, false); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("finished: %v", err)
	}
	if err := f.Cancel(ctx, "nope"); !errors.Is(err, sandbox.ErrCommandNotFound) {
		t.Fatalf("unknown: %v", err)
	}
}

func TestFakeUnreachableBackend(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	f.SetUnreachable(true)

	if got, err := f.Command(ctx, c.ID); err != nil || got.ID != c.ID {
		t.Fatalf("Command: %v %v", got, err)
	}
	if got, err := f.Commands(ctx, sb.ID, sandbox.CommandQuery{}); err != nil || len(got) != 1 {
		t.Fatalf("Commands: %v %v", got, err)
	}
	rec, err := f.Run(ctx, sb.ID, sandbox.CommandSpec{IdempotencyKey: "u", Argv: []string{"y"}})
	if !errors.Is(err, sandbox.ErrRuntimeUnavailable) || rec.ID == "" {
		t.Fatalf("Run: %+v %v", rec, err)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{}); len(got) != 2 {
		t.Fatalf("run did not record the command: %v", got)
	}
	if _, err := f.Output(ctx, c.ID, sandbox.OutputQuery{}); !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("Output: %v", err)
	}
	for name, err := range map[string]error{
		"Suspend": f.Suspend(ctx, sb.ID, sandbox.SuspendOptions{}),
		"Resume":  f.Resume(ctx, sb.ID),
		"Destroy": f.Destroy(ctx, sb.ID),
		"Cancel":  f.Cancel(ctx, c.ID),
	} {
		if !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := f.Create(ctx, decl("z")); !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("Create: %v", err)
	}
	// A never-started command can still be cancelled.
	if err := f.Cancel(ctx, rec.ID); err != nil {
		t.Fatalf("cancel not started: %v", err)
	}
	if got, _ := f.Command(ctx, rec.ID); got.Reason != sandbox.ReasonCancelled {
		t.Fatalf("not started cancel: %+v", got)
	}

	f.SetUnreachable(false)
	if _, err := f.Output(ctx, c.ID, sandbox.OutputQuery{}); err != nil {
		t.Fatalf("after recovery: %v", err)
	}
}

func TestFakeInstanceLostAndStartGrace(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	other := mustCreate(t, f, decl(""))
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	oc := mustRun(t, f, other.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	if err := f.LoseInstance(sb.ID); err != nil {
		t.Fatal(err)
	}
	got, _ := f.Get(ctx, sb.ID)
	if got.State != sandbox.StateSuspended || got.SuspendReason != sandbox.SuspendInstanceLost || got.SuspendedAt == nil {
		t.Fatalf("after loss: %+v", got)
	}
	if cmd, _ := f.Command(ctx, c.ID); cmd.Reason != sandbox.ReasonLost {
		t.Fatalf("command after loss: %+v", cmd)
	}
	if cmd, _ := f.Command(ctx, oc.ID); cmd.State != sandbox.CommandRunning {
		t.Fatalf("other sandbox touched: %+v", cmd)
	}
	if err := f.LoseInstance("nope"); !errors.Is(err, sandbox.ErrSandboxNotFound) {
		t.Fatalf("unknown: %v", err)
	}

	f.SetUnreachable(true)
	nc, err := f.Run(ctx, other.ID, sandbox.CommandSpec{Argv: []string{"n"}})
	if !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatal(err)
	}
	f.SetUnreachable(false)
	if n := f.ExpireStartGrace(); n != 1 {
		t.Fatalf("expired %d", n)
	}
	if cmd, _ := f.Command(ctx, nc.ID); cmd.Reason != sandbox.ReasonLost {
		t.Fatalf("never started: %+v", cmd)
	}
	if cmd, _ := f.Command(ctx, oc.ID); cmd.State != sandbox.CommandRunning {
		t.Fatalf("started command lost by grace: %+v", cmd)
	}
}

func TestFakeInjectedErrors(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	_ = f.Suspend(ctx, sb.ID, sandbox.SuspendOptions{})
	for _, e := range []error{
		sandbox.ErrMountNotAllowed, sandbox.ErrQuotaExceeded, sandbox.ErrCapacityExceeded,
		sandbox.ErrImageNotAllowed, sandbox.ErrImageUnusable, sandbox.ErrRuntimeUnavailable,
	} {
		f.FailNext(MethodResume, e)
		if err := f.Resume(ctx, sb.ID); !errors.Is(err, e) {
			t.Fatalf("resume want %v got %v", e, err)
		}
		f.FailNext(MethodCreate, e)
		if _, err := f.Create(ctx, decl("")); !errors.Is(err, e) {
			t.Fatalf("create want %v got %v", e, err)
		}
	}
	if err := f.Resume(ctx, sb.ID); err != nil {
		t.Fatalf("injection is one shot: %v", err)
	}
	// Any method, queued in order, one call each.
	boom := errors.New("boom")
	f.FailNext(MethodCommand, boom)
	f.FailNext(MethodCommand, sandbox.ErrSandboxBusy)
	if _, err := f.Command(ctx, "x"); !errors.Is(err, boom) {
		t.Fatalf("first: %v", err)
	}
	if _, err := f.Command(ctx, "x"); !errors.Is(err, sandbox.ErrSandboxBusy) {
		t.Fatalf("second: %v", err)
	}
	if _, err := f.Command(ctx, "x"); !errors.Is(err, sandbox.ErrCommandNotFound) {
		t.Fatalf("third: %v", err)
	}
	if f.Calls(MethodCommand) != 3 {
		t.Fatalf("calls %d", f.Calls(MethodCommand))
	}
	// Methods the fake does not model.
	if err := f.Resize(ctx, "x", sandbox.TerminalSize{}); !errors.Is(err, sandbox.ErrInvalidRequest) || !strings.Contains(err.Error(), "sandboxfake") {
		t.Fatalf("Resize: %v", err)
	}
	if err := f.WriteFile(ctx, sb.ID, "/a", nil, 0, sandbox.WriteOptions{}); !errors.Is(err, sandbox.ErrInvalidRequest) {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := f.ReadFile(ctx, sb.ID, "/a"); !errors.Is(err, sandbox.ErrInvalidRequest) {
		t.Fatalf("ReadFile: %v", err)
	}
	if err := f.RemoveFile(ctx, sb.ID, "/a"); !errors.Is(err, sandbox.ErrInvalidRequest) {
		t.Fatalf("RemoveFile: %v", err)
	}
}

func TestFakeNoTimeout(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	spec := sandbox.CommandSpec{IdempotencyKey: "n", Argv: []string{"a"}, NoTimeout: true}
	a := mustRun(t, f, sb.ID, spec)
	if b := mustRun(t, f, sb.ID, spec); a.ID != b.ID {
		t.Fatalf("same no-timeout spec gave %s and %s", a.ID, b.ID)
	}
	withdrawn := spec
	withdrawn.NoTimeout = false
	if _, err := f.Run(ctx, sb.ID, withdrawn); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
		t.Fatalf("NoTimeout dropped under the same key: %v", err)
	}
	both := sandbox.CommandSpec{IdempotencyKey: "m", Argv: []string{"a"}, NoTimeout: true, Timeout: time.Minute}
	if _, err := f.Run(ctx, sb.ID, both); !errors.Is(err, sandbox.ErrInvalidRequest) {
		t.Fatalf("NoTimeout with Timeout: %v", err)
	}
	if got, err := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "m"}); err != nil || len(got) != 0 {
		t.Fatalf("refused command was recorded: %v %v", got, err)
	}
}

func TestFakeCommandsByKey(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	other := mustCreate(t, f, decl("other"))
	a := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "k1", Argv: []string{"a"}})
	mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "k2", Argv: []string{"b"}})
	mustRun(t, f, other.ID, sandbox.CommandSpec{IdempotencyKey: "k1", Argv: []string{"c"}})
	got, err := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "k1"})
	if err != nil || len(got) != 1 || got[0].ID != a.ID {
		t.Fatalf("by key: %+v %v", got, err)
	}
	got, err = f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "absent"})
	if err != nil || len(got) != 0 {
		t.Fatalf("absent key: %+v %v", got, err)
	}
	if n := len(f.commands); n != 3 {
		t.Fatalf("the query started a command: %d commands", n)
	}
}

func TestFakePing(t *testing.T) {
	ctx := context.Background()
	f := New()
	if err := f.Ping(ctx); err != nil {
		t.Fatalf("reachable: %v", err)
	}
	f.SetUnreachable(true)
	if err := f.Ping(ctx); !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("unreachable: %v", err)
	}
	if f.Calls(MethodPing) != 2 {
		t.Fatalf("Ping calls: %d", f.Calls(MethodPing))
	}
}

func TestFakeKeepsPreparation(t *testing.T) {
	ctx := context.Background()
	f := New()
	d := decl("prep")
	d.Preparation = sandbox.Preparation{
		Passwd: &sandbox.PasswdEntry{Name: "deepflow", Home: sandbox.ScratchDir, Shell: "/bin/sh"},
		Links:  []sandbox.Link{{Name: "git", Target: "/opt/deepflow/bin/git"}},
	}
	created := mustCreate(t, f, d)
	d.Preparation.Passwd.Name = "changed"
	d.Preparation.Links[0].Name = "changed"
	want := sandbox.Preparation{
		Passwd: &sandbox.PasswdEntry{Name: "deepflow", Home: sandbox.ScratchDir, Shell: "/bin/sh"},
		Links:  []sandbox.Link{{Name: "git", Target: "/opt/deepflow/bin/git"}},
	}
	same := func(got sandbox.Preparation) bool {
		return got.Passwd != nil && *got.Passwd == *want.Passwd && slices.Equal(got.Links, want.Links)
	}
	if !same(created.Preparation) {
		t.Fatalf("Create returned %+v", created.Preparation)
	}
	got, err := f.Get(ctx, created.ID)
	if err != nil || !same(got.Preparation) {
		t.Fatalf("Get returned %+v, %v", got.Preparation, err)
	}
	got.Preparation.Passwd.Name = "mutated"
	got.Preparation.Links[0].Name = "mutated"
	listed, err := f.List(ctx, sandbox.ListQuery{})
	if err != nil || len(listed) != 1 || !same(listed[0].Preparation) {
		t.Fatalf("List returned %+v, %v", listed, err)
	}
	again := decl("prep")
	again.Preparation = want
	if b := mustCreate(t, f, again); b.ID != created.ID {
		t.Fatalf("same declaration gave %s and %s", created.ID, b.ID)
	}
	if _, err := f.Create(ctx, decl("prep")); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
		t.Fatalf("declaration without the preparation: %v", err)
	}
}

func TestFakeNoTimeoutRefused(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	if _, err := f.Run(ctx, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}, NoTimeout: true, Timeout: time.Second}); !errors.Is(err, sandbox.ErrInvalidRequest) {
		t.Fatalf("NoTimeout with Timeout: %v", err)
	}
	if n, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{}); len(n) != 0 {
		t.Fatalf("a refused request recorded a command: %v", n)
	}
	a := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "k", Argv: []string{"x"}, NoTimeout: true})
	if a.Timeout != 0 {
		t.Fatalf("Timeout under NoTimeout: %v", a.Timeout)
	}
	b := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "k", Argv: []string{"x"}, NoTimeout: true})
	if a.ID != b.ID {
		t.Fatalf("same NoTimeout request gave %s and %s", a.ID, b.ID)
	}
	if _, err := f.Run(ctx, sb.ID, sandbox.CommandSpec{IdempotencyKey: "k", Argv: []string{"x"}}); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
		t.Fatalf("no timeout against NoTimeout: %v", err)
	}
	mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "p", Argv: []string{"x"}})
	if _, err := f.Run(ctx, sb.ID, sandbox.CommandSpec{IdempotencyKey: "p", Argv: []string{"x"}, NoTimeout: true}); !errors.Is(err, sandbox.ErrIdempotencyConflict) {
		t.Fatalf("NoTimeout against no timeout: %v", err)
	}
}

func TestFakeCommandsByKeyQuery(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	a := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "a", Argv: []string{"x"}})
	b := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "b", Argv: []string{"x"}})
	mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})

	got, err := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "b"})
	if err != nil || len(got) != 1 || got[0].ID != b.ID {
		t.Fatalf("by key: %+v %v", got, err)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "none"}); len(got) != 0 {
		t.Fatalf("unknown key: %+v", got)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "b", State: sandbox.CommandFinished}); len(got) != 0 {
		t.Fatalf("key with another state: %+v", got)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "b", After: a.ID}); len(got) != 1 {
		t.Fatalf("key after the previous command: %+v", got)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "a", After: b.ID}); len(got) != 0 {
		t.Fatalf("key before the page: %+v", got)
	}
	if got, _ := f.Commands(ctx, sb.ID, sandbox.CommandQuery{IdempotencyKey: "b", Limit: 1}); len(got) != 1 {
		t.Fatalf("key with limit: %+v", got)
	}
	if n := len(f.commands); n != 3 {
		t.Fatalf("the query started or recorded a command: %d", n)
	}
}

func TestFakeReadBreaksWhileUnreachable(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	if err := f.AppendOutput(c.ID, sandbox.Stdout, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	r, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	buf := make([]byte, 16)
	if n, err := r.Read(buf); err != nil || n != 3 {
		t.Fatalf("first read: %d %v", n, err)
	}

	blocked := make(chan error, 1)
	go func() {
		_, err := r.Read(buf)
		blocked <- err
	}()
	select {
	case err := <-blocked:
		t.Fatalf("read returned before the outage: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	f.SetUnreachable(true)
	select {
	case err := <-blocked:
		if !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
			t.Fatalf("blocked read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked read did not return when the backend became unreachable")
	}
	if err := f.AppendOutput(c.ID, sandbox.Stdout, []byte("def")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Read(buf); !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("read with bytes held: %v", err)
	}
	if err := f.Ping(ctx); !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("Ping while unreachable: %v", err)
	}

	f.SetUnreachable(false)
	if err := f.Ping(ctx); err != nil {
		t.Fatalf("Ping after recovery: %v", err)
	}
	if n, err := r.Read(buf); err != nil || string(buf[:n]) != "def" {
		t.Fatalf("read after recovery: %q %v", buf[:n], err)
	}
}

// TestFakeReadStartsAtOffsetMinusN checks speed's contract for an output
// reader: Offset changes only in Read, the n bytes a Read returns start at
// Offset() - n and never span a gap, and after io.EOF an Offset past the last
// byte returned shows that the end of the stream was deleted.
func TestFakeReadStartsAtOffsetMinusN(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	buf := make([]byte, 64)
	open := func(t *testing.T, c sandbox.Command) sandbox.OutputReader {
		t.Helper()
		r, err := f.Output(ctx, c.ID, sandbox.OutputQuery{Follow: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	// read returns the bytes of one Read, where they start by Offset() - n,
	// and the Offset taken before the Read.
	read := func(r sandbox.OutputReader) (data string, start, before int64, err error) {
		before = r.Offset()
		n, err := r.Read(buf)
		return string(buf[:n]), r.Offset() - int64(n), before, err
	}

	t.Run("deleted output after a read, the next bytes already held", func(t *testing.T) {
		c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
		if err := f.AppendOutput(c.ID, sandbox.Stdout, []byte("AAAA")); err != nil {
			t.Fatal(err)
		}
		r := open(t, c)
		n, err := r.Read(buf)
		if err != nil || string(buf[:n]) != "AAAA" {
			t.Fatalf("first read: %q %v", buf[:n], err)
		}
		// Before Offset is taken, the next output is written and deleted, and
		// the output after it is held.
		_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("BBBB"))
		if err = f.DeleteOutput(c.ID, sandbox.Stdout, 8); err != nil {
			t.Fatal(err)
		}
		_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("CCCC"))
		if start := r.Offset() - int64(n); start != 0 {
			t.Fatalf("the first read's bytes start at %d by Offset() - n, want 0", start)
		}
		data, start, before, err := read(r)
		if err != nil || data != "CCCC" || start != 8 || before != 4 {
			t.Fatalf("read after the gap: %q at %d after Offset %d, %v; want \"CCCC\" at 8 after 4", data, start, before, err)
		}
		_ = f.Exit(c.ID, 0)
		if data, _, _, err := read(r); data != "" || !errors.Is(err, io.EOF) || r.Offset() != 12 {
			t.Fatalf("end: %q %v, Offset %d; want io.EOF at 12", data, err, r.Offset())
		}
	})

	t.Run("new output dropped between held bytes", func(t *testing.T) {
		c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
		_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("AAAA"))
		if err := f.DropOutput(c.ID, sandbox.Stdout, 4); err != nil {
			t.Fatal(err)
		}
		_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("CCCC"))
		if held, first, _ := f.Retained(c.ID, sandbox.Stdout); string(held) != "AAAACCCC" || first != 0 {
			t.Fatalf("held %q from %d", held, first)
		}
		r := open(t, c)
		for _, want := range []struct {
			data          string
			start, before int64
		}{{"AAAA", 0, 0}, {"CCCC", 8, 4}} {
			data, start, before, err := read(r)
			if err != nil || data != want.data || start != want.start || before != want.before {
				t.Fatalf("read: %q at %d after Offset %d, %v; want %q at %d after %d",
					data, start, before, err, want.data, want.start, want.before)
			}
		}
	})

	t.Run("the end of the stream dropped", func(t *testing.T) {
		c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
		_ = f.AppendOutput(c.ID, sandbox.Stdout, []byte("AAAA"))
		_ = f.DropOutput(c.ID, sandbox.Stdout, 6)
		_ = f.Exit(c.ID, 0)
		_ = f.DropOutput(c.ID, sandbox.Stdout, 100)
		r := open(t, c)
		if data, start, _, err := read(r); err != nil || data != "AAAA" || start != 0 {
			t.Fatalf("read: %q at %d, %v", data, start, err)
		}
		if r.Offset() != 4 {
			t.Fatalf("Offset after the last bytes %d, want 4", r.Offset())
		}
		if data, _, _, err := read(r); data != "" || !errors.Is(err, io.EOF) || r.Offset() != 10 {
			t.Fatalf("end: %q %v, Offset %d; want io.EOF at 10", data, err, r.Offset())
		}
	})
}

func TestFakeWriteInputPartial(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	c := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"cat"}, Stdin: true})
	broken := fmt.Errorf("sandboxfake test: connection broken: %w", sandbox.ErrRuntimeUnavailable)
	f.BreakNextWrite(2, broken)
	f.BreakNextWrite(10, sandbox.ErrSupervisorUnavailable)
	n, err := f.WriteInput(ctx, c.ID, strings.NewReader("abcd"), true)
	if n != 2 || !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("first broken write: %d %v; want 2 bytes and ErrRuntimeUnavailable", n, err)
	}
	if data, closed, _ := f.Input(c.ID); string(data) != "ab" || closed {
		t.Fatalf("input %q closed=%v after the first broken write; want \"ab\", open", data, closed)
	}
	if n, err = f.WriteInput(ctx, c.ID, strings.NewReader("ef"), false); n != 2 || !errors.Is(err, sandbox.ErrSupervisorUnavailable) {
		t.Fatalf("second broken write: %d %v; want all 2 bytes and ErrSupervisorUnavailable", n, err)
	}
	if n, err = f.WriteInput(ctx, c.ID, strings.NewReader("g"), false); n != 1 || err != nil {
		t.Fatalf("write after the breaks: %d %v", n, err)
	}

	// A write its checks refuse leaves the break queued for the next one.
	f.BreakNextWrite(0, broken)
	noIn := mustRun(t, f, sb.ID, sandbox.CommandSpec{Argv: []string{"x"}})
	if _, err = f.WriteInput(ctx, noIn.ID, strings.NewReader("x"), false); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("no stdin: %v", err)
	}
	if n, err = f.WriteInput(ctx, c.ID, strings.NewReader("h"), false); n != 0 || !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		t.Fatalf("write broken before any byte: %d %v", n, err)
	}
	if data, closed, _ := f.Input(c.ID); string(data) != "abefg" || closed {
		t.Fatalf("input %q closed=%v; want \"abefg\", open", data, closed)
	}
}

func TestFakeCancelNeedsRunningSandbox(t *testing.T) {
	ctx := context.Background()
	f := New()
	sb := mustCreate(t, f, decl(""))
	running := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "r", Argv: []string{"x"}})
	done := mustRun(t, f, sb.ID, sandbox.CommandSpec{IdempotencyKey: "d", Argv: []string{"x"}})
	if err := f.Exit(done.ID, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.SuspendLeavingCommands(sb.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := f.Get(ctx, sb.ID); err != nil || got.State != sandbox.StateSuspended {
		t.Fatalf("sandbox %+v, %v; want suspended", got, err)
	}
	if got, _ := f.Command(ctx, running.ID); got.State != sandbox.CommandRunning {
		t.Fatalf("command %+v; want running in the suspended sandbox", got)
	}
	if err := f.Cancel(ctx, running.ID); !errors.Is(err, sandbox.ErrStateConflict) {
		t.Fatalf("Cancel in a suspended sandbox: %v; want ErrStateConflict", err)
	}
	if got, _ := f.Command(ctx, running.ID); got.State != sandbox.CommandRunning {
		t.Fatalf("a refused Cancel ended the command: %+v", got)
	}
	if err := f.Cancel(ctx, done.ID); err != nil {
		t.Fatalf("Cancel of a finished command in a suspended sandbox: %v", err)
	}
	if err := f.Resume(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.Cancel(ctx, running.ID); err != nil {
		t.Fatalf("Cancel after Resume: %v", err)
	}
	if got, _ := f.Command(ctx, running.ID); got.Reason != sandbox.ReasonCancelled {
		t.Fatalf("command %+v; want cancelled", got)
	}
	if err := f.SuspendLeavingCommands("nope"); !errors.Is(err, sandbox.ErrSandboxNotFound) {
		t.Fatalf("unknown sandbox: %v", err)
	}
}
