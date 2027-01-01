package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// inputGate passes every call to the rig's sandbox double; each WriteInput is counted and, while a
// gate is set, held at its start after signalling entered. most is the most WriteInput calls that
// were inside at once.
type inputGate struct {
	sandbox.Sandboxes

	mu      sync.Mutex
	gate    chan struct{}
	entered chan struct{}
	calls   int
	inside  int
	most    int
}

// install puts the gate in front of the rig's sandbox double.
func (g *inputGate) install(o *Options) {
	g.Sandboxes = o.Sandboxes
	o.Sandboxes = g
}

func (g *inputGate) WriteInput(ctx context.Context, id string, r io.Reader, closeAfter bool) (int64, error) {
	g.mu.Lock()
	g.calls++
	g.inside++
	g.most = max(g.most, g.inside)
	gate, entered := g.gate, g.entered
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.inside--
		g.mu.Unlock()
	}()
	if gate != nil {
		entered <- struct{}{}
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return g.Sandboxes.WriteInput(ctx, id, r, closeAfter)
}

// hold makes every later WriteInput signal entered and wait at its start until release is called.
func (g *inputGate) hold() (release func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	gate := make(chan struct{})
	g.gate, g.entered = gate, make(chan struct{}, 8)
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.gate = nil
		close(gate)
	}
}

func (g *inputGate) counts() (calls, most int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls, g.most
}

// listening starts a command that keeps its standard input open and returns its id and backend id.
func (r *rig) listening(key string) (ids.CommandID, string) {
	r.t.Helper()
	req := r.req(key)
	req.KeepStdin = true
	res := r.start(req)
	if res.State != exec.CommandRunning {
		r.t.Fatalf("Start %s: %+v", key, res)
	}
	return res.ID, r.record(res.ID).BackendCommandID
}

// sentinels are exec's errors a caller branches on.
var sentinels = []error{
	exec.ErrInvalidRequest, exec.ErrNoSuchSandbox, exec.ErrSandboxDestroyed, exec.ErrNoSuchCommand,
	exec.ErrBackendUnavailable, exec.ErrNotRunning, exec.ErrStdinClosed, exec.ErrNotStarted,
}

// matchesNoSentinel fails unless err is an error that matches none of exec's sentinels.
func matchesNoSentinel(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: no error", what)
	}
	for _, s := range sentinels {
		if errors.Is(err, s) {
			t.Fatalf("%s: %v matches %v", what, err, s)
		}
	}
}

type writeResult struct {
	outcome exec.WriteOutcome
	err     error
}

// TestWriteStdinOutcomes checks that a write is written, not written with each reason, or of unknown
// outcome once it may have started.
func TestWriteStdinOutcomes(t *testing.T) {
	g := &inputGate{}
	r := newRig(t, g.install)
	id, bc := r.listening("session")
	if o, err := r.svc.WriteStdin(r.ctx, id, []byte("hello\n")); o != exec.Written || err != nil {
		t.Fatalf("write: %s, %v; want written", o, err)
	}
	if data, closed, _ := r.fake.Input(bc); string(data) != "hello\n" || closed {
		t.Fatalf("input %q closed=%v", data, closed)
	}

	notWritten := func(what string, id ids.CommandID, data []byte, reason error) {
		t.Helper()
		o, err := r.svc.WriteStdin(r.ctx, id, data)
		if o != exec.NotWritten || !errors.Is(err, reason) {
			t.Fatalf("%s: %s, %v; want not written with %v", what, o, err, reason)
		}
	}
	notWritten("empty data for an unknown command", ids.New[ids.CommandID](), nil, exec.ErrInvalidRequest)
	notWritten("an unknown command", ids.New[ids.CommandID](), []byte("x"), exec.ErrNoSuchCommand)
	const clone = "/repo/main"
	head := r.step("head", clone)
	head.KeepStdin = true
	if res := r.start(head); res.State != exec.CommandRunning {
		t.Fatalf("head: %+v", res)
	}
	queuedReq := r.step("queued", clone)
	queuedReq.KeepStdin = true
	queued := r.start(queuedReq)
	notWritten("a queued command", queued.ID, []byte("x"), exec.ErrNotRunning)
	startingReq := r.req("starting")
	startingReq.KeepStdin = true
	starting := r.interrupted(startingReq, time.Now())
	notWritten("a starting command", starting.ID, []byte("x"), exec.ErrNotRunning)
	exited, ebc := r.listening("exited")
	if err := r.fake.Exit(ebc, 0); err != nil {
		t.Fatal(err)
	}
	r.finished(exited)
	notWritten("a finished command", exited, []byte("x"), exec.ErrNotRunning)
	noStdin, _ := r.running("no-stdin")
	notWritten("a command that does not keep its input open", noStdin, []byte("x"), exec.ErrStdinClosed)
	if calls, _ := g.counts(); calls != 1 {
		t.Fatalf("WriteInput called %d times, want only for the first write", calls)
	}

	justExited, jbc := r.listening("just-exited")
	r.sb.answer(jbc, func(c *sandbox.Command) { c.State, c.Reason = sandbox.CommandFinished, sandbox.ReasonExited })
	r.fake.FailNext(sandboxfake.MethodWriteInput, fmt.Errorf("state conflict (finished): %w", sandbox.ErrStateConflict))
	notWritten("a command that has just exited", justExited, []byte("x"), exec.ErrNotRunning)
	if _, err := r.fake.WriteInput(r.ctx, bc, nil, true); err != nil {
		t.Fatal(err)
	}
	notWritten("a running command whose input is closed", id, []byte("x"), exec.ErrStdinClosed)
	other, obc := r.listening("other")
	r.fake.FailNext(sandboxfake.MethodWriteInput, sandbox.ErrCommandNotFound)
	notWritten("a command the sandbox module does not hold", other, []byte("x"), exec.ErrNotRunning)
	r.fake.FailNext(sandboxfake.MethodWriteInput, sandbox.ErrInvalidRequest)
	o, err := r.svc.WriteStdin(r.ctx, other, []byte("x"))
	if o != exec.NotWritten {
		t.Fatalf("a write the sandbox module refuses as invalid: %s, %v; want not written", o, err)
	}
	matchesNoSentinel(t, "a write the sandbox module refuses as invalid", err)

	r.fake.BreakNextWrite(3, fmt.Errorf("connection broken: %w", sandbox.ErrRuntimeUnavailable))
	if o, err = r.svc.WriteStdin(r.ctx, other, []byte("abcdef")); o != exec.WriteUnknown || !errors.Is(err, exec.ErrBackendUnavailable) {
		t.Fatalf("a write broken after 3 bytes: %s, %v; want unknown, backend unavailable", o, err)
	}
	if data, _, _ := r.fake.Input(obc); string(data) != "abc" {
		t.Fatalf("input %q, want the 3 bytes written", data)
	}
	r.fake.FailNext(sandboxfake.MethodWriteInput, sandbox.ErrSupervisorUnavailable)
	if o, err = r.svc.WriteStdin(r.ctx, other, []byte("g")); o != exec.WriteUnknown {
		t.Fatalf("a write failing without bytes written: %s, %v; want unknown", o, err)
	}
	matchesNoSentinel(t, "a write failing without bytes written", err)
	release := g.hold()
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan writeResult, 1)
	go func() {
		o, err := r.svc.WriteStdin(ctx, other, []byte("h"))
		done <- writeResult{o, err}
	}()
	await(t, "the write reaches the sandbox module", g.entered)
	cancel()
	if res := <-done; res.outcome != exec.WriteUnknown || !errors.Is(res.err, context.Canceled) {
		t.Fatalf("a write whose context ends: %s, %v; want unknown, cancelled", res.outcome, res.err)
	}
	release()

	r.fake.SetUnreachable(true)
	eventually(t, "the reading task finds the backend unreachable", func() bool { return !r.reachable(other) })
	before, _ := g.counts()
	notWritten("a backend known to be unreachable", other, []byte("x"), exec.ErrBackendUnavailable)
	if calls, _ := g.counts(); calls != before {
		t.Fatalf("WriteInput called %d times for a backend known to be unreachable", calls-before)
	}
}

// TestWriteStdinSerialised checks that a second write to a command starts only after the first has
// returned, and that the two writes reach the command whole and in order.
func TestWriteStdinSerialised(t *testing.T) {
	g := &inputGate{}
	r := newRig(t, g.install)
	id, bc := r.listening("session")
	waits := make(chan struct{}, 1)
	r.svc.stdin.waiting = func() { waits <- struct{}{} }
	release := g.hold()
	first := make(chan writeResult, 1)
	go func() {
		o, err := r.svc.WriteStdin(r.ctx, id, []byte("first message\n"))
		first <- writeResult{o, err}
	}()
	await(t, "the first write reaches the sandbox module", g.entered)
	second := make(chan writeResult, 1)
	go func() {
		o, err := r.svc.WriteStdin(r.ctx, id, []byte("second message\n"))
		second <- writeResult{o, err}
	}()
	await(t, "the second write waits for the first", waits)
	if calls, _ := g.counts(); calls != 1 {
		t.Fatalf("WriteInput called %d times while the first write is held, want 1", calls)
	}
	release()
	for _, ch := range []chan writeResult{first, second} {
		if res := <-ch; res.outcome != exec.Written || res.err != nil {
			t.Fatalf("write: %s, %v; want written", res.outcome, res.err)
		}
	}
	if calls, most := g.counts(); calls != 2 || most != 1 {
		t.Fatalf("WriteInput called %d times, at most %d at once; want 2, one at a time", calls, most)
	}
	if data, _, _ := r.fake.Input(bc); string(data) != "first message\nsecond message\n" {
		t.Fatalf("input %q, want both messages whole and in order", data)
	}
}

// TestWriteStdinNeedsTenant checks that a context without a tenant is refused by WriteStdin,
// CloseStdin and Cancel before anything else.
func TestWriteStdinNeedsTenant(t *testing.T) {
	r := newRig(t)
	id, _ := r.listening("session")
	bg := context.Background()
	for _, data := range [][]byte{nil, []byte("x")} {
		if o, err := r.svc.WriteStdin(bg, id, data); o != exec.NotWritten || !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Fatalf("WriteStdin %q: %s, %v; want not written, ErrNoTenantInContext", data, o, err)
		}
	}
	if err := r.svc.CloseStdin(bg, id); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("CloseStdin: want ErrNoTenantInContext, got %v", err)
	}
	if _, err := r.svc.Cancel(bg, id); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("Cancel: want ErrNoTenantInContext, got %v", err)
	}
	if n := r.fake.Calls(sandboxfake.MethodWriteInput) + r.fake.Calls(sandboxfake.MethodCancel); n != 0 {
		t.Fatalf("the sandbox module was called %d times", n)
	}
	if rec := r.record(id); rec.State != exec.CommandRunning {
		t.Fatalf("record %+v, want still running", rec)
	}
}

// TestCloseStdin checks CloseStdin in each state of a command and for each answer of the sandbox
// module, and that it waits for a write in progress.
func TestCloseStdin(t *testing.T) {
	g := &inputGate{}
	r := newRig(t, g.install)
	const clone = "/repo/main"
	if res := r.start(r.step("head", clone)); res.State != exec.CommandRunning {
		t.Fatalf("head: %+v", res)
	}
	queuedReq := r.step("queued", clone)
	queuedReq.KeepStdin = true
	queued := r.start(queuedReq)
	startingReq := r.req("starting")
	startingReq.KeepStdin = true
	starting := r.interrupted(startingReq, time.Now())
	for what, id := range map[string]ids.CommandID{"queued": queued.ID, "starting": starting.ID} {
		if err := r.svc.CloseStdin(r.ctx, id); !errors.Is(err, exec.ErrNotRunning) {
			t.Fatalf("%s: want ErrNotRunning, got %v", what, err)
		}
	}
	if err := r.svc.CloseStdin(r.ctx, ids.New[ids.CommandID]()); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("an unknown command: want ErrNoSuchCommand, got %v", err)
	}
	noStdin, _ := r.running("no-stdin")
	exited, ebc := r.listening("exited")
	if err := r.fake.Exit(ebc, 0); err != nil {
		t.Fatal(err)
	}
	r.finished(exited)
	for what, id := range map[string]ids.CommandID{"not kept open": noStdin, "finished": exited} {
		if err := r.svc.CloseStdin(r.ctx, id); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	if calls, _ := g.counts(); calls != 0 {
		t.Fatalf("WriteInput called %d times, want none so far", calls)
	}

	id, bc := r.listening("session")
	for i := range 2 {
		if err := r.svc.CloseStdin(r.ctx, id); err != nil {
			t.Fatalf("close %d: %v", i, err)
		}
	}
	if _, closed, _ := r.fake.Input(bc); !closed {
		t.Fatal("the input is not closed")
	}
	other, obc := r.listening("other")
	r.fake.FailNext(sandboxfake.MethodWriteInput, sandbox.ErrCommandNotFound)
	if err := r.svc.CloseStdin(r.ctx, other); err != nil {
		t.Fatalf("a command the sandbox module does not hold: %v", err)
	}
	r.fake.FailNext(sandboxfake.MethodWriteInput, fmt.Errorf("down: %w", sandbox.ErrRuntimeUnavailable))
	if err := r.svc.CloseStdin(r.ctx, other); !errors.Is(err, exec.ErrBackendUnavailable) {
		t.Fatalf("an unreachable backend: want ErrBackendUnavailable, got %v", err)
	}
	r.fake.FailNext(sandboxfake.MethodWriteInput, sandbox.ErrSupervisorUnavailable)
	matchesNoSentinel(t, "another failure", r.svc.CloseStdin(r.ctx, other))

	waits := make(chan struct{}, 1)
	r.svc.stdin.waiting = func() { waits <- struct{}{} }
	release := g.hold()
	wrote := make(chan writeResult, 1)
	go func() {
		o, err := r.svc.WriteStdin(r.ctx, other, []byte("last\n"))
		wrote <- writeResult{o, err}
	}()
	await(t, "the write reaches the sandbox module", g.entered)
	closed := make(chan error, 1)
	go func() { closed <- r.svc.CloseStdin(r.ctx, other) }()
	await(t, "the close waits for the write", waits)
	if _, c, _ := r.fake.Input(obc); c {
		t.Fatal("the input was closed while a write was in progress")
	}
	release()
	if res := <-wrote; res.outcome != exec.Written || res.err != nil {
		t.Fatalf("write: %s, %v; want written", res.outcome, res.err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("close after the write: %v", err)
	}
	if data, c, _ := r.fake.Input(obc); string(data) != "last\n" || !c {
		t.Fatalf("input %q closed=%v; want the write, then closed", data, c)
	}
}
