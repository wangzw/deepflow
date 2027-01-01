package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// step is a request in the rig's sandbox under key, with the key as its origin, for the main clone.
func (r *rig) step(key, clone string) exec.StartRequest {
	req := r.req(key)
	req.Origin, req.MainClone = exec.OriginID(key), clone
	return req
}

// finished waits until the command's record is finished and returns it.
func (r *rig) finished(id ids.CommandID) Record {
	r.t.Helper()
	eventually(r.t, "the end of "+string(id)+" is recorded", func() bool { return r.record(id).State == exec.CommandFinished })
	return r.record(id)
}

// follower opens a follower of the stream from offset 0 once the service has opened its writer.
func (r *rig) follower(id ids.CommandID, name sandbox.Stream) *output.Reader {
	r.t.Helper()
	k := r.key(id, name)
	// A Reader opened while the writer is being created can miss it and end at offset 0.
	eventually(r.t, "the "+string(name)+" writer is open", func() bool { return r.opened.has(k) })
	rd, err := r.svc.output.Reader(k, 0, true)
	if err != nil {
		r.t.Fatalf("following %s of %s: %v", name, id, err)
	}
	r.t.Cleanup(func() { _ = rd.Close() })
	return rd
}

// drain reads a follower to its end and returns the bytes read; an end other than io.EOF fails.
func drain(t *testing.T, rd *output.Reader) string {
	t.Helper()
	var got []byte
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		it, err := rd.Next(ctx)
		cancel()
		switch {
		case errors.Is(err, io.EOF):
			return string(got)
		case err != nil:
			t.Fatalf("following a stream: %v", err)
		}
		got = append(got, it.Chunk.Data...)
	}
}

func exitText(code *int) string {
	if code == nil {
		return "none"
	}
	return strconv.Itoa(*code)
}

// TestFinishAfterDrain checks that a command's end is recorded only after both its streams are saved,
// and that a follower of either stream sees the stream end only once the record is finished.
func TestFinishAfterDrain(t *testing.T) {
	r := newRig(t)
	faults := &writeFaults{}
	faults.install(r.svc)
	id, bc := r.running("k")
	stdout, stderr := r.follower(id, sandbox.Stdout), r.follower(id, sandbox.Stderr)

	faults.set(errors.New("disk full"))
	r.write(bc, sandbox.Stdout, "tail")
	if err := r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "stderr ends", func() bool { return r.streamEnd(id, sandbox.Stderr) == streamEnded })
	eventually(t, "the failed write is tried again", func() bool {
		_, failures := faults.counts()
		return failures >= 3
	})
	if rec := r.record(id); rec.State != exec.CommandRunning {
		t.Fatalf("the record is %s while stdout is not saved", rec.State)
	}

	faults.set(nil)
	for _, f := range []struct {
		name sandbox.Stream
		rd   *output.Reader
		want string
	}{{sandbox.Stdout, stdout, "tail"}, {sandbox.Stderr, stderr, ""}} {
		if got := drain(t, f.rd); got != f.want {
			t.Fatalf("%s follower read %q, want %q", f.name, got, f.want)
		}
		if rec := r.record(id); rec.State != exec.CommandFinished {
			t.Fatalf("%s ended while the record is %s", f.name, rec.State)
		}
	}
	rec := r.record(id)
	if rec.Reason != exec.EndExited || exitText(rec.ExitCode) != "0" || rec.FinishedAt == nil || !rec.ConfirmedStarted {
		t.Fatalf("record %+v, want exited with 0, confirmed started", rec)
	}
}

// TestReasonMapping checks the end recorded for each answer of the sandbox module: out of memory
// counts as exited with its exit code, timeout and cancelled keep the exit code given, and a command
// that is not there ended with its sandbox when exec's sandbox record is destroyed, else it is lost.
func TestReasonMapping(t *testing.T) {
	answer := func(reason sandbox.Reason, code int) func(*sandbox.Command) {
		return func(c *sandbox.Command) { c.Reason, c.ExitCode = reason, code }
	}
	cases := []struct {
		name   string
		end    func(r *rig, bc string) error
		reason exec.EndReason
		exit   string
	}{
		{"exited", func(r *rig, bc string) error { return r.fake.Exit(bc, 3) }, exec.EndExited, "3"},
		{"oom", func(r *rig, bc string) error {
			r.sb.answer(bc, answer(sandbox.ReasonOOM, 137))
			return r.fake.Exit(bc, 137)
		}, exec.EndExited, "137"},
		{"timeout", func(r *rig, bc string) error {
			r.sb.answer(bc, answer(sandbox.ReasonTimeout, 143))
			return r.fake.Timeout(bc)
		}, exec.EndTimeout, "143"},
		{"cancelled", func(r *rig, bc string) error {
			r.sb.answer(bc, answer(sandbox.ReasonCancelled, 137))
			return r.fake.Cancel(r.ctx, bc)
		}, exec.EndCancelled, "137"},
		{"destroyed", func(r *rig, bc string) error {
			r.sb.answer(bc, answer(sandbox.ReasonDestroyed, 0))
			return r.fake.Exit(bc, 0)
		}, exec.EndSandboxDestroyed, "none"},
		{"lost", func(r *rig, _ string) error { return r.fake.LoseInstance(r.backend) }, exec.EndLost, "none"},
		{"not found, sandbox record destroyed", func(r *rig, _ string) error {
			r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.State = SandboxDestroyed })
			return r.fake.Destroy(r.ctx, r.backend)
		}, exec.EndSandboxDestroyed, "none"},
		{"not found, sandbox record running", func(r *rig, _ string) error {
			return r.fake.Destroy(r.ctx, r.backend)
		}, exec.EndLost, "none"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			id, bc := r.running("k")
			if err := c.end(r, bc); err != nil {
				t.Fatal(err)
			}
			rec := r.finished(id)
			if rec.Reason != c.reason || exitText(rec.ExitCode) != c.exit {
				t.Fatalf("recorded %s with exit code %s, want %s with %s", rec.Reason, exitText(rec.ExitCode), c.reason, c.exit)
			}
			if !rec.ConfirmedStarted || rec.StartedAt == nil || rec.FinishedAt == nil {
				t.Fatalf("record %+v, want confirmed started with start and finish times", rec)
			}
		})
	}
}

// TestSandboxLostMarksCommands checks that when the sandbox module loses the instance, the running
// commands in it end lost and the main clone's queue moves on to the step behind, which cannot start
// in the suspended sandbox.
func TestSandboxLostMarksCommands(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	head := r.start(r.step("head", clone))
	queued := r.start(r.step("queued", clone))
	free := r.start(r.step("free", ""))
	if head.State != exec.CommandRunning || queued.State != exec.CommandQueued || free.State != exec.CommandRunning {
		t.Fatalf("head %+v, queued %+v, free %+v", head, queued, free)
	}
	if err := r.fake.LoseInstance(r.backend); err != nil {
		t.Fatal(err)
	}
	for _, id := range []ids.CommandID{head.ID, free.ID} {
		if rec := r.finished(id); rec.Reason != exec.EndLost || !rec.ConfirmedStarted || rec.ExitCode != nil {
			t.Fatalf("record %+v, want lost, confirmed started, no exit code", rec)
		}
	}
	if rec := r.finished(queued.ID); rec.Reason != exec.EndLost || rec.ConfirmedStarted {
		t.Fatalf("the queued step %+v, want lost at its turn, never confirmed started", rec)
	}
	if runs := r.sb.runs(); len(runs) != 3 || runs[2].IdempotencyKey != string(queued.ID) {
		t.Fatalf("Run calls %+v, want the queued step requested last", runs)
	}
}

// TestUnknownNeverStartedIsLost checks that a start whose outcome is not known and that never started
// ends lost, never confirmed started, once the sandbox module's start grace expires.
func TestUnknownNeverStartedIsLost(t *testing.T) {
	r := newRig(t)
	r.fake.SetUnreachable(true)
	res := r.start(r.req("k"))
	if !res.Unknown || res.State != exec.CommandStarting {
		t.Fatalf("Start: %+v", res)
	}
	r.fake.SetUnreachable(false)
	if n := r.fake.ExpireStartGrace(); n != 1 {
		t.Fatalf("%d commands judged lost, want 1", n)
	}
	rec := r.finished(res.ID)
	if rec.Reason != exec.EndLost || rec.ConfirmedStarted || rec.StartedAt != nil || rec.ExitCode != nil || rec.FinishedAt == nil {
		t.Fatalf("record %+v, want lost, never confirmed started, without a start time or exit code", rec)
	}
}

// TestUnknownEndedWithoutOutput checks that a start whose outcome is not known and that exits without
// any output is recorded as exited and confirmed started.
func TestUnknownEndedWithoutOutput(t *testing.T) {
	r := newRig(t)
	r.sb.cutWith(fmt.Errorf("sandboxfake: run reply: %w", sandbox.ErrRuntimeUnavailable))
	res := r.start(r.req("k"))
	if !res.Unknown || res.State != exec.CommandStarting {
		t.Fatalf("Start: %+v", res)
	}
	bc := r.record(res.ID).BackendCommandID
	if err := r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	rec := r.finished(res.ID)
	if rec.Reason != exec.EndExited || exitText(rec.ExitCode) != "0" || !rec.ConfirmedStarted || rec.StartedAt == nil {
		t.Fatalf("record %+v, want exited with 0, confirmed started, with a start time", rec)
	}
	if got := r.saved(res.ID, sandbox.Stdout) + r.saved(res.ID, sandbox.Stderr); got != "" {
		t.Fatalf("saved %q, want nothing", got)
	}
}

// finishingRecords finishes a command as someone else would, right after the service's next read of
// that command.
type finishingRecords struct {
	*recordsFake

	mu     sync.Mutex
	target ids.CommandID
	change Update
}

func (f *finishingRecords) arm(id ids.CommandID, u Update) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.target, f.change = id, u
}

func (f *finishingRecords) Command(ctx context.Context, id ids.CommandID) (Record, error) {
	rec, err := f.recordsFake.Command(ctx, id)
	f.mu.Lock()
	hit := err == nil && id == f.target
	if hit {
		f.target = ""
	}
	f.mu.Unlock()
	if hit {
		if _, uerr := f.UpdateCommand(ctx, id, []exec.CommandState{rec.State}, f.change); uerr != nil {
			return Record{}, uerr
		}
	}
	return rec, err
}

// TestFinishedElsewhere checks that a record someone else has finished, before the end is judged or
// while it is recorded, is taken as it is, and that its streams are finished and its main clone's
// queue moves on all the same.
func TestFinishedElsewhere(t *testing.T) {
	const clone = "/repo/main"
	elsewhere := Update{State: ptr(exec.CommandFinished), Reason: ptr(exec.EndCancelled), FinishedAt: ptr(time.Now())}
	for _, when := range []string{"before the end is judged", "while the end is recorded"} {
		t.Run(when, func(t *testing.T) {
			fr := &finishingRecords{}
			r := newRig(t, func(o *Options) {
				fr.recordsFake = o.Records.(*recordsFake)
				o.Records = fr
			})
			head := r.start(r.step("head", clone))
			queued := r.start(r.step("queued", clone))
			bc := r.record(head.ID).BackendCommandID
			stdout := r.follower(head.ID, sandbox.Stdout)
			if when == "before the end is judged" {
				if _, err := r.records.UpdateCommand(r.ctx, head.ID, []exec.CommandState{exec.CommandRunning}, elsewhere); err != nil {
					t.Fatal(err)
				}
			} else {
				fr.arm(head.ID, elsewhere)
			}
			r.write(bc, sandbox.Stdout, "out")
			if err := r.fake.Exit(bc, 0); err != nil {
				t.Fatal(err)
			}
			if got := drain(t, stdout); got != "out" {
				t.Fatalf("follower read %q, want %q", got, "out")
			}
			if rec := r.record(head.ID); rec.Reason != exec.EndCancelled || rec.ExitCode != nil {
				t.Fatalf("record %+v, want cancelled as finished elsewhere", rec)
			}
			eventually(t, "the step behind runs", func() bool { return r.record(queued.ID).State == exec.CommandRunning })
		})
	}
}

// TestMainCloneSerial checks that three steps of one main clone run one after another, the head whose
// start has an unknown outcome holding its place until it ends, while a step of another clone does
// not wait.
func TestMainCloneSerial(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	r.fake.SetUnreachable(true)
	first := r.start(r.step("first", clone))
	r.fake.SetUnreachable(false)
	second := r.start(r.step("second", clone))
	third := r.start(r.step("third", clone))
	other := r.start(r.step("other", "/repo/other"))
	if !first.Unknown || second.State != exec.CommandQueued || third.State != exec.CommandQueued || other.State != exec.CommandRunning {
		t.Fatalf("first %+v, second %+v, third %+v, other %+v", first, second, third, other)
	}
	fbc := r.record(first.ID).BackendCommandID
	eventually(t, "the head's streams are read", func() bool {
		n := 0
		for _, c := range r.sb.outputCalls(fbc) {
			if c.opened {
				n++
			}
		}
		return n >= len(streams)
	})
	if n := len(r.sb.runs()); n != 2 {
		t.Fatalf("Run called %d times while the head's outcome is not known, want 2", n)
	}

	if n := r.fake.ExpireStartGrace(); n != 1 {
		t.Fatalf("%d commands judged lost, want 1", n)
	}
	eventually(t, "the second step runs", func() bool { return r.record(second.ID).State == exec.CommandRunning })
	if rec := r.record(first.ID); rec.State != exec.CommandFinished || rec.Reason != exec.EndLost || rec.ConfirmedStarted {
		t.Fatalf("the head %+v, want lost, never confirmed started", rec)
	}
	if rec := r.record(third.ID); rec.State != exec.CommandQueued {
		t.Fatalf("the third step %+v, want queued while the second runs", rec)
	}

	if err := r.fake.Exit(r.record(second.ID).BackendCommandID, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the third step runs", func() bool { return r.record(third.ID).State == exec.CommandRunning })
	var keys []ids.CommandID
	for _, spec := range r.sb.runs() {
		keys = append(keys, ids.CommandID(spec.IdempotencyKey))
	}
	if want := []ids.CommandID{first.ID, other.ID, second.ID, third.ID}; !slices.Equal(keys, want) {
		t.Fatalf("requested %v, want %v", keys, want)
	}
}

// TestTakeOverResumesTracking checks that a command found unfinished at startup keeps its saved output,
// is read on from the saved end, holds its main clone's queue and has its end recorded; that a start
// whose outcome was not known is tracked too; and that other records are refused.
func TestTakeOverResumesTracking(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	// found records a command the service ran before it stopped: it has its backend ids and is running
	// in the sandbox module.
	found := func(key, mainClone string, state exec.CommandState) (Record, string) {
		t.Helper()
		req := r.step(key, mainClone)
		rec := r.interrupted(req, time.Now())
		cmd, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{IdempotencyKey: string(rec.ID), Argv: req.Argv, Dir: req.Dir, NoTimeout: true})
		if err != nil {
			t.Fatal(err)
		}
		u := Update{BackendCommandID: ptr(cmd.ID)}
		if state == exec.CommandRunning {
			u.State, u.ConfirmedStarted, u.StartedAt = ptr(exec.CommandRunning), ptr(true), ptr(cmd.StartedAt)
		}
		if rec, err = r.records.UpdateCommand(r.ctx, rec.ID, []exec.CommandState{exec.CommandStarting}, u); err != nil {
			t.Fatal(err)
		}
		return rec, cmd.ID
	}

	rec, bc := found("taken", clone, exec.CommandRunning)
	// Before it stopped, the service saved stdout up to offset 4, which the sandbox module handed over.
	r.write(bc, sandbox.Stdout, "aaaa")
	rd, err := r.fake.Output(r.ctx, bc, sandbox.OutputQuery{Stream: sandbox.Stdout})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(rd, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	_ = rd.Close()
	w, err := r.svc.output.Writer(r.key(rec.ID, sandbox.Stdout))
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(0, []byte("aaaa")); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	r.write(bc, sandbox.Stdout, "bbbb")
	r.write(bc, sandbox.Stderr, "err")

	if err = r.svc.TakeOver(r.ctx, rec.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the output is read on", func() bool {
		return r.saved(rec.ID, sandbox.Stdout) == "0:aaaabbbb" && r.saved(rec.ID, sandbox.Stderr) == "0:err"
	})
	var from []int64
	for _, c := range r.sb.outputCalls(bc) {
		if c.opened && c.query.Stream == sandbox.Stdout {
			from = append(from, c.query.Offset)
		}
	}
	if !slices.Equal(from, []int64{4}) {
		t.Fatalf("stdout read from %v, want from the saved end 4", from)
	}
	next := r.start(r.step("next", clone))
	if next.State != exec.CommandQueued {
		t.Fatalf("a step of the same clone: %+v, want queued behind the command taken over", next)
	}
	if err = r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	if got := r.finished(rec.ID); got.Reason != exec.EndExited || exitText(got.ExitCode) != "0" {
		t.Fatalf("record %+v, want exited with 0", got)
	}
	eventually(t, "the step behind runs", func() bool { return r.record(next.ID).State == exec.CommandRunning })

	unknown, ubc := found("unknown", "", exec.CommandStarting)
	if err = r.svc.TakeOver(r.ctx, unknown.ID); err != nil {
		t.Fatal(err)
	}
	r.write(ubc, sandbox.Stdout, "x")
	eventually(t, "the start becomes running with its first output", func() bool {
		return r.record(unknown.ID).State == exec.CommandRunning
	})

	later := r.start(r.step("later", clone))
	bare := r.interrupted(r.req("bare"), time.Now())
	for _, id := range []ids.CommandID{rec.ID, later.ID, bare.ID} {
		if err = r.svc.TakeOver(r.ctx, id); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Fatalf("TakeOver of %s: want ErrInvalidRequest, got %v", r.record(id).State, err)
		}
	}
	if err = r.svc.TakeOver(r.ctx, ids.New[ids.CommandID]()); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("TakeOver of an unknown command: want ErrNoSuchCommand, got %v", err)
	}
	if err = r.svc.TakeOver(context.Background(), rec.ID); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("TakeOver without a tenant: want ErrNoTenantInContext, got %v", err)
	}
}
