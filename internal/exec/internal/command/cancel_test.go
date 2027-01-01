package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

type cancelResult struct {
	reason exec.EndReason
	err    error
}

// requested returns the commands the sandbox module was asked to start, in order.
func (r *rig) requested() []ids.CommandID {
	var out []ids.CommandID
	for _, spec := range r.sb.runs() {
		out = append(out, ids.CommandID(spec.IdempotencyKey))
	}
	return out
}

// TestCancelQueuedAndRunning checks that a queued command ends cancelled at once, never confirmed
// started, and that the next step of its main clone runs at its turn; and that a running command is
// cancelled in the sandbox module and ends cancelled once its output is saved.
func TestCancelQueuedAndRunning(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	head := r.start(r.step("head", clone))
	r.write(r.record(head.ID).BackendCommandID, sandbox.Stdout, "partial output")
	cancelled := r.start(r.step("cancelled", clone))
	next := r.start(r.step("next", clone))
	if head.State != exec.CommandRunning || cancelled.State != exec.CommandQueued || next.State != exec.CommandQueued {
		t.Fatalf("head %+v, cancelled %+v, next %+v", head, cancelled, next)
	}
	for i := range 2 {
		if reason, err := r.svc.Cancel(r.ctx, cancelled.ID); reason != exec.EndCancelled || err != nil {
			t.Fatalf("Cancel %d of a queued command: %q, %v; want cancelled", i, reason, err)
		}
	}
	if rec := r.record(cancelled.ID); rec.State != exec.CommandFinished || rec.Reason != exec.EndCancelled ||
		rec.ConfirmedStarted || rec.FinishedAt == nil {
		t.Fatalf("queued command after Cancel: %+v; want finished, cancelled, never confirmed started", rec)
	}

	if reason, err := r.svc.Cancel(r.ctx, head.ID); reason != "" || err != nil {
		t.Fatalf("Cancel of a running command: %q, %v; want an empty reason", reason, err)
	}
	if rec := r.finished(head.ID); rec.Reason != exec.EndCancelled {
		t.Fatalf("running command after Cancel: %+v; want cancelled", rec)
	}
	if got := r.saved(head.ID, sandbox.Stdout); got != "0:partial output" {
		t.Fatalf("saved stdout %q, want the output written before Cancel", got)
	}
	eventually(t, "the next step runs", func() bool { return r.record(next.ID).State == exec.CommandRunning })
	if got, want := r.requested(), []ids.CommandID{head.ID, next.ID}; !slices.Equal(got, want) {
		t.Fatalf("requested %v, want %v", got, want)
	}
}

// TestCancelFinished checks that a finished command answers its reason and the sandbox module is not
// called, and that an unknown command is exec.ErrNoSuchCommand.
func TestCancelFinished(t *testing.T) {
	r := newRig(t)
	exited, bc := r.running("exited")
	if err := r.fake.Exit(bc, 3); err != nil {
		t.Fatal(err)
	}
	r.finished(exited)
	lost := r.interrupted(r.req("lost"), time.Now())
	if _, err := r.records.UpdateCommand(r.ctx, lost.ID, []exec.CommandState{exec.CommandStarting}, Update{
		State: ptr(exec.CommandFinished), FinishedAt: ptr(time.Now()), Reason: ptr(exec.EndLost), ConfirmedStarted: ptr(false),
	}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[ids.CommandID]exec.EndReason{exited: exec.EndExited, lost.ID: exec.EndLost} {
		if reason, err := r.svc.Cancel(r.ctx, id); reason != want || err != nil {
			t.Fatalf("Cancel of a finished command: %q, %v; want %q", reason, err, want)
		}
	}
	if _, err := r.svc.Cancel(r.ctx, ids.New[ids.CommandID]()); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("an unknown command: want ErrNoSuchCommand, got %v", err)
	}
	if n := r.fake.Calls(sandboxfake.MethodCancel); n != 0 {
		t.Fatalf("Cancel of the sandbox module called %d times", n)
	}
}

// TestCancelStarting checks Cancel of a starting command with a start request in flight, relaunched
// behind its main clone's head, and with its lookup by key waiting for the backend.
func TestCancelStarting(t *testing.T) {
	t.Run("request in flight", func(t *testing.T) {
		r := newRig(t)
		waits := make(chan struct{}, 1)
		r.svc.keys.waiting = func() { waits <- struct{}{} }
		gate := r.sb.hold()
		r.sb.cutWith(fmt.Errorf("cut: %w", sandbox.ErrRuntimeUnavailable))
		started := make(chan exec.StartResult, 1)
		go func() {
			res, err := r.svc.Start(r.ctx, r.req("in-flight"))
			if err != nil {
				t.Error(err)
			}
			started <- res
		}()
		eventually(t, "the start request is made", func() bool { return len(r.sb.runs()) == 1 })
		id := r.listed()[0].ID
		cancelled := make(chan cancelResult, 1)
		go func() {
			reason, err := r.svc.Cancel(r.ctx, id)
			cancelled <- cancelResult{reason, err}
		}()
		await(t, "Cancel waits for the start request", waits)
		if n := r.fake.Calls(sandboxfake.MethodCancel); n != 0 {
			t.Fatalf("Cancel of the sandbox module called %d times before the start request returned", n)
		}
		close(gate)
		if res := <-started; res.State != exec.CommandStarting || !res.Unknown {
			t.Fatalf("Start: %+v; want starting with an unknown outcome", res)
		}
		if res := <-cancelled; res.reason != "" || res.err != nil {
			t.Fatalf("Cancel: %q, %v; want an empty reason", res.reason, res.err)
		}
		if n := r.fake.Calls(sandboxfake.MethodCancel); n != 1 {
			t.Fatalf("Cancel of the sandbox module called %d times, want 1", n)
		}
		if rec := r.finished(id); rec.Reason != exec.EndCancelled {
			t.Fatalf("record %+v, want cancelled", rec)
		}
	})

	t.Run("relaunched behind the head", func(t *testing.T) {
		r := newRig(t)
		const clone = "/repo/main"
		gate := r.delivery.hold("head")
		r.delivery.refuse("head", exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent})
		head := r.step("head", clone)
		head.Credentials = []string{"BUILD_TOKEN"}
		headErr := make(chan error, 1)
		go func() {
			_, err := r.svc.Start(r.ctx, head)
			headErr <- err
		}()
		eventually(t, "the head takes its launch environment", func() bool { return len(r.delivery.calls()) == 1 })
		parked := r.interrupted(r.step("parked", clone), time.Now().Add(-time.Hour))
		if res, err := r.svc.Relaunch(r.ctx, parked.ID); err != nil || res.State != exec.CommandStarting || !res.Unknown {
			t.Fatalf("Relaunch behind the head: %+v, %v", res, err)
		}
		queued := r.start(r.step("queued", clone))
		if reason, err := r.svc.Cancel(r.ctx, parked.ID); reason != exec.EndCancelled || err != nil {
			t.Fatalf("Cancel: %q, %v; want cancelled", reason, err)
		}
		if rec := r.record(parked.ID); rec.State != exec.CommandFinished || rec.Reason != exec.EndCancelled || rec.ConfirmedStarted {
			t.Fatalf("record %+v; want finished, cancelled, never confirmed started", rec)
		}
		close(gate)
		wantNotStarted(t, <-headErr, exec.NotStartedCredentials)
		eventually(t, "the queued step runs", func() bool { return r.record(queued.ID).State == exec.CommandRunning })
		if got, want := r.requested(), []ids.CommandID{queued.ID}; !slices.Equal(got, want) {
			t.Fatalf("requested %v, want %v", got, want)
		}
	})

	t.Run("lookup waiting for the backend", func(t *testing.T) {
		r := newRig(t)
		rec := r.interrupted(r.req("resent"), time.Now())
		r.sb.setLookupDown(true)
		r.fake.FailNext(sandboxfake.MethodRun, fmt.Errorf("refused: %w", sandbox.ErrStateConflict))
		if res, err := r.svc.Relaunch(r.ctx, rec.ID); err != nil || !res.Unknown || !errors.Is(res.Cause, exec.ErrBackendUnavailable) {
			t.Fatalf("Relaunch: %+v, %v; want an unknown outcome, backend unavailable", res, err)
		}
		if reason, err := r.svc.Cancel(r.ctx, rec.ID); reason != "" || !errors.Is(err, exec.ErrBackendUnavailable) {
			t.Fatalf("Cancel: %q, %v; want ErrBackendUnavailable", reason, err)
		}
		if got := r.record(rec.ID); got.State != exec.CommandStarting || got.BackendCommandID != "" {
			t.Fatalf("record %+v; want still starting without a backend command", got)
		}
		if n := r.fake.Calls(sandboxfake.MethodCancel); n != 0 {
			t.Fatalf("Cancel of the sandbox module called %d times", n)
		}
	})
}

// TestCancelUnreachable checks that Cancel of a running command is exec.ErrBackendUnavailable while
// the backend is unreachable and goes through once it is back, and that a command in a sandbox that is
// not running gets an error matching no sentinel and stays running.
func TestCancelUnreachable(t *testing.T) {
	r := newRig(t)
	id, _ := r.running("long")
	r.fake.SetUnreachable(true)
	if reason, err := r.svc.Cancel(r.ctx, id); reason != "" || !errors.Is(err, exec.ErrBackendUnavailable) {
		t.Fatalf("Cancel while unreachable: %q, %v; want ErrBackendUnavailable", reason, err)
	}
	if rec := r.record(id); rec.State != exec.CommandRunning {
		t.Fatalf("record %+v, want still running", rec)
	}
	r.fake.SetUnreachable(false)
	if reason, err := r.svc.Cancel(r.ctx, id); reason != "" || err != nil {
		t.Fatalf("Cancel once reachable: %q, %v", reason, err)
	}
	if rec := r.finished(id); rec.Reason != exec.EndCancelled {
		t.Fatalf("record %+v, want cancelled", rec)
	}

	other, _ := r.running("other")
	if err := r.fake.SuspendLeavingCommands(r.backend); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		reason, err := r.svc.Cancel(r.ctx, other)
		if reason != "" {
			t.Fatalf("Cancel %d in a sandbox that is not running: reason %q", i, reason)
		}
		matchesNoSentinel(t, "Cancel in a sandbox that is not running", err)
	}
	if rec := r.record(other); rec.State != exec.CommandRunning {
		t.Fatalf("record %+v, want still running", rec)
	}
}

// TestStdinCancelTexts checks that an error of the sandbox module whose text holds a path reaches
// neither the errors WriteStdin, CloseStdin and Cancel return nor the service log, which records the
// failures by class.
func TestStdinCancelTexts(t *testing.T) {
	sink := &logSink{}
	r := newRig(t, withLogger(sink))
	const raw = "supervisor detail /var/lib/sandboxes/sbx-1/run.sock"
	id, _ := r.listening("session")
	r.fake.FailNext(sandboxfake.MethodWriteInput, fmt.Errorf("%s: %w", raw, sandbox.ErrSupervisorUnavailable))
	_, unknownErr := r.svc.WriteStdin(r.ctx, id, []byte("x"))
	r.fake.BreakNextWrite(1, fmt.Errorf("%s: %w", raw, sandbox.ErrRuntimeUnavailable))
	_, brokenErr := r.svc.WriteStdin(r.ctx, id, []byte("xy"))
	r.fake.FailNext(sandboxfake.MethodWriteInput, fmt.Errorf("%s: %w", raw, sandbox.ErrInvalidRequest))
	_, refusedErr := r.svc.WriteStdin(r.ctx, id, []byte("x"))
	r.fake.FailNext(sandboxfake.MethodWriteInput, fmt.Errorf("%s: %w", raw, sandbox.ErrRuntimeUnavailable))
	closeErr := r.svc.CloseStdin(r.ctx, id)
	r.fake.FailNext(sandboxfake.MethodCancel, fmt.Errorf("%s: %w", raw, sandbox.ErrStateConflict))
	_, cancelErr := r.svc.Cancel(r.ctx, id)
	for what, err := range map[string]error{
		"an unknown write": unknownErr, "a broken write": brokenErr, "a refused write": refusedErr,
		"a failed close": closeErr, "a failed cancel": cancelErr,
	} {
		if err == nil || strings.Contains(err.Error(), raw) || strings.Contains(err.Error(), "/var/lib") {
			t.Errorf("%s: %v; want an error without the sandbox module's text", what, err)
		}
	}
	for _, c := range []struct{ msg, class string }{
		{"command: writing standard input", "supervisor unavailable"},
		{"command: writing standard input", "runtime unavailable"},
		{"command: closing standard input", "runtime unavailable"},
		{"command: cancelling a command", "state conflict"},
	} {
		if n := sink.count(c.msg, c.class); n != 1 {
			t.Errorf("%q with class %q logged %d times, want 1", c.msg, c.class, n)
		}
	}
	if logs := sink.all(); strings.Contains(logs, raw) || strings.Contains(logs, "/var/lib") {
		t.Errorf("the log carries the sandbox module's text:\n%s", logs)
	}
}

// loggingSigner logs each EnsureRunning to the logger its context carries, as lifecycle does.
type loggingSigner struct{}

func (loggingSigner) EnsureRunning(ctx context.Context, sb ids.SandboxID) error {
	log.FromContext(ctx).InfoContext(ctx, "signing helper checked", slog.String("sandbox", string(sb)))
	return nil
}

// TestBackgroundLogsToServiceLogger checks that what the service calls from background work logs to
// the service's logger, not to the logger of the call that caused the work.
func TestBackgroundLogsToServiceLogger(t *testing.T) {
	service, caller := &logSink{}, &logSink{}
	r := newRig(t, withLogger(service), func(o *Options) { o.Signer = loggingSigner{} })
	ctx := log.WithLogger(r.ctx, slog.New(caller))
	const clone = "/repo/main"
	head, err := r.svc.Start(ctx, r.step("head", clone))
	if err != nil || head.State != exec.CommandRunning {
		t.Fatalf("head: %+v, %v", head, err)
	}
	queued, err := r.svc.Start(ctx, r.step("queued", clone))
	if err != nil || queued.State != exec.CommandQueued {
		t.Fatalf("queued: %+v, %v", queued, err)
	}
	if err = r.fake.Exit(r.record(head.ID).BackendCommandID, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the queued step runs", func() bool { return r.record(queued.ID).State == exec.CommandRunning })
	if n := caller.count("signing helper checked", ""); n != 1 {
		t.Errorf("the caller's logger got %d records, want 1, from the head's start", n)
	}
	if n := service.count("signing helper checked", ""); n != 1 {
		t.Errorf("the service's logger got %d records, want 1, from the queued step's start at its turn", n)
	}
}
