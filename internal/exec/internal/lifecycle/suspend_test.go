package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

var errDown = fmt.Errorf("daemon at %s is down: %w", daemonPath, sandbox.ErrRuntimeUnavailable)

// withSigner creates a running sandbox through the service, with a signing helper.
func (h *harness) withSigner(ctx context.Context, key string) SandboxRecord {
	h.t.Helper()
	h.delivery.signer = port.SignerCommand{Argv: signerArgv}
	rec := h.create(ctx, h.request(key))
	if rec.SignerCommandID == "" {
		h.t.Fatal("no signing helper recorded")
	}
	return rec
}

// suspendAsync starts Suspend of the sandbox and waits until it polls for the signing helper's end.
func (h *harness) suspendAsync(ctx context.Context, id ids.SandboxID) <-chan error {
	h.t.Helper()
	done := make(chan error, 1)
	go func() { done <- h.svc.Suspend(ctx, exec.ByID(id)) }()
	waitFor(h.t, "Suspend polls the signing helper", func() bool { return h.clock.Waiters() > 0 })
	return done
}

func wantDone(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not return")
		return nil
	}
}

func (h *harness) wantBackend(ctx context.Context, backendID string, state sandbox.State) sandbox.Sandbox {
	h.t.Helper()
	sb, err := h.sandbox.Get(ctx, backendID)
	if err != nil || sb.State != state {
		h.t.Fatalf("backend sandbox %s = %+v, %v; want %s", backendID, sb, err, state)
	}
	return sb
}

func (h *harness) wantCommand(ctx context.Context, id string, state sandbox.CommandState) {
	h.t.Helper()
	c, err := h.sandbox.Command(ctx, id)
	if err != nil || c.State != state {
		h.t.Fatalf("command %s = %+v, %v; want %s", id, c, err, state)
	}
}

// TestSuspendCancelsSigner checks that a suspend cancels the signing helper and waits for its end
// before it suspends the backend sandbox, never with Force, and how it continues a record left
// suspending or creating.
func TestSuspendCancelsSigner(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		sig := rec.SignerCommandID
		sp.holdCancel = true
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		done := h.suspendAsync(ctx, rec.ID)
		h.clock.Advance(h.svc.signerPoll)
		waitFor(t, "Suspend polls again", func() bool { return h.clock.Waiters() > 0 })
		if calls := h.trace.since(mark); slices.Contains(calls, "sandbox.Suspend "+rec.BackendID) {
			t.Fatalf("backend sandbox suspended while the signing helper runs: %q", calls)
		}
		if err := h.sandbox.Exit(sig, 0); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(h.svc.signerPoll)
		if err := wantDone(t, done); err != nil {
			t.Fatalf("Suspend: %v", err)
		}

		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + sig,
			"sandbox.Command " + sig,
			"sandbox.Command " + sig,
			"sandbox.Command " + sig,
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"records.Transition suspended",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantSuspendedAt(t, got, h.clock.Now())
		if !got.RunningSince.Equal(*rec.RunningSince) {
			t.Fatalf("RunningSince = %v, want %v", got.RunningSince, rec.RunningSince)
		}
		sb := h.wantBackend(ctx, rec.BackendID, sandbox.StateSuspended)
		if sb.SuspendReason != sandbox.SuspendRequested {
			t.Fatalf("suspend reason = %s", sb.SuspendReason)
		}
		h.wantCommand(ctx, sig, sandbox.CommandFinished)

		mark = h.trace.mark()
		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("repeated Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), nil)
	})

	t.Run("no signing helper", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		r.Kind, r.Labels = exec.KindDedicated, nil
		rec := h.create(ctx, r)
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.DedicatedOf(r.Project)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"records.Transition suspended",
		})
	})

	t.Run("a record left suspending continues from the helper's cancellation", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		h.restart()
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
		h.wantBackend(ctx, rec.BackendID, sandbox.StateSuspended)
	})

	t.Run("a record left suspending after the backend sandbox suspended", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		if err := h.sandbox.Cancel(ctx, rec.SignerCommandID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		suspendedAt := h.clock.Now()
		if err := h.sandbox.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{}); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), suspendedAt)
	})

	t.Run("a backend sandbox the sandbox module no longer has counts as suspended", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
	})

	t.Run("a creating record without a backend sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := mustCreateRecord(t, h.records, ctx, newRecord("key-1"))
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{"records.Transition suspended"})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateRunning)
		h.wantBackend(ctx, got.BackendID, sandbox.StateRunning)
	})

	t.Run("a creating record with a backend sandbox and a helper", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := mustCreateRecord(t, h.records, ctx, newRecord("key-1"))
		backendID := h.addBackend(ctx, rec.ID, 1)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		rec = getRecord(t, h.records, ctx, rec.ID)
		wantState(t, rec, StateCreating)
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + backendID,
			"sandbox.Suspend " + backendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
		h.wantBackend(ctx, backendID, sandbox.StateSuspended)
		h.wantCommand(ctx, rec.SignerCommandID, sandbox.CommandFinished)

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		got := getRecord(t, h.records, ctx, rec.ID)
		if got.State != StateRunning || got.BackendID != backendID {
			t.Fatalf("record = %+v, want running in %s", got, backendID)
		}
	})

	t.Run("a creating record whose suspend fails stays creating", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := mustCreateRecord(t, h.records, ctx, newRecord("key-1"))
		h.addBackend(ctx, rec.ID, 1)
		h.sandbox.FailNext(sandboxfake.MethodSuspend, errDown)

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), exec.ErrBackendUnavailable)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateCreating)
	})

	t.Run("destroyed and unknown sandboxes", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		mark := h.trace.mark()
		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), exec.ErrSandboxDestroyed)
		wantErr(t, h.svc.Suspend(ctx, exec.ByID(ids.New[ids.SandboxID]())), exec.ErrNoSuchSandbox)
		wantErr(t, h.svc.Suspend(ctx, exec.DedicatedOf(ids.New[ids.ProjectID]())), exec.ErrNoSuchSandbox)
		wantErr(t, h.svc.Suspend(ctx, exec.SandboxRef{}), exec.ErrInvalidRequest)
		wantTrace(t, h.trace.since(mark), nil)
	})
}

// TestSuspendRacesStart checks "the first registered wins" between a suspend and a caller's
// command: an unfinished command refuses the suspend, and a registered suspend makes the command's
// insert fail.
func TestSuspendRacesStart(t *testing.T) {
	t.Run("an unfinished command refuses the suspend", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		if err := h.records.InsertCommand(ctx, ids.New[ids.CommandID](), rec.ID); err != nil {
			t.Fatal(err)
		}
		mark := h.trace.mark()

		err := h.svc.Suspend(ctx, exec.ByID(rec.ID))
		wantErr(t, err, exec.ErrCommandsRunning)
		wantTrace(t, h.trace.since(mark), nil)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		h.wantCommand(ctx, rec.SignerCommandID, sandbox.CommandRunning)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
	})

	t.Run("finished commands do not refuse it", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.records.AddCommand(ctx, ids.New[ids.CommandID](), rec.ID, true)
		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
	})

	t.Run("a registered suspend makes the insert fail", func(t *testing.T) {
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		sp.holdCancel = true

		done := h.suspendAsync(ctx, rec.ID)
		wantRefused := func(state RecordState) {
			t.Helper()
			err := h.records.InsertCommand(ctx, ids.New[ids.CommandID](), rec.ID)
			var se *StateError
			if !errors.As(err, &se) || se.State != string(state) || !errors.Is(err, ErrStateConflict) {
				t.Fatalf("InsertCommand = %v, want a *StateError with %s", err, state)
			}
		}
		wantRefused(StateSuspending)

		if err := h.sandbox.Exit(rec.SignerCommandID, 0); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(h.svc.signerPoll)
		if err := wantDone(t, done); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantRefused(StateSuspended)
		if cs := h.records.Commands(ctx, rec.ID); len(cs) != 0 {
			t.Fatalf("commands = %+v", cs)
		}
	})
}

// TestSuspendRollsBack checks that a suspend failing after it was registered leaves the record
// running, or suspended when the sandbox module holds the backend sandbox suspended, and that the
// signing helper is restarted by the next EnsureRunning.
func TestSuspendRollsBack(t *testing.T) {
	t.Run("the sandbox module refuses the suspend", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.clock.Advance(time.Minute)
		h.sandbox.FailNext(sandboxfake.MethodSuspend, errDown)
		mark := h.trace.mark()

		err := h.svc.Suspend(ctx, exec.ByID(rec.ID))
		wantErr(t, err, exec.ErrBackendUnavailable)
		if strings.Contains(err.Error(), daemonPath) {
			t.Fatalf("error %q carries the sandbox module's text", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateRunning)
		if !got.RunningSince.Equal(*rec.RunningSince) {
			t.Fatalf("RunningSince = %v, want %v", got.RunningSince, rec.RunningSince)
		}
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
		h.wantCommand(ctx, rec.SignerCommandID, sandbox.CommandFinished)

		if err := h.svc.EnsureRunning(ctx, rec.ID); err != nil {
			t.Fatalf("EnsureRunning: %v", err)
		}
		signers := h.runningSigners(ctx, rec.BackendID)
		if len(signers) != 1 || signers[0].ID == rec.SignerCommandID {
			t.Fatalf("running helpers = %+v, want one new", signers)
		}
	})

	t.Run("cancelling the helper fails", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.sandbox.FailNext(sandboxfake.MethodCancel, errSpeedFailure)
		mark := h.trace.mark()

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), errBackendFailed)
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition running",
		})
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		h.wantCommand(ctx, rec.SignerCommandID, sandbox.CommandRunning)
	})

	t.Run("the sandbox module suspended the backend sandbox meanwhile", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.clock.Advance(time.Minute)
		lostAt := h.clock.Now()
		if err := h.sandbox.LoseInstance(rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		h.sandbox.FailNext(sandboxfake.MethodCancel, errSpeedFailure)

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), errBackendFailed)
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), lostAt)
	})

	t.Run("cancelling the helper fails after the backend sandbox is gone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		h.sandbox.FailNext(sandboxfake.MethodCancel, errSpeedFailure)
		mark := h.trace.mark()

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), errBackendFailed)
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
	})

	t.Run("ctx ends while the helper runs", func(t *testing.T) {
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		sp.holdCancel = true
		wctx, cancel := context.WithCancel(ctx)
		mark := h.trace.mark()

		done := h.suspendAsync(wctx, rec.ID)
		cancel()
		wantErr(t, wantDone(t, done), context.Canceled)
		if calls := h.trace.since(mark); slices.Contains(calls, "sandbox.Suspend "+rec.BackendID) {
			t.Fatalf("backend sandbox suspended: %q", calls)
		}
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
	})

	t.Run("the record fails after the backend sandbox suspended; the repeat finishes", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		h.clock.Advance(time.Minute)
		suspendedAt := h.clock.Now()
		h.records.FailNext("TransitionSandbox", errCrash)

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), errCrash)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateSuspending)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateSuspended)

		h.clock.Advance(time.Minute)
		mark := h.trace.mark()
		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("repeated Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition suspended",
		})
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), suspendedAt)
	})
}

// strayHelper starts the sandbox's next signing helper, lets the process crash before SetSigner
// records it and restarts the service; it returns the helper, which the record does not name.
func (h *harness) strayHelper(ctx context.Context, id ids.SandboxID) sandbox.Command {
	h.t.Helper()
	before := getRecord(h.t, h.records, ctx, id)
	h.records.FailNext("SetSigner", errCrash)
	h.svc.startSigner(ctx, id, signerArgv)
	if got := getRecord(h.t, h.records, ctx, id); got.SignerCommandID != before.SignerCommandID {
		h.t.Fatalf("SignerCommandID = %q after the crash, want %q", got.SignerCommandID, before.SignerCommandID)
	}
	signers := h.runningSigners(ctx, before.BackendID)
	if len(signers) != 1 {
		h.t.Fatalf("running helpers = %+v, want one", signers)
	}
	h.restart()
	return signers[0]
}

// TestSuspendStopsUnrecordedSigner checks that a suspend refused for running commands stops the
// signing helper a crash before SetSigner left unrecorded, records it and suspends once more, and
// that a caller's running command still refuses the suspend.
func TestSuspendStopsUnrecordedSigner(t *testing.T) {
	t.Run("the first helper of the backend sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		stray := h.strayHelper(ctx, rec.ID)
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Commands " + rec.BackendID,
			"sandbox.Cancel " + stray.ID,
			"sandbox.Command " + stray.ID,
			"records.SetSigner",
			"sandbox.Suspend " + rec.BackendID,
			"records.Transition suspended",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantSuspendedAt(t, got, h.clock.Now())
		if got.SignerCommandID != stray.ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, stray.ID)
		}
		h.wantCommand(ctx, stray.ID, sandbox.CommandFinished)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateSuspended)
	})

	t.Run("a helper started after the recorded one", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		if err := h.sandbox.Exit(rec.SignerCommandID, 1); err != nil {
			t.Fatal(err)
		}
		stray := h.strayHelper(ctx, rec.ID)
		if stray.IdempotencyKey != signerKey(rec.SignerCommandID, 0) {
			t.Fatalf("stray helper's key = %q", stray.IdempotencyKey)
		}
		mark := h.trace.mark()

		if err := h.svc.Suspend(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + rec.SignerCommandID,
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Commands " + rec.BackendID,
			"sandbox.Cancel " + stray.ID,
			"sandbox.Command " + stray.ID,
			"records.SetSigner",
			"sandbox.Suspend " + rec.BackendID,
			"records.Transition suspended",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateSuspended)
		if got.SignerCommandID != stray.ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, stray.ID)
		}
		h.wantCommand(ctx, stray.ID, sandbox.CommandFinished)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateSuspended)
	})

	t.Run("a caller's command still runs", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		stray := h.strayHelper(ctx, rec.ID)
		caller, err := h.sandbox.Run(ctx, rec.BackendID, sandbox.CommandSpec{
			IdempotencyKey: string(ids.New[ids.CommandID]()),
			Argv:           []string{"make", "test"},
		})
		if err != nil {
			t.Fatal(err)
		}
		mark := h.trace.mark()

		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), exec.ErrCommandsRunning)
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Commands " + rec.BackendID,
			"sandbox.Cancel " + stray.ID,
			"sandbox.Command " + stray.ID,
			"records.SetSigner",
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateRunning)
		if got.SignerCommandID != stray.ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, stray.ID)
		}
		h.wantCommand(ctx, stray.ID, sandbox.CommandFinished)
		h.wantCommand(ctx, caller.ID, sandbox.CommandRunning)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)

		mark = h.trace.mark()
		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), exec.ErrCommandsRunning)
		wantTrace(t, h.trace.since(mark), []string{
			"records.BeginSuspend",
			"sandbox.Cancel " + stray.ID,
			"sandbox.Command " + stray.ID,
			"sandbox.Get " + rec.BackendID,
			"sandbox.Suspend " + rec.BackendID,
			"sandbox.Commands " + rec.BackendID,
			"sandbox.Get " + rec.BackendID,
			"records.Transition running",
		})
	})
}
