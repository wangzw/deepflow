package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

func wantSuspendedAt(t *testing.T, got SandboxRecord, at time.Time) {
	t.Helper()
	if got.State != StateSuspended || got.SuspendedAt == nil || !got.SuspendedAt.Equal(at) {
		t.Fatalf("record = %s at %v, want suspended at %v", got.State, got.SuspendedAt, at)
	}
}

// TestObserveLost checks that Observe brings running and suspending records in line with what the
// sandbox module holds of their backend sandbox and leaves the other records alone.
func TestObserveLost(t *testing.T) {
	t.Run("instance lost", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.clock.Advance(time.Minute)
		lostAt := h.clock.Now()
		if err := h.sandbox.LoseInstance(rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)

		if err := h.svc.Observe(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		got := getRecord(t, h.records, ctx, rec.ID)
		wantSuspendedAt(t, got, lostAt)
		if got.BackendID != rec.BackendID {
			t.Fatalf("BackendID = %q, want %q", got.BackendID, rec.BackendID)
		}
	})

	t.Run("backend sandbox gone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		if err := h.svc.Observe(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
	})

	t.Run("suspending settled as suspended", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		h.clock.Advance(time.Minute)
		suspendedAt := h.clock.Now()
		if err := h.sandbox.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{}); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		if err := h.svc.Observe(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), suspendedAt)
	})

	t.Run("suspending settled as running", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		h.clock.Advance(time.Minute)
		if err := h.svc.Observe(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		got := getRecord(t, h.records, ctx, rec.ID)
		if got.State != StateRunning || !reflect.DeepEqual(got.RunningSince, rec.RunningSince) {
			t.Fatalf("record = %s since %v, want running since %v", got.State, got.RunningSince, rec.RunningSince)
		}
	})

	t.Run("suspending with its backend sandbox gone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		if err := h.svc.Observe(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		wantSuspendedAt(t, getRecord(t, h.records, ctx, rec.ID), h.clock.Now())
	})

	t.Run("left alone when the sandbox module agrees", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		running := h.seedRunning(ctx)
		if err := h.svc.Observe(ctx, running.ID); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, h.records, ctx, running.ID); !reflect.DeepEqual(got, running) {
			t.Fatalf("running record changed: %+v, want %+v", got, running)
		}

		creating := mustCreateRecord(t, h.records, ctx, newRecord("creating"))
		h.addBackend(ctx, creating.ID, 1)
		suspended := h.seedRunning(ctx)
		h.transition(ctx, suspended.ID, StateRunning, StateSuspended)
		if err := h.sandbox.Suspend(ctx, suspended.BackendID, sandbox.SuspendOptions{}); err != nil {
			t.Fatal(err)
		}
		destroyed := h.seedRunning(ctx)
		h.transition(ctx, destroyed.ID, StateRunning, StateDestroyed)
		if err := h.sandbox.Destroy(ctx, destroyed.BackendID); err != nil {
			t.Fatal(err)
		}
		gets := h.sandbox.Calls(sandboxfake.MethodGet)
		for _, id := range []ids.SandboxID{creating.ID, suspended.ID, destroyed.ID} {
			before := getRecord(t, h.records, ctx, id)
			h.clock.Advance(time.Minute)
			if err := h.svc.Observe(ctx, id); err != nil {
				t.Fatalf("Observe(%s): %v", before.State, err)
			}
			if got := getRecord(t, h.records, ctx, id); !reflect.DeepEqual(got, before) {
				t.Fatalf("%s record changed: %+v, want %+v", before.State, got, before)
			}
		}
		if n := h.sandbox.Calls(sandboxfake.MethodGet); n != gets {
			t.Fatalf("Get calls = %d, want %d", n, gets)
		}
	})

	t.Run("errors", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)

		wantErr(t, h.svc.Observe(context.Background(), rec.ID), tenant.ErrNoTenantInContext)
		wantErr(t, h.svc.Observe(ctx, ids.New[ids.SandboxID]()), exec.ErrNoSuchSandbox)
		if n := h.sandbox.Calls(sandboxfake.MethodGet); n != 0 {
			t.Fatalf("Get calls = %d", n)
		}

		h.sandbox.FailNext(sandboxfake.MethodGet, fmt.Errorf("down: %w", sandbox.ErrRuntimeUnavailable))
		wantErr(t, h.svc.Observe(ctx, rec.ID), exec.ErrBackendUnavailable)
		h.sandbox.FailNext(sandboxfake.MethodGet, errors.New("unknown"))
		wantErr(t, h.svc.Observe(ctx, rec.ID), errBackendFailed)
		if got := getRecord(t, h.records, ctx, rec.ID); !reflect.DeepEqual(got, rec) {
			t.Fatalf("record changed: %+v, want %+v", got, rec)
		}
	})

	t.Run("runs in the sandbox's turn", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		if err := h.sandbox.LoseInstance(rec.BackendID); err != nil {
			t.Fatal(err)
		}
		release, err := h.svc.turns.acquire(ctx, rec.ID)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- h.svc.Observe(ctx, rec.ID) }()
		waitFor(t, "Observe waits for the turn", func() bool { return h.turnRefs(rec.ID) == 2 })
		if n := h.sandbox.Calls(sandboxfake.MethodGet); n != 0 {
			t.Fatalf("Get calls while the turn is held = %d", n)
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.State != StateSuspended {
			t.Fatalf("state = %s", got.State)
		}
	})
}
