package complete

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// stopAtEnd stops the rig's triggers when the test ends.
func (r *rig) stopAtEnd() {
	r.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
		defer cancel()
		if err := r.c.Stop(ctx); err != nil {
			r.t.Errorf("Stop: %v", err)
		}
	})
}

// start starts the rig's triggers with onSweep as their sweep hook and stops
// them when the test ends.
func (r *rig) start(onSweep func(context.Context, sweepKind)) {
	r.c.trig.onSweep = onSweep
	r.stopAtEnd()
	r.c.Start(r.plain())
}

// recordSweeps returns a sweep hook that sends the kind of every sweep as it
// ends, and the channel it sends on.
func recordSweeps() (func(context.Context, sweepKind), <-chan sweepKind) {
	ch := make(chan sweepKind, 16)
	return func(ctx context.Context, kind sweepKind) {
		select {
		case ch <- kind:
			return
		default:
		}
		select {
		case ch <- kind:
		case <-ctx.Done():
		}
	}, ch
}

// expectSweep fails the test unless the next sweep to end is of kind want.
func expectSweep(t *testing.T, sweeps <-chan sweepKind, want sweepKind, what string) {
	t.Helper()
	if got := receive(t, sweeps, what); got != want {
		t.Fatalf("%s: sweep kind %d, want %d", what, got, want)
	}
}

// noTotal is a run that ended at at without a total.
func noTotal(run ids.RunID, at time.Time) telemetry.RunInfo {
	return telemetry.RunInfo{Run: run, Ended: true, EndedAt: at}
}

// TestStartDoesNotWaitForStartupSweep checks that Start returns while the
// startup sweep is blocked, and that the sweep completes the run afterwards.
func TestStartDoesNotWaitForStartupSweep(t *testing.T) {
	r := newRig(t)
	r.runs.set(tenantA, noTotal("run-1", t0.Add(-time.Hour)))
	started := make(chan ids.RunID, 1)
	gate := r.transcripts.gate("run-1", started)
	hook, sweeps := recordSweeps()
	r.c.trig.onSweep = hook
	r.stopAtEnd()

	receive(t, async(func() { r.c.Start(r.plain()) }), "Start to return")
	receive(t, started, "the startup sweep to read the transcript")
	if d, ok := r.detail(tenantA, "run-1"); ok && d.State.Final() {
		t.Fatalf("run-1 is %s while its transcript is still being read", d.State)
	}

	close(gate)
	expectSweep(t, sweeps, sweepStartup, "the startup sweep")
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StateFilled {
		t.Errorf("state %s, want filled", d.State)
	}
}

// TestStopWaitsForSweepAndEndsWaits checks that Stop cancels and waits for the
// sweep in flight and ends the wait for agent's changes, that it returns
// ctx's error when ctx ends before a blocked sweep does, and that the
// interrupted run stays pending either way.
func TestStopWaitsForSweepAndEndsWaits(t *testing.T) {
	t.Run("sweep in flight", func(t *testing.T) {
		r := newRig(t)
		r.store(tenantA, "run-1", bash(1, "T1", "ls"))
		r.runs.set(tenantA, noTotal("run-1", t0.Add(-time.Hour)))
		started := make(chan ids.RunID, 1)
		r.transcripts.gate("run-1", started)
		hook, sweeps := recordSweeps()
		r.start(hook)
		receive(t, started, "the startup sweep to read the transcript")

		ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
		defer cancel()
		if err := r.c.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		select {
		case <-sweeps:
		default:
			t.Error("Stop returned before the sweep in flight ended")
		}
		select {
		case <-r.c.trig.waitDone:
		default:
			t.Error("the wait for agent's changes still runs after Stop")
		}
		if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
			t.Errorf("state %s, want pending", d.State)
		}
	})

	t.Run("ctx ends first", func(t *testing.T) {
		r := newRig(t)
		r.store(tenantA, "run-1", bash(1, "T1", "ls"))
		r.runs.set(tenantA, endedRun("run-1"))
		flushing := make(chan struct{}, 1)
		release := make(chan struct{})
		r.flusher.onFlush(func() {
			flushing <- struct{}{}
			<-release
		})
		r.start(nil)
		receive(t, flushing, "the startup sweep to flush")

		ended, cancel := context.WithCancel(context.Background())
		cancel()
		if err := r.c.Stop(ended); !errors.Is(err, context.Canceled) {
			t.Fatalf("Stop with an ended ctx = %v, want context.Canceled", err)
		}
		close(release)
		ctx, cancelWait := context.WithTimeout(context.Background(), waitLimit)
		defer cancelWait()
		if err := r.c.Stop(ctx); err != nil {
			t.Fatalf("second Stop: %v", err)
		}
		if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
			t.Errorf("state %s, want pending", d.State)
		}
	})
}
