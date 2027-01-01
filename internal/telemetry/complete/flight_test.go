package complete

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// TestCompleteSingleFlightPerRun checks that concurrent calls for one run
// complete it once and that calls for different runs do not wait for each
// other.
func TestCompleteSingleFlightPerRun(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "run-a", bash(1, "T1", "ls"))
	r.store(tenantA, "run-b", bash(1, "T1", "ls"))
	r.mark(tenantA, "run-a", "run-b")
	r.runs.set(tenantA, endedRun("run-a"), endedRun("run-b"))
	started := make(chan ids.RunID, 4)
	gate := r.transcripts.gate("run-a", started)
	waiting := make(chan flightKey, 4)
	r.c.flights.onWait = func(k flightKey) { waiting <- k }
	runA := []ids.RunID{"run-a"}

	first := async(func() { r.c.CompleteEnded(ctx, runA) })
	if run := receive(t, started, "the first transcript call"); run != "run-a" {
		t.Fatalf("first transcript call for %s", run)
	}
	second := async(func() { r.c.CompleteEnded(ctx, runA) })
	select {
	case k := <-waiting:
		if k != (flightKey{tenant: tenantA, run: "run-a"}) {
			t.Fatalf("second call waits for %+v", k)
		}
	case run := <-started:
		t.Fatalf("second call read the transcript of %s while the first was reading it", run)
	case <-time.After(waitLimit):
		t.Fatal("timed out waiting for the second call")
	}

	waiterCtx, cancel := context.WithCancel(ctx)
	third := async(func() { r.c.CompleteEnded(waiterCtx, runA) })
	receive(t, waiting, "the third call to wait")
	cancel()
	receive(t, third, "the waiter whose context ended to return")

	r.c.CompleteEnded(ctx, []ids.RunID{"run-b"})
	if d := r.mustDetail(tenantA, "run-b"); d.State != telemetry.StateFilled {
		t.Errorf("run-b %s while run-a was being completed, want filled", d.State)
	}
	select {
	case <-first:
		t.Fatal("first call returned before its transcript was read")
	case <-second:
		t.Fatal("second call returned before the completion it waits for")
	default:
	}
	if d := r.mustDetail(tenantA, "run-a"); d.State != telemetry.StatePending {
		t.Errorf("run-a %s before its transcript was read, want pending", d.State)
	}

	close(gate)
	receive(t, first, "the first call to return")
	receive(t, second, "the second call to return")

	if d := r.mustDetail(tenantA, "run-a"); d.State != telemetry.StateFilled {
		t.Errorf("run-a %s, want filled", d.State)
	}
	if n := r.transcripts.callsOf("run-a"); n != 1 {
		t.Errorf("%d transcript calls for run-a, want 1", n)
	}
}
