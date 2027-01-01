package complete

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// TestSweepCompletesOnAgentChange checks that a run that ended is completed
// by the sweep that follows a rise of agent's change sequence, and that a run
// still going is not.
func TestSweepCompletesOnAgentChange(t *testing.T) {
	r := newRig(t)
	r.store(tenantA, "run-end", bash(1, "T1", "ls"))
	r.store(tenantA, "run-go", bash(1, "T1", "ls"))
	r.runs.set(tenantA, telemetry.RunInfo{Run: "run-end"}, telemetry.RunInfo{Run: "run-go"})
	hook, sweeps := recordSweeps()
	r.start(hook)
	expectSweep(t, sweeps, sweepStartup, "the startup sweep")

	r.runs.set(tenantA, endedRun("run-end"))
	if d := r.mustDetail(tenantA, "run-end"); d.State != telemetry.StatePending {
		t.Fatalf("run-end is %s before agent's change, want pending", d.State)
	}
	r.runs.Bump()
	expectSweep(t, sweeps, sweepChange, "the change sweep")

	if d := r.mustDetail(tenantA, "run-end"); d.State != telemetry.StateIntact {
		t.Errorf("run-end is %s, want intact", d.State)
	}
	if d := r.mustDetail(tenantA, "run-go"); d.State != telemetry.StatePending {
		t.Errorf("run-go is %s, want pending", d.State)
	}
}

// TestSweepOnTimerFindsPendingRuns checks that a pending run whose end agent
// never announced is completed by the sweep the clock starts a minute later.
func TestSweepOnTimerFindsPendingRuns(t *testing.T) {
	r := newRig(t)
	r.store(tenantA, "run-1", bash(1, "T1", "ls"))
	r.runs.set(tenantA, telemetry.RunInfo{Run: "run-1"})
	ended := make(chan sweepKind)
	resume := make(chan struct{})
	r.start(func(ctx context.Context, kind sweepKind) {
		select {
		case ended <- kind:
		case <-ctx.Done():
			return
		}
		select {
		case <-resume:
		case <-ctx.Done():
		}
	})
	if kind := receive(t, ended, "the startup sweep"); kind != sweepStartup {
		t.Fatalf("first sweep kind %d, want the startup sweep", kind)
	}
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
		t.Fatalf("run-1 is %s while agent reports it running, want pending", d.State)
	}

	// The loop is held in its run, so the minute passes before it arms its timer.
	r.runs.set(tenantA, endedRun("run-1"))
	r.clk.Advance(sweepInterval)
	close(resume)
	if kind := receive(t, ended, "the timer sweep"); kind != sweepTimer {
		t.Fatalf("second sweep kind %d, want the timer sweep", kind)
	}
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StateIntact {
		t.Errorf("run-1 is %s, want intact", d.State)
	}
}

// TestSweepWatermarkAndOverlap checks that a change sweep asks agent for the
// runs ended since the latest end time seen less the overlap, so that a run
// that ended within the overlap is found, and that runs found again are
// completed once.
func TestSweepWatermarkAndOverlap(t *testing.T) {
	r := newRig(t)
	r.tenants.ids = []tenant.ID{tenantA}
	hook, sweeps := recordSweeps()
	r.start(hook)
	expectSweep(t, sweeps, sweepStartup, "the startup sweep")

	t1 := t0.Add(-10 * time.Minute)
	r.runs.set(tenantA, noTotal("R1", t1))
	r.runs.Bump()
	expectSweep(t, sweeps, sweepChange, "the first change sweep")

	r.runs.set(tenantA, noTotal("R2", t1), noTotal("R3", t1.Add(-overlap/2)))
	r.runs.Bump()
	expectSweep(t, sweeps, sweepChange, "the second change sweep")
	r.runs.Bump()
	expectSweep(t, sweeps, sweepChange, "the third change sweep")

	r.runs.mu.Lock()
	since := slices.Clone(r.runs.since)
	r.runs.mu.Unlock()
	start := t0.Add(-lookback - overlap)
	want := []time.Time{start, start, t1.Add(-overlap), t1.Add(-overlap)}
	if !slices.EqualFunc(since, want, time.Time.Equal) {
		t.Errorf("EndedSince asked from %v, want %v", since, want)
	}
	for _, run := range []ids.RunID{"R1", "R2", "R3"} {
		if n := r.transcripts.callsOf(run); n != 1 {
			t.Errorf("%s: %d transcript calls, want 1", run, n)
		}
		if d := r.mustDetail(tenantA, run); d.State != telemetry.StateFilled {
			t.Errorf("%s is %s, want filled", run, d.State)
		}
	}
}

// TestSweepConverges checks that the change of agent's runs that a backfill
// makes wakes a sweep which finds the run final and neither reads its
// transcript nor writes again.
func TestSweepConverges(t *testing.T) {
	r := newRig(t)
	r.runs.set(tenantA, noTotal("run-1", t0.Add(-time.Hour)))
	r.usage.setHook(func(ctx context.Context, _ *gorm.DB, _ ids.RunID) error {
		return changeseq.BumpAfterCommit(ctx, r.runs.Seq)
	})
	hook, sweeps := recordSweeps()
	r.start(hook)
	expectSweep(t, sweeps, sweepStartup, "the startup sweep")
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StateFilled {
		t.Fatalf("run-1 is %s after the startup sweep, want filled", d.State)
	}
	written := r.seq.ChangeSeq()

	expectSweep(t, sweeps, sweepChange, "the sweep the backfill's change wakes")
	if n := r.transcripts.callsOf("run-1"); n != 1 {
		t.Errorf("%d transcript calls, want 1", n)
	}
	if calls := r.usage.calls(); len(calls) != 1 {
		t.Errorf("%d backfill calls, want 1", len(calls))
	}
	if got := r.seq.ChangeSeq(); got != written {
		t.Errorf("change sequence %d after the second sweep, want %d: nothing written", got, written)
	}
}

// TestSweepErrorDoesNotEndLoop checks that a failing agent port is logged and
// that the next trigger still completes the run.
func TestSweepErrorDoesNotEndLoop(t *testing.T) {
	r := newRig(t)
	r.store(tenantA, "run-1", bash(1, "T1", "ls"))
	r.runs.set(tenantA, endedRun("run-1"))
	r.failRuns(errors.New("agent down"))
	hook, sweeps := recordSweeps()
	r.start(hook)
	expectSweep(t, sweeps, sweepStartup, "the startup sweep")
	if lines := r.logs.matching("telemetry completion sweep failed"); len(lines) == 0 {
		t.Error("the agent failure was not logged")
	}
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
		t.Fatalf("run-1 is %s while agent fails, want pending", d.State)
	}

	r.failRuns(nil)
	r.runs.Bump()
	expectSweep(t, sweeps, sweepChange, "the change sweep")
	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StateIntact {
		t.Errorf("run-1 is %s, want intact", d.State)
	}
}

// TestSweepCancelledByStopLogsNothing checks that a sweep whose ctx Stop
// cancels logs nothing at any level, wherever the cancellation meets it, and
// leaves the run it interrupts pending.
func TestSweepCancelledByStopLogsNothing(t *testing.T) {
	hold := func(hookOf func(*rig) *callHook, method string, fail bool) func(*testing.T, *rig) <-chan struct{} {
		return func(_ *testing.T, r *rig) <-chan struct{} {
			hook, entered := holdUntilCancelled(method, fail)
			hookOf(r).set(hook)
			return entered
		}
	}
	tenants := func(r *rig) *callHook { return &r.tenants.hook }
	agent := func(r *rig) *callHook { return &r.runs.hook }
	flush := func(r *rig) *callHook { return &r.flusher.call }
	transcript := func(r *rig) *callHook { return &r.transcripts.hook }
	apply := func(r *rig) *callHook { return &r.applier.hook }
	for _, tc := range []struct {
		name string
		// arm prepares the cancellation point and returns a channel closed
		// once the startup sweep has reached it.
		arm func(*testing.T, *rig) <-chan struct{}
		// pending is the run that must stay pending; run-1 when empty.
		pending ids.RunID
	}{
		{name: "listing the tenants", arm: hold(tenants, "List", true)},
		{name: "entering a tenant", arm: hold(tenants, "EnterRegistered", true)},
		{name: "reading the pending runs", arm: hold(tenants, "EnterRegistered", false)},
		{name: "asking agent for ended runs", arm: hold(agent, "EndedSince", true)},
		{name: "reading the runs' states", arm: hold(agent, "Infos", false)},
		{name: "flushing", arm: hold(flush, "Flush", true)},
		{name: "reading the transcript", arm: hold(transcript, "RunCommands", true)},
		{
			name: "a transcript found unreadable after the stop",
			arm: func(t *testing.T, r *rig) <-chan struct{} {
				r.transcripts.set("run-1", telemetry.TranscriptCommands{Unreadable: true, Reason: "gone"})
				return hold(transcript, "RunCommands", false)(t, r)
			},
		},
		{name: "writing", arm: hold(apply, "Apply", true)},
		{
			name: "between two runs",
			arm: func(t *testing.T, r *rig) <-chan struct{} {
				r.store(tenantA, "run-2", bash(1, "T1", "ls"))
				r.mark(tenantA, "run-2")
				r.runs.set(tenantA, endedRun("run-2"))
				return hold(apply, "Applied", false)(t, r)
			},
			pending: "run-2",
		},
		{name: "waiting for another completion of the run", arm: waitOnAnotherFlight},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.store(tenantA, "run-1", bash(1, "T1", "ls"))
			r.mark(tenantA, "run-1")
			r.runs.set(tenantA, endedRun("run-1"))
			entered := tc.arm(t, r)
			r.start(nil)
			receive(t, entered, "the startup sweep to reach the cancellation point")

			ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
			defer cancel()
			if err := r.c.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if lines := r.logs.completionLines(); len(lines) != 0 {
				t.Errorf("a sweep cancelled by Stop logged %q", lines)
			}
			pending := tc.pending
			if pending == "" {
				pending = "run-1"
			}
			if d := r.mustDetail(tenantA, pending); d.State != telemetry.StatePending {
				t.Errorf("%s is %s, want pending", pending, d.State)
			}
		})
	}
}

// waitOnAnotherFlight has a call outside the sweep hold the completion of
// run-1 in its transcript read, and returns a channel closed once the
// sweep's completion waits for that call. The call is released when the test
// ends.
func waitOnAnotherFlight(t *testing.T, r *rig) <-chan struct{} {
	started := make(chan ids.RunID, 1)
	gate := r.transcripts.gate("run-1", started)
	waiting := make(chan struct{})
	var once sync.Once
	r.c.flights.onWait = func(flightKey) { once.Do(func() { close(waiting) }) }
	done := async(func() { r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"}) })
	t.Cleanup(func() {
		close(gate)
		receive(t, done, "the other completion to return")
	})
	receive(t, started, "the other completion to read the transcript")
	return waiting
}

// TestSweepFailureLogsError checks that a sweep step that fails while the
// sweep's ctx is live is logged at Error level with its class.
func TestSweepFailureLogsError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*rig)
		msg   string
	}{
		{
			name:  "listing the tenants",
			setup: func(r *rig) { r.tenants.hook.set(failCall("List", errors.New("catalog down"))) },
			msg:   "could not list the tenants",
		},
		{
			name:  "entering a tenant",
			setup: func(r *rig) { r.tenants.hook.set(failCall("EnterRegistered", errors.New("tenant gone"))) },
			msg:   "could not enter a tenant",
		},
		{
			name:  "reading the pending runs",
			setup: func(r *rig) { failReads(r.t, r, "telemetry_runs", errors.New("read refused")) },
			msg:   "sweep failed",
		},
		{
			name:  "asking agent for ended runs",
			setup: func(r *rig) { r.runs.hook.set(failCall("EndedSince", errors.New("agent down"))) },
			msg:   "sweep failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			tc.setup(r)
			hook, sweeps := recordSweeps()
			r.start(hook)
			expectSweep(t, sweeps, sweepStartup, "the startup sweep")
			expectErrorLine(t, r, tc.msg, "error=failed")
		})
	}
}

// hostPath stands for the host path that the text of an error from speed, the
// database driver or agent can hold.
const hostPath = "/srv/deepflow/state/deepflow.db"

// TestLogsCarryErrorClassOnly checks that while the completion's loop runs, a
// failure of each of its steps is logged with its class, and that no log
// record carries the text of the error, which holds a path.
func TestLogsCarryErrorClassOnly(t *testing.T) {
	pathErr := fmt.Errorf("disk I/O error: open %s", hostPath)
	for _, tc := range []struct {
		name  string
		setup func(*rig)
		msg   string
		class string
	}{
		{
			name:  "listing the tenants",
			setup: func(r *rig) { r.tenants.hook.set(failCall("List", pathErr)) },
			msg:   "could not list the tenants",
		},
		{
			name:  "entering a tenant",
			setup: func(r *rig) { r.tenants.hook.set(failCall("EnterRegistered", pathErr)) },
			msg:   "could not enter a tenant",
		},
		{
			name:  "reading the pending runs",
			setup: func(r *rig) { failReads(r.t, r, "telemetry_runs", pathErr) },
			msg:   "sweep failed",
		},
		{
			name:  "asking agent for ended runs",
			setup: func(r *rig) { r.runs.hook.set(failCall("EndedSince", pathErr)) },
			msg:   "sweep failed",
		},
		{
			name:  "asking agent for the runs",
			setup: func(r *rig) { r.runs.hook.set(failCall("Infos", pathErr)) },
			msg:   "could not read agent's run records",
		},
		{
			name:  "reading the runs' states",
			setup: func(r *rig) { failReads(r.t, r, "telemetry_tool_usage", pathErr) },
			msg:   "could not read the runs' states",
		},
		{
			name:  "writing the completion",
			setup: func(r *rig) { r.applier.failAfter(pathErr) },
			msg:   "the run stays pending",
		},
		{
			name: "agent refusing the backfill",
			setup: func(r *rig) {
				r.usage.setHook(func(context.Context, *gorm.DB, ids.RunID) error {
					return fmt.Errorf("%w: %w", pathErr, telemetry.ErrNotBackfillable)
				})
			},
			msg:   "wrote back no usage",
			class: "not backfillable",
		},
		{
			name:  "waiting for agent's changes",
			setup: func(r *rig) { r.runs.hook.set(failCall("WaitChange", pathErr)) },
			msg:   "stopped waiting for agent's changes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.store(tenantA, "run-1", bash(1, "T1", "ls"))
			r.runs.set(tenantA, noTotal("run-1", t0.Add(-time.Hour)))
			tc.setup(r)
			hook, sweeps := recordSweeps()
			r.start(hook)
			expectSweep(t, sweeps, sweepStartup, "the startup sweep")
			ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
			defer cancel()
			if err := r.c.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}

			class := tc.class
			if class == "" {
				class = "failed"
			}
			want := fmt.Sprintf("error=%q", class)
			if !strings.Contains(class, " ") {
				want = "error=" + class
			}
			classed := false
			lines := r.logs.matching("")
			for _, l := range lines {
				if strings.Contains(l, hostPath) {
					t.Errorf("log record %q carries the error's text", l)
				}
				if strings.Contains(l, tc.msg) && strings.Contains(l, want) {
					classed = true
				}
			}
			if !classed {
				t.Errorf("no log record has %q with %s; logged %q", tc.msg, want, lines)
			}
		})
	}
}

// TestSweepSettlesNeverStartedRow checks that the pending row the startup
// marking created for a run then running, which later ended without its
// command ever starting, is made intact by a sweep without a transcript read
// or a backfill, and that the next sweep does not ask agent about it again.
func TestSweepSettlesNeverStartedRow(t *testing.T) {
	r := newRig(t)
	r.runs.set(tenantA, telemetry.RunInfo{Run: "run-never"})
	if err := r.c.Mark(r.plain()); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if ok, flag := r.flagged(tenantA, "run-never"); !ok || !flag {
		t.Fatalf("after Mark: row %v, flagged %v; want a flagged row", ok, flag)
	}
	r.runs.set(tenantA, telemetry.RunInfo{Run: "run-never", Ended: true, EndedAt: t0, NeverStarted: true})

	r.c.sweep(r.plain(), sweepTimer)

	if d := r.mustDetail(tenantA, "run-never"); d.State != telemetry.StateIntact {
		t.Errorf("state %s after the sweep, want intact", d.State)
	}
	if n := r.transcripts.callsOf("run-never"); n != 0 {
		t.Errorf("%d transcript calls, want none", n)
	}
	if calls := r.usage.calls(); len(calls) != 0 {
		t.Errorf("backfill calls %v, want none", calls)
	}

	var asked atomic.Int32
	r.runs.hook.set(func(_ context.Context, method string) error {
		if method == "Infos" {
			asked.Add(1)
		}
		return nil
	})
	r.c.sweep(r.plain(), sweepTimer)
	if n := asked.Load(); n != 0 {
		t.Errorf("the next sweep asked agent about runs %d times, want none", n)
	}
}
