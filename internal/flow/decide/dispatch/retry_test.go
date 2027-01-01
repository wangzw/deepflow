package dispatch_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const retryName core.TableInput = "停止派发之后再试"

func waiting(id ids.ItemID, edits ...coretest.UnitEdit) coretest.Option {
	return coretest.WithUnit(id, flow.UnitAwaitingStart, edits...)
}

func since(d time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.StatusSince = now.Add(d) }
}

func high(u *core.UnitView) { u.Ledger.Priority = port.PriorityHigh }

func trialOf(t *testing.T, p core.Plan, reason flow.DispatchStopReason) *core.ObjectRef {
	t.Helper()
	for _, d := range stops(p) {
		if d.Stop.Reason == reason {
			if d.End != nil {
				t.Fatalf("stop %s ended, want a trial", reason)
			}
			return d.Stop.Trial
		}
	}
	t.Fatalf("no stop write for %s in %+v", reason, p.Flow)
	return nil
}

func lifted(p core.Plan) bool {
	d := stops(p)
	return len(d) == 1 && d[0].End != nil && len(stalls(p.Flow)) == 1 && stalls(p.Flow)[0].Cleared &&
		len(timers(p.Flow)) == 1 && timers(p.Flow)[0].Cancelled
}

// TestRetryPicksFirstWaitingSession checks the order of the trial: a unit of
// high priority first, then the oldest thing to hand over, then the lowest
// identifier; a session held back by something other than the stop, or with
// an unfinished advancing action, does not wait.
func TestRetryPicksFirstWaitingSession(t *testing.T) {
	r := rules(t)
	stops1 := []core.DispatchStop{stop(flow.DispatchStopLoginExpired)}
	for _, c := range []struct {
		name string
		opts []coretest.Option
		want ids.ItemID
	}{
		{"high priority first", []coretest.Option{waiting(unitA, since(-3*time.Hour)), waiting(unitB, high, since(-time.Hour))}, unitB},
		{"oldest thing first", []coretest.Option{waiting(unitA, since(-time.Hour)), waiting(unitB, since(-2*time.Hour))}, unitB},
		{"oldest engineer item", []coretest.Option{
			waiting(unitA, since(-3*time.Hour), func(u *core.UnitView) {
				u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemUserMessage, Since: now.Add(-time.Minute)}}
			}),
			waiting(unitB, since(-time.Hour), func(u *core.UnitView) {
				u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemUserMessage, Since: now.Add(-2 * time.Hour)}}
			}),
		}, unitB},
		{"lowest identifier on a tie", []coretest.Option{waiting(unitB, since(-time.Hour)), waiting(unitA, since(-time.Hour))}, unitA},
		{"unfinished action does not wait", []coretest.Option{
			waiting(unitA, since(-3*time.Hour), func(u *core.UnitView) {
				u.Flow.Advancing = &core.ActionRef{Kind: core.ActionStartEngineer, Key: "k", Object: unitObj(unitA)}
			}),
			waiting(unitB, since(-time.Hour)),
		}, unitB},
		{"other project's unit is no candidate", []coretest.Option{waiting(unitA, since(-3*time.Hour), coretest.OfProject("0190a0b2-0000-7000-8000-000000000e99")), waiting(unitB)}, unitB},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := run(t, r, retryName, snapshot(stops1, c.opts...), timerInput(flow.DispatchStopLoginExpired), projObj)
			got := trialOf(t, p, flow.DispatchStopLoginExpired)
			if got == nil || *got != unitObj(c.want) {
				t.Fatalf("trial = %v, want %s", got, c.want)
			}
			d := stops(p)[0].Stop
			if d.TrialAt == nil || !d.TrialAt.Equal(now) || !d.RetryAt.Equal(now.Add(step)) {
				t.Errorf("stop = %+v", d)
			}
			if tm := timers(p.Flow); len(tm) != 1 || !tm[0].At.Equal(now.Add(step)) {
				t.Errorf("timers = %+v", tm)
			}
		})
	}
	t.Run("two reasons pick different sessions", func(t *testing.T) {
		two := []core.DispatchStop{stop(flow.DispatchStopLoginExpired, withTrial(unitObj(unitA))), stop(flow.DispatchStopUsageLimit)}
		s := snapshot(two, waiting(unitA, since(-3*time.Hour)), waiting(unitB, since(-time.Hour)))
		got := trialOf(t, run(t, r, retryName, s, timerInput(flow.DispatchStopUsageLimit), projObj), flow.DispatchStopUsageLimit)
		if got == nil || *got != unitObj(unitB) {
			t.Errorf("trial = %v, want %s", got, unitB)
		}
	})
}

// TestRetryWithoutWaitingSessionLifts checks that a retry finding no waiting
// session lifts the reason with its stall record and timer.
func TestRetryWithoutWaitingSessionLifts(t *testing.T) {
	r := rules(t)
	s := snapshot([]core.DispatchStop{stop(flow.DispatchStopUsageLimit)})
	if p := run(t, r, retryName, s, timerInput(flow.DispatchStopUsageLimit), projObj); !lifted(p) {
		t.Errorf("plan = %+v", p.Flow)
	}
	if p := run(t, r, retryName, s, timerInput(flow.DispatchStopLoginExpired), projObj); p.Verdict != core.VerdictDiscard {
		t.Errorf("timer of a reason that is not in force: verdict %s", p.Verdict)
	}
}

// TestRetryPostponedByTokenAndPause checks that while the platform token is
// invalid or the user has paused the project nothing is dispatched and the
// retry time moves on one interval.
func TestRetryPostponedByTokenAndPause(t *testing.T) {
	r := rules(t)
	login := stop(flow.DispatchStopLoginExpired)
	token := stop(flow.DispatchStopPlatformToken, func(d *core.DispatchStop) { d.RetryAt = nil })
	pause := func(p *core.ProjectView) { p.PausedSince = &now }
	for _, c := range []struct {
		name string
		s    *core.Snapshot
	}{
		{"token invalid", snapshot([]core.DispatchStop{login, token}, waiting(unitA))},
		{"paused", snapshot([]core.DispatchStop{login}, waiting(unitA), coretest.WithProjectView(pause))},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := run(t, r, retryName, c.s, timerInput(flow.DispatchStopLoginExpired), projObj)
			d := stops(p)
			if len(d) != 1 || d[0].End != nil || d[0].Stop.Trial != nil || !d[0].Stop.RetryAt.Equal(now.Add(step)) {
				t.Errorf("stop writes = %+v", d)
			}
			if tm := timers(p.Flow); len(tm) != 1 || !tm[0].At.Equal(now.Add(step)) {
				t.Errorf("timers = %+v", tm)
			}
		})
	}
}

// TestTrialLifecycle checks the trial from dispatch to its end: a trial that
// has not failed lifts the reason at the next time; a sandbox backend needs
// the trial confirmed started, keeps the stop while it is still in flight
// and picks again when it lapsed.
func TestTrialLifecycle(t *testing.T) {
	r := rules(t)
	a := unitObj(unitA)
	advancingA := func(u *core.UnitView) {
		u.Flow.Advancing = &core.ActionRef{Kind: core.ActionStartEngineer, Key: "k", Object: a}
	}
	t.Run("login trial without failure lifts", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired, withTrial(a))}, waiting(unitB))
		if p := run(t, r, retryName, s, timerInput(flow.DispatchStopLoginExpired), projObj); !lifted(p) {
			t.Errorf("plan = %+v", p.Flow)
		}
	})
	t.Run("backend trial in flight keeps the stop", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(a))}, waiting(unitA, advancingA), waiting(unitB))
		p := run(t, r, retryName, s, timerInput(flow.DispatchStopSandboxBackend), projObj)
		d := stops(p)
		if len(d) != 1 || d[0].End != nil || d[0].Stop.Trial == nil || *d[0].Stop.Trial != a || !d[0].Stop.RetryAt.Equal(now.Add(step)) {
			t.Errorf("stop writes = %+v", d)
		}
	})
	t.Run("backend trial running lifts", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(a))}, waiting(unitA),
			coretest.WithSession("session-1", port.SessionKindEngineer, a),
			coretest.WithSessionRun("session-1", "run-1"))
		if p := run(t, r, retryName, s, timerInput(flow.DispatchStopSandboxBackend), projObj); !lifted(p) {
			t.Errorf("plan = %+v", p.Flow)
		}
	})
	t.Run("backend trial lapsed picks again", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(a))}, waiting(unitA), waiting(unitB))
		got := trialOf(t, run(t, r, retryName, s, timerInput(flow.DispatchStopSandboxBackend), projObj), flow.DispatchStopSandboxBackend)
		if got == nil || *got != a {
			t.Errorf("trial = %v, want the lapsed %s dispatched again, first in order", got, unitA)
		}
	})
	t.Run("the same failure arms again and the next time picks afresh", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired, withTrial(a))}, waiting(unitA), waiting(unitB))
		failed := dispatch.Fail(s, a, flow.DispatchStopLoginExpired, time.Time{}, "c")
		if d := stopWrites(failed); len(d) != 1 || d[0].Stop.Trial != nil {
			t.Fatalf("failure = %+v", d)
		}
	})
}

// TestRetryNow checks that the retry control dispatches one waiting session
// per reason at once, skips the platform token, and lifts a reason when
// nothing waits.
func TestRetryNow(t *testing.T) {
	r := rules(t)
	two := []core.DispatchStop{
		stop(flow.DispatchStopPlatformToken, func(d *core.DispatchStop) { d.RetryAt = nil }),
		stop(flow.DispatchStopLoginExpired), stop(flow.DispatchStopUsageLimit),
	}
	w, err := dispatch.RetryNow(r, snapshot(two, waiting(unitA, since(-2*time.Hour)), waiting(unitB, since(-time.Hour))))
	if err != nil {
		t.Fatal(err)
	}
	d := stopWrites(w)
	if len(d) != 2 || d[0].Stop.Reason != flow.DispatchStopLoginExpired || *d[0].Stop.Trial != unitObj(unitA) ||
		d[1].Stop.Reason != flow.DispatchStopUsageLimit || *d[1].Stop.Trial != unitObj(unitB) {
		t.Errorf("stop writes = %+v", d)
	}
	w, err = dispatch.RetryNow(r, snapshot(two[:2]))
	if err != nil || len(stopWrites(w)) != 1 || stopWrites(w)[0].End == nil {
		t.Errorf("nothing waiting: %+v, %v", w, err)
	}
}

// TestReasonsCoexist checks property 18 of design-flow for the writes of a
// stop: only the stop, its stall record and its timer are written, and once
// the last reason is lifted the next step equals that of a snapshot that
// never stopped.
func TestReasonsCoexist(t *testing.T) {
	r := rules(t)
	opts := []coretest.Option{waiting(unitA), waiting(unitB)}
	never := snapshot(nil, opts...)
	want, ok, err := r.NextStep(never, unitObj(unitA))
	if err != nil || !ok || want.Action == nil {
		t.Fatalf("next step of a free project: %+v, %v, %v", want, ok, err)
	}
	both := []core.DispatchStop{stop(flow.DispatchStopLoginExpired), stop(flow.DispatchStopSandboxBackend)}
	held := snapshot(both, opts...)
	if n, _, _ := r.NextStep(held, unitObj(unitA)); n.Action != nil {
		t.Errorf("a start passed while stopped: %+v", n)
	}
	var all []core.FlowWrite
	all = append(all, dispatch.Fail(held, unitObj(unitA), flow.DispatchStopLoginExpired, time.Time{}, "c")...)
	for _, s := range both {
		all = append(all, dispatch.Succeeded(snapshot([]core.DispatchStop{withTrialOf(s, unitObj(unitA))}), unitObj(unitA), false)...)
	}
	for _, w := range all {
		switch w.(type) {
		case core.DispatchStopWrite, core.StallWrite, core.TimerWrite:
		default:
			t.Errorf("write of %T touches more than the stop", w)
		}
	}
	// One reason lifts, the other stays: still stopped.
	one := snapshot(both[1:], opts...)
	if n, _, _ := r.NextStep(one, unitObj(unitA)); n.Action != nil {
		t.Errorf("a start passed with a reason left: %+v", n)
	}
	got, ok, err := r.NextStep(snapshot(nil, opts...), unitObj(unitA))
	if err != nil || !ok || got.Action == nil || got.Action.Kind != want.Action.Kind || got.Row != want.Row {
		t.Errorf("after the last lift: %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

func withTrialOf(d core.DispatchStop, o core.ObjectRef) core.DispatchStop {
	d.Trial, d.TrialAt = &o, &now
	return d
}
