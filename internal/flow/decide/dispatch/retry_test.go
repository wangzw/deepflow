package dispatch_test

import (
	"reflect"
	"slices"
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

// queued adds task T awaiting its units with the queue entries.
func queued(entries ...core.QueueEntry) coretest.Option {
	return coretest.WithTask(taskT, flow.TaskAwaitingUnits, func(tv *core.TaskView) {
		tv.Ledger.StatusSince = now.Add(-10 * time.Hour)
		tv.Queue = entries
	})
}

func entry(no int64, d time.Duration, units ...ids.ItemID) core.QueueEntry {
	return core.QueueEntry{No: no, Origin: flow.OriginUserMessage, Units: units, Since: now.Add(d)}
}

// TestRetryPicksFirstWaitingSession checks the order of the trial among
// units and tasks: a unit of high priority, or a task with an open queue
// entry about one, first, then the object whose oldest thing to hand over
// (for a task its oldest open queue entry) is the oldest, then the lowest
// identifier; a session held back by something other than the stop, or with
// an unfinished advancing action, does not wait, nor does a task whose queue
// holds only entries held back or taken.
func TestRetryPicksFirstWaitingSession(t *testing.T) {
	r := rules(t)
	stops1 := []core.DispatchStop{stop(flow.DispatchStopLoginExpired)}
	taskObj := core.ObjectRef{Kind: core.ObjectTask, ID: string(taskT)}
	heldBack := entry(1, -5*time.Hour)
	heldBack.HeldBack = &flow.HeldBack{Kind: flow.HeldBackUserPause}
	taken := entry(2, -4*time.Hour)
	taken.Taken = "run-0"
	for _, c := range []struct {
		name string
		opts []coretest.Option
		want core.ObjectRef
	}{
		{"high priority first", []coretest.Option{waiting(unitA, since(-3*time.Hour)), waiting(unitB, high, since(-time.Hour))}, unitObj(unitB)},
		{"oldest thing first", []coretest.Option{waiting(unitA, since(-time.Hour)), waiting(unitB, since(-2*time.Hour))}, unitObj(unitB)},
		{"oldest engineer item", []coretest.Option{
			waiting(unitA, since(-3*time.Hour), func(u *core.UnitView) {
				u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemUserMessage, Since: now.Add(-time.Minute)}}
			}),
			waiting(unitB, since(-time.Hour), func(u *core.UnitView) {
				u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemUserMessage, Since: now.Add(-2 * time.Hour)}}
			}),
		}, unitObj(unitB)},
		{"lowest identifier on a tie", []coretest.Option{waiting(unitB, since(-time.Hour)), waiting(unitA, since(-time.Hour))}, unitObj(unitA)},
		{"unfinished action does not wait", []coretest.Option{
			waiting(unitA, since(-3*time.Hour), func(u *core.UnitView) {
				u.Flow.Advancing = &core.ActionRef{Kind: core.ActionStartEngineer, Key: "k", Object: unitObj(unitA)}
			}),
			waiting(unitB, since(-time.Hour)),
		}, unitObj(unitB)},
		{"other project's unit is no candidate", []coretest.Option{waiting(unitA, since(-3*time.Hour), coretest.OfProject("0190a0b2-0000-7000-8000-000000000e99")), waiting(unitB)}, unitObj(unitB)},
		{"task's oldest queue entry first", []coretest.Option{waiting(unitA, since(-time.Hour)), queued(entry(1, -2*time.Hour))}, taskObj},
		{"unit's older thing before the task", []coretest.Option{waiting(unitA, since(-3*time.Hour)), queued(entry(1, -2*time.Hour))}, unitObj(unitA)},
		{"task with an entry about a high-priority unit first", []coretest.Option{
			coretest.WithUnit(unitA, flow.UnitImplementing, high), waiting(unitB, since(-3*time.Hour)), queued(entry(1, -time.Hour, unitA)),
		}, taskObj},
		{"held back and taken entries do not count", []coretest.Option{
			waiting(unitB, since(-time.Hour)), queued(heldBack, taken, entry(3, -30*time.Minute)),
		}, unitObj(unitB)},
		{"task with no open entry does not wait", []coretest.Option{waiting(unitB, since(-time.Hour)), queued(heldBack, taken)}, unitObj(unitB)},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := run(t, r, retryName, snapshot(stops1, c.opts...), timerInput(flow.DispatchStopLoginExpired), projObj)
			got := trialOf(t, p, flow.DispatchStopLoginExpired)
			if got == nil || *got != c.want {
				t.Fatalf("trial = %v, want %s %s", got, c.want.Kind, c.want.ID)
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
// and picks again when it lapsed; a failure of the trial clears it, and the
// next time dispatches a trial afresh instead of lifting.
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
		next := afterStops(s, failed)
		next.Now = now.Add(step)
		p := run(t, r, retryName, next, timerInput(flow.DispatchStopLoginExpired), projObj)
		if lifted(p) {
			t.Fatalf("the retry after a failure lifted the reason: %+v", p.Flow)
		}
		d := stops(p)
		if len(d) != 1 || d[0].Stop.Trial == nil || *d[0].Stop.Trial != a || d[0].Stop.TrialAt == nil || !d[0].Stop.TrialAt.Equal(next.Now) ||
			!d[0].Stop.RetryAt.Equal(next.Now.Add(step)) {
			t.Errorf("the next retry's stop writes = %+v, want %s dispatched afresh", d, unitA)
		}
	})
}

// afterStops returns a copy of s with the stop writes among w applied, as
// the store applies them: an ended stop goes, another replaces the stop of
// its reason or joins the stops.
func afterStops(s *core.Snapshot, w []core.FlowWrite) *core.Snapshot {
	out := *s
	out.ProjectView.DispatchStops = slices.Clone(s.ProjectView.DispatchStops)
	for _, d := range stopWrites(w) {
		out.ProjectView.DispatchStops = slices.DeleteFunc(out.ProjectView.DispatchStops, func(x core.DispatchStop) bool { return x.Reason == d.Stop.Reason })
		if d.End == nil {
			out.ProjectView.DispatchStops = append(out.ProjectView.DispatchStops, d.Stop)
		}
	}
	return &out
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
// stop: a login that expired and the sandbox backend stop dispatch, a
// failure arms the login again, the retries dispatch unit A for the login
// and unit B for the backend, B's start lifts the backend and A's run's end
// the login. Only the stop, its stall record and its timer are written, a
// start other than a trial's is held back while a reason is left, and once
// the last reason is lifted the next step of every object equals that of a
// snapshot that never stopped.
func TestReasonsCoexist(t *testing.T) {
	r := rules(t)
	a, b, c := unitObj(unitA), unitObj(unitB), unitObj(unitC)
	objects := []core.ObjectRef{a, b, c}
	opts := []coretest.Option{waiting(unitA, since(-3*time.Hour)), waiting(unitB, since(-2*time.Hour)), waiting(unitC, since(-time.Hour))}
	never := snapshot(nil, opts...)
	s := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired), stop(flow.DispatchStopSandboxBackend)}, opts...)
	for _, o := range objects {
		if n, _, _ := r.NextStep(s, o); n.Action != nil {
			t.Errorf("a start of %s passed while stopped: %+v", o.ID, n)
		}
	}
	var all []core.FlowWrite
	apply := func(w []core.FlowWrite) {
		all = append(all, w...)
		s = afterStops(s, w)
	}
	apply(dispatch.Fail(s, a, flow.DispatchStopLoginExpired, time.Time{}, "c"))
	apply(run(t, r, retryName, s, timerInput(flow.DispatchStopLoginExpired), projObj).Flow)
	apply(run(t, r, retryName, s, timerInput(flow.DispatchStopSandboxBackend), projObj).Flow)
	for _, want := range []struct {
		reason flow.DispatchStopReason
		trial  core.ObjectRef
	}{{flow.DispatchStopLoginExpired, a}, {flow.DispatchStopSandboxBackend, b}} {
		i := slices.IndexFunc(s.ProjectView.DispatchStops, func(d core.DispatchStop) bool { return d.Reason == want.reason })
		if i < 0 || s.ProjectView.DispatchStops[i].Trial == nil || *s.ProjectView.DispatchStops[i].Trial != want.trial {
			t.Fatalf("stops after the retries = %+v, want %s dispatching %s", s.ProjectView.DispatchStops, want.reason, want.trial.ID)
		}
	}
	apply(dispatch.Succeeded(s, b, true))
	if len(s.ProjectView.DispatchStops) != 1 || s.ProjectView.DispatchStops[0].Reason != flow.DispatchStopLoginExpired {
		t.Fatalf("stops after B started = %+v", s.ProjectView.DispatchStops)
	}
	if n, _, _ := r.NextStep(s, c); n.Action != nil {
		t.Errorf("a start passed with a reason left: %+v", n)
	}
	apply(dispatch.Succeeded(s, a, false))
	if len(s.ProjectView.DispatchStops) != 0 {
		t.Fatalf("stops after A's run ended = %+v", s.ProjectView.DispatchStops)
	}
	for _, w := range all {
		switch w.(type) {
		case core.DispatchStopWrite, core.StallWrite, core.TimerWrite:
		default:
			t.Errorf("write of %T touches more than the stop", w)
		}
	}
	for _, o := range objects {
		want, wok, werr := r.NextStep(never, o)
		got, ok, err := r.NextStep(s, o)
		if err != nil || werr != nil || !ok || !wok || got.Action == nil || !reflect.DeepEqual(got, want) {
			t.Errorf("next step of %s after the last lift: %+v, %v, %v; never stopped: %+v, %v, %v", o.ID, got, ok, err, want, wok, werr)
		}
	}
}
