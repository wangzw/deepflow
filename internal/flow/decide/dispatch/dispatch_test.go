package dispatch_test

import (
	"encoding/json"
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

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
	unitA   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	unitB   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e03"
	unitC   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e04"
	taskT   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e05"
	step                  = 15 * time.Minute
)

var (
	now     = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	projObj = core.ObjectRef{Kind: core.ObjectProject}
)

func unitObj(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

func ptr[T any](v T) *T { return &v }

func stop(reason flow.DispatchStopReason, edit ...func(*core.DispatchStop)) core.DispatchStop {
	d := core.DispatchStop{Reason: reason, Since: now.Add(-time.Hour), RetryAt: ptr(now)}
	for _, e := range edit {
		e(&d)
	}
	return d
}

func withTrial(o core.ObjectRef) func(*core.DispatchStop) {
	return func(d *core.DispatchStop) { d.Trial, d.TrialAt = &o, ptr(now.Add(-step)) }
}

func snapshot(stops []core.DispatchStop, opts ...coretest.Option) *core.Snapshot {
	setup := func(p *core.ProjectView) {
		p.Policy.DispatchRetry = step
		p.DispatchStops = stops
	}
	return coretest.NewSnapshot(project, now, append([]coretest.Option{coretest.WithProjectView(setup)}, opts...)...)
}

// rules holds one start row for units awaiting their start, one for tasks
// awaiting their units that starts the architect while the queue holds an
// entry neither held back nor taken, and a precondition that asks
// core.DispatchAllows and refuses an object that has an unfinished advancing
// action.
func rules(t *testing.T) *core.Rules {
	t.Helper()
	var r core.Rules
	const row = "design-flow#单元的下一步|待开工/条件齐备"
	must(t, r.UnitNext.Add(flow.UnitAwaitingStart, 1, row, func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		a := core.Action{Kind: core.ActionStartEngineer, Project: s.Project, Object: o, Key: s.NextAdvanceKey(core.ActionStartEngineer, o)}
		return core.Next{Object: o, Action: &a, Row: row}, true
	}))
	const taskRow = "design-flow#任务的下一步|等单元/队列里有事"
	must(t, r.TaskNext.Add(flow.TaskAwaitingUnits, 1, taskRow, func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		open := func(e core.QueueEntry) bool { return e.HeldBack == nil && e.Taken == "" }
		if tv := s.Tasks[ids.ItemID(o.ID)]; tv == nil || !slices.ContainsFunc(tv.Queue, open) {
			return core.Next{Object: o, Row: taskRow}, true
		}
		a := core.Action{Kind: core.ActionStartArchitect, Project: s.Project, Object: o, Key: s.NextAdvanceKey(core.ActionStartArchitect, o)}
		return core.Next{Object: o, Action: &a, Row: taskRow}, true
	}))
	must(t, r.SetPrecondition(func(s *core.Snapshot, o core.ObjectRef, k core.ActionKind) bool {
		if u := s.Units[ids.ItemID(o.ID)]; u != nil && u.Flow.Advancing != nil {
			return false
		}
		return dispatch.Allows(s, o, k)
	}))
	must(t, dispatch.Register(&r))
	return &r
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func input(kind core.InputKind, p core.Payload) core.Input {
	return core.Input{Kind: kind, Identity: p.Identity(), Project: project, At: now, Payload: p}
}

func timerInput(reason flow.DispatchStopReason) core.Input {
	payload, _ := json.Marshal(string(reason))
	return input(core.InputTimerDispatchRetry, core.TimerInput{Key: "dispatch-retry/" + string(reason), Object: projObj, Due: now, Payload: payload})
}

func run(t *testing.T, r *core.Rules, name core.TableInput, s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	t.Helper()
	e, ok := r.Other.Lookup(name)
	if !ok {
		t.Fatalf("no rule for %s", name)
	}
	p := e.Rule(s, in, o)
	if err := p.Validate(); err != nil {
		t.Fatalf("plan of %s: %v", name, err)
	}
	return p
}

func stops(p core.Plan) (out []core.DispatchStopWrite) {
	for _, w := range p.Flow {
		if d, ok := w.(core.DispatchStopWrite); ok {
			out = append(out, d)
		}
	}
	return out
}

func timers(w []core.FlowWrite) (out []core.TimerWrite) {
	for _, x := range w {
		if d, ok := x.(core.TimerWrite); ok {
			out = append(out, d)
		}
	}
	return out
}

func stalls(w []core.FlowWrite) (out []core.StallWrite) {
	for _, x := range w {
		if d, ok := x.(core.StallWrite); ok {
			out = append(out, d)
		}
	}
	return out
}

func stopWrites(w []core.FlowWrite) (out []core.DispatchStopWrite) {
	return stops(core.Plan{Flow: w})
}

func externalInput(kind port.ExternalChangeKind) core.Input {
	in := core.InputExternalTokenInvalid
	if kind == port.ExternalChangeKindTokenRestored {
		in = core.InputExternalTokenRestored
	}
	return input(in, core.ExternalInput{Change: port.ExternalChange{Number: 1, Project: project, Kind: kind, At: now}})
}

// TestTokenInvalidAndRestored checks that the platform token failing starts
// a stop with its stall record and no retry time, a repeat changes nothing,
// and the recovery ends it and clears the record; a recovery with no stop is
// discarded.
func TestTokenInvalidAndRestored(t *testing.T) {
	r := rules(t)
	p := run(t, r, "平台的令牌失效", snapshot(nil), externalInput(port.ExternalChangeKindTokenInvalid), projObj)
	if p.Verdict != core.VerdictApply || len(stops(p)) != 1 {
		t.Fatalf("plan = %+v", p)
	}
	d := stops(p)[0]
	if d.Stop.Reason != flow.DispatchStopPlatformToken || d.Stop.RetryAt != nil || d.End != nil || !d.Stop.Since.Equal(now) {
		t.Errorf("stop write = %+v", d)
	}
	if st := stalls(p.Flow); len(st) != 1 || st[0].Cleared || !st[0].StopsDispatch || st[0].Reason != flow.DispatchStopPlatformToken {
		t.Errorf("stall writes = %+v", st)
	}
	if len(timers(p.Flow)) != 0 {
		t.Errorf("the token stop waits for a report, not a timer: %+v", timers(p.Flow))
	}
	open := snapshot([]core.DispatchStop{stop(flow.DispatchStopPlatformToken, func(d *core.DispatchStop) { d.RetryAt = nil })})
	if again := run(t, r, "平台的令牌失效", open, externalInput(port.ExternalChangeKindTokenInvalid), projObj); again.Verdict != core.VerdictDiscard {
		t.Errorf("repeated failure verdict = %s", again.Verdict)
	}
	p = run(t, r, "平台的令牌恢复", open, externalInput(port.ExternalChangeKindTokenRestored), projObj)
	if d := stops(p); len(d) != 1 || d[0].End == nil || !d[0].End.Equal(now) {
		t.Errorf("restore stop writes = %+v", d)
	}
	if st := stalls(p.Flow); len(st) != 1 || !st[0].Cleared {
		t.Errorf("restore stall writes = %+v", st)
	}
	if p := run(t, r, "平台的令牌恢复", snapshot(nil), externalInput(port.ExternalChangeKindTokenRestored), projObj); p.Verdict != core.VerdictDiscard {
		t.Errorf("restore without a stop verdict = %s", p.Verdict)
	}
}

// TestFailStartsAndExtends checks the retry time of each reason, the timer
// that carries the reason, and that on an open stop only a failure of the
// trial, or any failure while no trial is out, arms the timer again.
func TestFailStartsAndExtends(t *testing.T) {
	reset := now.Add(3 * time.Hour)
	for _, c := range []struct {
		name     string
		reason   flow.DispatchStopReason
		resetAt  time.Time
		due      time.Time
		hasReset bool
	}{
		{"login expired", flow.DispatchStopLoginExpired, time.Time{}, now.Add(step), false},
		{"usage limit without reset", flow.DispatchStopUsageLimit, time.Time{}, now.Add(step), false},
		{"usage limit with reset", flow.DispatchStopUsageLimit, reset, reset, true},
		{"reset already past", flow.DispatchStopUsageLimit, now.Add(-time.Minute), now.Add(step), true},
		{"sandbox backend", flow.DispatchStopSandboxBackend, time.Time{}, now.Add(step), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := dispatch.Fail(snapshot(nil), unitObj(unitA), c.reason, c.resetAt, "class")
			d := stopWrites(w)
			if len(d) != 1 || d[0].Stop.Reason != c.reason || d[0].Stop.RetryAt == nil || !d[0].Stop.RetryAt.Equal(c.due) {
				t.Fatalf("stop writes = %+v, want retry at %v", d, c.due)
			}
			if (d[0].Stop.ResetAt != nil) != c.hasReset || d[0].Stop.Detail != "class" || d[0].Stop.Trial != nil {
				t.Errorf("stop = %+v", d[0].Stop)
			}
			tm := timers(w)
			if len(tm) != 1 || !tm[0].At.Equal(c.due) || tm[0].Kind != core.InputTimerDispatchRetry || tm[0].Cancelled {
				t.Errorf("timer writes = %+v", tm)
			}
			var got string
			if json.Unmarshal(tm[0].Payload, &got) != nil || got != string(c.reason) {
				t.Errorf("timer payload = %s", tm[0].Payload)
			}
			if st := stalls(w); len(st) != 1 || st[0].Reason != c.reason || !st[0].StopsDispatch {
				t.Errorf("stall writes = %+v", st)
			}
		})
	}

	t.Run("failure of the trial arms again and clears it", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired, withTrial(unitObj(unitA)))})
		w := dispatch.Fail(s, unitObj(unitA), flow.DispatchStopLoginExpired, time.Time{}, "class")
		d := stopWrites(w)
		if len(d) != 1 || d[0].Stop.Trial != nil || d[0].Stop.TrialAt != nil || !d[0].Stop.RetryAt.Equal(now.Add(step)) || d[0].End != nil {
			t.Errorf("stop writes = %+v", d)
		}
		if len(timers(w)) != 1 || len(stalls(w)) != 0 {
			t.Errorf("writes = %+v", w)
		}
	})
	t.Run("failure of a script step while a trial is out changes nothing", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(unitObj(unitA)))})
		if w := dispatch.Fail(s, projObj, flow.DispatchStopSandboxBackend, time.Time{}, "class"); len(w) != 0 {
			t.Errorf("writes = %+v", w)
		}
	})
	t.Run("failure with no trial out arms again", func(t *testing.T) {
		s := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend)})
		w := dispatch.Fail(s, projObj, flow.DispatchStopSandboxBackend, time.Time{}, "class")
		if d := stopWrites(w); len(d) != 1 || !d[0].Stop.Since.Equal(now.Add(-time.Hour)) || !d[0].Stop.RetryAt.Equal(now.Add(step)) {
			t.Errorf("stop writes = %+v", d)
		}
	})
}

func runOutcome(kind port.OutcomeKind, resetAt time.Time) core.Input {
	return input(core.InputRunOutcome, core.RunInput{Run: "run-1", Session: "session-1", Outcome: port.Outcome{Kind: kind, ResetAt: resetAt}})
}

// TestLoginAndLimitRule checks that a run that failed for its login or a
// rate limit stops dispatch for the right reason, and that an engineer's
// unfinished work is recorded once.
func TestLoginAndLimitRule(t *testing.T) {
	r := rules(t)
	reset := now.Add(2 * time.Hour)
	engineer := coretest.WithSession("session-1", port.SessionKindEngineer, unitObj(unitA))
	s := snapshot(nil, coretest.WithUnit(unitA, flow.UnitImplementing), engineer)
	p := run(t, r, "因登录过期、限流或额度用完而失败", s, runOutcome(port.OutcomeRateLimited, reset), unitObj(unitA))
	d := stops(p)
	if len(d) != 1 || d[0].Stop.Reason != flow.DispatchStopUsageLimit || !d[0].Stop.RetryAt.Equal(reset) {
		t.Fatalf("stop writes = %+v", d)
	}
	var items []core.EngineerItemWrite
	for _, w := range p.Flow {
		if i, ok := w.(core.EngineerItemWrite); ok {
			items = append(items, i)
		}
	}
	if len(items) != 1 || items[0].Item.Kind != flow.EngineerItemWorkUnfinished || items[0].Unit != unitA {
		t.Errorf("engineer items = %+v", items)
	}
	p = run(t, r, "因登录过期、限流或额度用完而失败", s, runOutcome(port.OutcomeLoginExpired, time.Time{}), unitObj(unitA))
	if d := stops(p); len(d) != 1 || d[0].Stop.Reason != flow.DispatchStopLoginExpired {
		t.Errorf("login stop writes = %+v", d)
	}
	recorded := snapshot(nil, coretest.WithUnit(unitA, flow.UnitImplementing, func(u *core.UnitView) {
		u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemWorkUnfinished, Since: now}}
	}), engineer)
	p = run(t, r, "因登录过期、限流或额度用完而失败", recorded, runOutcome(port.OutcomeLoginExpired, time.Time{}), unitObj(unitA))
	if len(p.Flow) != len(stops(p))+len(timers(p.Flow))+len(stalls(p.Flow)) {
		t.Errorf("an item was recorded twice: %+v", p.Flow)
	}
	review := coretest.WithSession("session-1", port.SessionKindReviewer, unitObj(unitA))
	p = run(t, r, "因登录过期、限流或额度用完而失败", snapshot(nil, coretest.WithUnit(unitA, flow.UnitInReview), review), runOutcome(port.OutcomeLoginExpired, time.Time{}), unitObj(unitA))
	if len(p.Flow) != len(stops(p))+len(timers(p.Flow))+len(stalls(p.Flow)) {
		t.Errorf("a review session got an engineer item: %+v", p.Flow)
	}
}

func backendResult(status core.ActionStatus) core.Input {
	a := core.ActionRef{Kind: core.ActionStartEngineer, Key: "k-1", Object: unitObj(unitA)}
	return input(core.InputActionResult, core.ActionResultInput{Action: a, Try: 1, Outcome: core.ActionOutcome{Status: status, Detail: "backend", Cause: "sandbox-backend"}})
}

// TestBackendRule checks that an action that did not execute because the
// backend was unreachable stops dispatch, and that an unknown start of the
// trial leaves the trial out.
func TestBackendRule(t *testing.T) {
	r := rules(t)
	p := run(t, r, "因沙箱后端连不上而没有执行的动作", snapshot(nil), backendResult(core.StatusSandboxBackendUnreachable), unitObj(unitA))
	if d := stops(p); len(d) != 1 || d[0].Stop.Reason != flow.DispatchStopSandboxBackend || d[0].Stop.Detail != "backend" {
		t.Fatalf("stop writes = %+v", d)
	}
	trial := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(unitObj(unitA)))})
	if unknown := run(t, r, "因沙箱后端连不上而没有执行的动作", trial, backendResult(core.StatusStartUnknown), unitObj(unitA)); len(unknown.Flow) != 0 {
		t.Errorf("start-unknown of the trial wrote %+v", unknown.Flow)
	}
	p = run(t, r, "因沙箱后端连不上而没有执行的动作", trial, backendResult(core.StatusSandboxBackendUnreachable), unitObj(unitA))
	if d := stops(p); len(d) != 1 || d[0].Stop.Trial != nil {
		t.Errorf("unreachable trial stop writes = %+v", d)
	}
}

func runNotStarted(reason port.NotStartedReason) core.Input {
	return input(core.InputRunOutcome, core.RunInput{Run: "run-1", Session: "session-1", Outcome: port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: reason}})
}

// TestBackendRunNotStarted checks that a run that did not start because the
// sandbox backend was unreachable, which the router sends to the backend
// input (the later end of a start whose result was unknown), stops dispatch
// like an action result does and arms the trial's retry again, where any
// other run outcome there is a defect.
func TestBackendRunNotStarted(t *testing.T) {
	r := rules(t)
	const name = "因沙箱后端连不上而没有执行的动作"
	in := runNotStarted(port.NotStartedBackendUnreachable)
	p := run(t, r, name, snapshot(nil), in, unitObj(unitA))
	if p.Verdict != core.VerdictApply {
		t.Fatalf("verdict = %s, stall = %+v", p.Verdict, p.Stall)
	}
	if d := stops(p); len(d) != 1 || d[0].Stop.Reason != flow.DispatchStopSandboxBackend || d[0].End != nil ||
		d[0].Stop.Detail != string(port.NotStartedBackendUnreachable) || !d[0].Stop.RetryAt.Equal(now.Add(step)) {
		t.Errorf("stop writes = %+v", d)
	}
	if st := stalls(p.Flow); len(st) != 1 || st[0].Cleared || !st[0].StopsDispatch || st[0].Reason != flow.DispatchStopSandboxBackend {
		t.Errorf("stall writes = %+v", st)
	}
	trial := snapshot([]core.DispatchStop{stop(flow.DispatchStopSandboxBackend, withTrial(unitObj(unitA)))})
	p = run(t, r, name, trial, in, unitObj(unitA))
	if d := stops(p); p.Verdict != core.VerdictApply || len(d) != 1 || d[0].Stop.Trial != nil || d[0].End != nil || !d[0].Stop.RetryAt.Equal(now.Add(step)) {
		t.Errorf("trial's run: verdict %s, stop writes = %+v", p.Verdict, d)
	}
	if tm := timers(p.Flow); len(tm) != 1 || tm[0].Cancelled || !tm[0].At.Equal(now.Add(step)) {
		t.Errorf("trial's run: timer writes = %+v", tm)
	}
	if other := run(t, r, name, snapshot(nil), runNotStarted(port.NotStartedNoCapacity), unitObj(unitA)); other.Verdict != core.VerdictStall {
		t.Errorf("a run without a place: verdict %s", other.Verdict)
	}
}

// TestAllowsOnlyTrial checks that while a stop is in force only the trial
// may start a session, and that an action that starts none is not held back.
func TestAllowsOnlyTrial(t *testing.T) {
	free := snapshot(nil)
	if !dispatch.Allows(free, unitObj(unitA), core.ActionStartEngineer) {
		t.Error("held back with no stop")
	}
	s := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired, withTrial(unitObj(unitB)))})
	for _, c := range []struct {
		object core.ObjectRef
		kind   core.ActionKind
		want   bool
	}{
		{unitObj(unitA), core.ActionStartEngineer, false},
		{unitObj(unitB), core.ActionStartEngineer, true},
		{unitObj(unitA), core.ActionCheckSubmission, true},
		{unitObj(unitA), core.ActionOpenUnitIssue, true},
	} {
		if got := dispatch.Allows(s, c.object, c.kind); got != c.want {
			t.Errorf("Allows(%s %s, %s) = %v, want %v", c.object.Kind, c.object.ID, c.kind, got, c.want)
		}
	}
	noTrial := snapshot([]core.DispatchStop{stop(flow.DispatchStopLoginExpired)})
	if dispatch.Allows(noTrial, unitObj(unitA), core.ActionStartEngineer) {
		t.Error("a start passed with no trial")
	}
}

// TestSucceeded checks which reasons a success of the trial lifts.
func TestSucceeded(t *testing.T) {
	o := unitObj(unitA)
	s := snapshot([]core.DispatchStop{
		stop(flow.DispatchStopLoginExpired, withTrial(o)),
		stop(flow.DispatchStopSandboxBackend, withTrial(o)),
		stop(flow.DispatchStopUsageLimit, withTrial(unitObj(unitB))),
	})
	ended := func(w []core.FlowWrite) (out []flow.DispatchStopReason) {
		for _, d := range stopWrites(w) {
			if d.End != nil {
				out = append(out, d.Stop.Reason)
			}
		}
		return out
	}
	if got, want := ended(dispatch.Succeeded(s, o, true)), []flow.DispatchStopReason{flow.DispatchStopSandboxBackend}; !reflect.DeepEqual(got, want) {
		t.Errorf("started lifts %v, want %v", got, want)
	}
	if got, want := ended(dispatch.Succeeded(s, o, false)), []flow.DispatchStopReason{flow.DispatchStopLoginExpired, flow.DispatchStopSandboxBackend}; !reflect.DeepEqual(got, want) {
		t.Errorf("ended lifts %v, want %v", got, want)
	}
	if w := dispatch.Succeeded(s, unitObj(unitC), false); len(w) != 0 {
		t.Errorf("another object lifted %+v", w)
	}
}
