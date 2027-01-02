package core_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	cdProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000000c01"
	cdUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c02"
	cdTask    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c03"
)

var (
	cdNow     = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	cdUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(cdUnit)}
	cdTaskRef = core.ObjectRef{Kind: core.ObjectTask, ID: string(cdTask)}
)

// hold is a hold of the reason, released when released is set.
func hold(id string, reason flow.HoldReason, released bool) port.Hold {
	h := port.Hold{ID: port.HoldID(id), Reason: string(reason), PlacedAt: cdNow}
	if released {
		at := cdNow.Add(time.Minute)
		h.ReleasedAt = &at
	}
	return h
}

func unitHolds(holds ...port.Hold) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Holds = holds }
}

func taskHolds(holds ...port.Hold) coretest.TaskEdit {
	return func(t *core.TaskView) { t.Ledger.Holds = holds }
}

func paused(p *core.ProjectView) {
	at := cdNow
	p.PausedSince = &at
}

func stopped(p *core.ProjectView) {
	p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: cdNow}}
}

// TestHoldEffectOf checks the hold-reason table for every reason, with and
// without each field of the mark.
func TestHoldEffectOf(t *testing.T) {
	type e = core.HoldEffect
	plain, report, rereview := core.HoldMark{}, core.HoldMark{Report: 7}, core.HoldMark{ReReview: true}
	questions := core.HoldMark{Loop: core.LoopEngineerQuestions}
	other := core.HoldMark{Loop: core.LoopReviewReturns}
	for _, tc := range []struct {
		name   string
		reason flow.HoldReason
		mark   core.HoldMark
		want   e
	}{
		{"halted", flow.HoldHalted, plain, e{true, true, true}},
		{"halted for a report", flow.HoldHalted, report, e{true, true, true}},
		{"halted by re-review", flow.HoldHalted, rereview, e{true, true, false}},
		{"awaiting re-review", flow.HoldAwaitingReReview, plain, e{false, true, false}},
		{"awaiting re-review for a report", flow.HoldAwaitingReReview, report, e{false, true, false}},
		{"awaiting re-review, marked", flow.HoldAwaitingReReview, rereview, e{false, true, false}},
		{"user pause", flow.HoldUserPause, plain, e{true, true, true}},
		{"user pause, report mark ignored", flow.HoldUserPause, report, e{true, true, true}},
		{"definition conflict", flow.HoldDefinitionConflict, plain, e{false, true, true}},
		{"definition conflict for a report", flow.HoldDefinitionConflict, report, e{false, true, true}},
		{"awaiting architect", flow.HoldAwaitingArchitect, plain, e{false, true, true}},
		{"awaiting architect for a report", flow.HoldAwaitingArchitect, report, e{false, false, true}},
		{"awaiting architect by re-review", flow.HoldAwaitingArchitect, rereview, e{false, true, false}},
		{"iteration limit, no loop", flow.HoldIterationLimit, plain, e{false, true, true}},
		{"iteration limit, other loop", flow.HoldIterationLimit, other, e{false, true, true}},
		{"iteration limit, engineer questions", flow.HoldIterationLimit, questions, e{true, true, true}},
		{"iteration limit for a report", flow.HoldIterationLimit, report, e{false, false, true}},
		{"iteration limit, questions for a report", flow.HoldIterationLimit, core.HoldMark{Loop: core.LoopEngineerQuestions, Report: 7}, e{true, false, true}},
		{"iteration limit by re-review", flow.HoldIterationLimit, core.HoldMark{ReReview: true, Loop: core.LoopReviewReturns}, e{false, true, false}},
		{"awaiting pending", flow.HoldAwaitingPending, plain, e{false, true, true}},
		{"awaiting pending for a report", flow.HoldAwaitingPending, report, e{false, false, true}},
		{"reason not valid", flow.HoldReason("other"), plain, e{}},
	} {
		if got := core.HoldEffectOf(tc.reason, tc.mark); got != tc.want {
			t.Errorf("%s: HoldEffectOf(%q, %+v) = %+v, want %+v", tc.name, tc.reason, tc.mark, got, tc.want)
		}
	}
}

// TestUserPaused checks that an unreleased user-pause hold on the item, or on
// its task for a unit, counts, and that released holds, other reasons, other
// objects, a paused project and a unit that has ended do not.
func TestUserPaused(t *testing.T) {
	snap := func(unit []coretest.UnitEdit, task []coretest.TaskEdit, opts ...coretest.Option) *core.Snapshot {
		unit = append([]coretest.UnitEdit{coretest.OfTask(cdTask)}, unit...)
		return coretest.NewSnapshot(cdProject, cdNow, append(opts,
			coretest.WithTask(cdTask, flow.TaskAwaitingUnits, task...),
			coretest.WithUnit(cdUnit, flow.UnitImplementing, unit...),
		)...)
	}
	userPause := hold("h1", flow.HoldUserPause, false)
	cancelled := func(u *core.UnitView) { u.Ledger.Status = port.StatusCancelled }
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		o    core.ObjectRef
		want bool
	}{
		{"no holds", snap(nil, nil), cdUnitRef, false},
		{"unit's own hold", snap([]coretest.UnitEdit{unitHolds(userPause)}, nil), cdUnitRef, true},
		{"unit's task's hold", snap(nil, []coretest.TaskEdit{taskHolds(userPause)}), cdUnitRef, true},
		{"task's own hold", snap(nil, []coretest.TaskEdit{taskHolds(userPause)}), cdTaskRef, true},
		{"unit's hold is not the task's", snap([]coretest.UnitEdit{unitHolds(userPause)}, nil), cdTaskRef, false},
		{"released unit hold", snap([]coretest.UnitEdit{unitHolds(hold("h1", flow.HoldUserPause, true))}, nil), cdUnitRef, false},
		{"released task hold", snap(nil, []coretest.TaskEdit{taskHolds(hold("h1", flow.HoldUserPause, true))}), cdUnitRef, false},
		{"released and open", snap([]coretest.UnitEdit{unitHolds(hold("h1", flow.HoldUserPause, true), userPause)}, nil), cdUnitRef, true},
		{"other reason", snap([]coretest.UnitEdit{unitHolds(hold("h1", flow.HoldHalted, false))}, nil), cdUnitRef, false},
		{"task's iteration limit", snap(nil, []coretest.TaskEdit{taskHolds(hold("h1", flow.HoldIterationLimit, false))}), cdUnitRef, false},
		{"project paused", snap(nil, nil, coretest.WithProjectView(paused)), cdUnitRef, false},
		{"ended unit's own hold", snap([]coretest.UnitEdit{unitHolds(userPause), cancelled}, nil), cdUnitRef, false},
		{"ended unit's task's hold", snap([]coretest.UnitEdit{cancelled}, []coretest.TaskEdit{taskHolds(userPause)}), cdUnitRef, false},
		{"unit not in the snapshot", snap(nil, nil), core.ObjectRef{Kind: core.ObjectUnit, ID: "x"}, false},
		{"project object", snap(nil, []coretest.TaskEdit{taskHolds(userPause)}), core.ObjectRef{Kind: core.ObjectProject}, false},
	} {
		if got := core.UserPaused(tc.s, tc.o); got != tc.want {
			t.Errorf("%s: UserPaused = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestDispatchAllows checks that a stop of dispatch holds back every kind
// that starts a session, export-and-check-fix included, and prepare-worktree
// for a unit awaiting its start, and nothing else; with no stop everything
// goes ahead.
func TestDispatchAllows(t *testing.T) {
	snap := func(state flow.UnitState, opts ...coretest.Option) *core.Snapshot {
		return coretest.NewSnapshot(cdProject, cdNow, append(opts, coretest.WithUnit(cdUnit, state))...)
	}
	stop := coretest.WithProjectView(stopped)
	for _, k := range core.ActionKind("").Values() {
		want := !k.Props().StartsSession
		if got := core.DispatchAllows(snap(flow.UnitImplementing, stop), cdUnitRef, k); got != want {
			t.Errorf("stop, implementing: DispatchAllows(%s) = %v, want %v", k, got, want)
		}
		if got := core.DispatchAllows(snap(flow.UnitImplementing), cdUnitRef, k); !got {
			t.Errorf("no stop: DispatchAllows(%s) = false", k)
		}
	}
	for _, k := range []core.ActionKind{
		core.ActionStartEngineer, core.ActionStartReview, core.ActionExportAndCheckFix,
		core.ActionStartArchitect, core.ActionStartDispatcher, core.ActionStartTriage,
	} {
		if core.DispatchAllows(snap(flow.UnitApproved, stop), cdUnitRef, k) {
			t.Errorf("stop: DispatchAllows(%s) = true", k)
		}
	}
	for _, tc := range []struct {
		name  string
		state flow.UnitState
		stop  bool
		want  bool
	}{
		{"awaiting start, stop", flow.UnitAwaitingStart, true, false},
		{"awaiting start, no stop", flow.UnitAwaitingStart, false, true},
		{"implementing, stop", flow.UnitImplementing, true, true},
		{"approved, stop", flow.UnitApproved, true, true},
	} {
		var opts []coretest.Option
		if tc.stop {
			opts = append(opts, stop)
		}
		if got := core.DispatchAllows(snap(tc.state, opts...), cdUnitRef, core.ActionPrepareWorktree); got != tc.want {
			t.Errorf("prepare-worktree, %s: %v, want %v", tc.name, got, tc.want)
		}
	}
	triage := core.ObjectRef{Kind: core.ObjectReport, ID: "r"}
	if !core.DispatchAllows(snap(flow.UnitImplementing, stop), triage, core.ActionCheckTriageConclusion) {
		t.Error("stop: check-triage-conclusion held back")
	}
	if core.DispatchAllows(snap(flow.UnitImplementing, stop), triage, core.ActionStartTriage) {
		t.Error("stop: start-triage allowed")
	}
	if !core.DispatchAllows(snap(flow.UnitImplementing, stop), core.ObjectRef{Kind: core.ObjectUnit, ID: "x"}, core.ActionPrepareWorktree) {
		t.Error("stop: prepare-worktree about a unit the snapshot lacks held back")
	}
}

// TestDispatchAllowsTrial checks that the object a retry dispatched passes
// for the kinds that start a session while the stop that named it is in
// force, that no other object does, and that while the platform token is
// invalid not even the trial does.
func TestDispatchAllowsTrial(t *testing.T) {
	trialAt := cdNow
	withTrial := func(trial *core.ObjectRef) coretest.Option {
		return coretest.WithProjectView(func(p *core.ProjectView) {
			at := cdNow
			p.DispatchStops = []core.DispatchStop{
				{Reason: flow.DispatchStopLoginExpired, Since: cdNow},
				{Reason: flow.DispatchStopUsageLimit, Since: cdNow, Trial: trial, TrialAt: &trialAt, RetryAt: &at},
			}
		})
	}
	snap := func(trial *core.ObjectRef) *core.Snapshot {
		return coretest.NewSnapshot(cdProject, cdNow, withTrial(trial),
			coretest.WithUnit(cdUnit, flow.UnitImplementing), coretest.WithTask(cdTask, flow.TaskAwaitingUnits))
	}
	token := coretest.NewSnapshot(cdProject, cdNow, withTrial(&cdUnitRef), coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatchStops = append(p.DispatchStops, core.DispatchStop{Reason: flow.DispatchStopPlatformToken, Since: cdNow})
	}), coretest.WithUnit(cdUnit, flow.UnitImplementing), coretest.WithTask(cdTask, flow.TaskAwaitingUnits))
	otherUnit := core.ObjectRef{Kind: core.ObjectUnit, ID: "0190a0b2-0000-7000-8000-000000000c09"}
	for _, k := range core.ActionKind("").Values() {
		if !k.Props().StartsSession {
			continue
		}
		if got := core.DispatchAllows(snap(&cdUnitRef), cdUnitRef, k); !got {
			t.Errorf("trial unit: DispatchAllows(%s) = false", k)
		}
		if got := core.DispatchAllows(token, cdUnitRef, k); got {
			t.Errorf("trial unit while the platform token is invalid: DispatchAllows(%s) = true", k)
		}
		if got := core.DispatchAllows(snap(&cdUnitRef), otherUnit, k); got {
			t.Errorf("another unit: DispatchAllows(%s) = true", k)
		}
		if got := core.DispatchAllows(snap(&cdUnitRef), cdTaskRef, k); got {
			t.Errorf("the unit's task: DispatchAllows(%s) = true", k)
		}
		if got := core.DispatchAllows(snap(nil), cdUnitRef, k); got {
			t.Errorf("no trial: DispatchAllows(%s) = true", k)
		}
	}
	if core.DispatchAllows(snap(&cdUnitRef), otherUnit, core.ActionStartEngineer) {
		t.Error("another unit may start an engineer during the trial")
	}
}

// TestRunShouldStop checks each reason per object kind, and that a stop of
// dispatch alone never stops a run.
func TestRunShouldStop(t *testing.T) {
	const other ids.ItemID = "0190a0b2-0000-7000-8000-000000000c04"
	unit := func(state flow.UnitState, edits ...coretest.UnitEdit) coretest.Option {
		return coretest.WithUnit(cdUnit, state, append([]coretest.UnitEdit{coretest.OfTask(cdTask)}, edits...)...)
	}
	task := func(state flow.TaskState, edits ...coretest.TaskEdit) coretest.Option {
		return coretest.WithTask(cdTask, state, edits...)
	}
	report := core.ObjectRef{Kind: core.ObjectReport, ID: "r"}
	project := core.ObjectRef{Kind: core.ObjectProject}
	open := func(r flow.HoldReason, m core.HoldMark) coretest.UnitEdit {
		h := hold("h1", r, false)
		return func(u *core.UnitView) {
			u.Ledger.Holds = append(u.Ledger.Holds, h)
			if u.Flow.Engine.Holds == nil {
				u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{}
			}
			u.Flow.Engine.Holds[h.ID] = m
		}
	}
	for _, tc := range []struct {
		name string
		opts []coretest.Option
		o    core.ObjectRef
		want bool
	}{
		{"unit, nothing", []coretest.Option{task(flow.TaskAwaitingUnits), unit(flow.UnitImplementing)}, cdUnitRef, false},
		{"unit, halted", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldHalted, core.HoldMark{}))}, cdUnitRef, true},
		{"unit, user pause", []coretest.Option{unit(flow.UnitInReview, open(flow.HoldUserPause, core.HoldMark{}))}, cdUnitRef, true},
		{"unit, engineer questions limit", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldIterationLimit, core.HoldMark{Loop: core.LoopEngineerQuestions}))}, cdUnitRef, true},
		{"unit, other limit", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldIterationLimit, core.HoldMark{Loop: core.LoopReviewReturns}))}, cdUnitRef, false},
		{"unit, limit without a mark", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldIterationLimit, core.HoldMark{}))}, cdUnitRef, false},
		{"unit, awaiting architect", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldAwaitingArchitect, core.HoldMark{}))}, cdUnitRef, false},
		{"unit, awaiting re-review", []coretest.Option{unit(flow.UnitApproved, open(flow.HoldAwaitingReReview, core.HoldMark{}))}, cdUnitRef, false},
		{"unit, definition conflict", []coretest.Option{unit(flow.UnitAwaitingStart, open(flow.HoldDefinitionConflict, core.HoldMark{}))}, cdUnitRef, false},
		{"unit, awaiting pending", []coretest.Option{unit(flow.UnitImplementing, open(flow.HoldAwaitingPending, core.HoldMark{}))}, cdUnitRef, false},
		{"unit, released halt", []coretest.Option{unit(flow.UnitImplementing, unitHolds(hold("h1", flow.HoldHalted, true)))}, cdUnitRef, false},
		{"unit, task paused", []coretest.Option{task(flow.TaskAwaitingUnits, taskHolds(hold("h9", flow.HoldUserPause, false))), unit(flow.UnitImplementing)}, cdUnitRef, true},
		{"unit, task's limit hold", []coretest.Option{task(flow.TaskAwaitingUnits, taskHolds(hold("h9", flow.HoldIterationLimit, false))), unit(flow.UnitImplementing)}, cdUnitRef, false},
		{"unit, project paused", []coretest.Option{unit(flow.UnitImplementing), coretest.WithProjectView(paused)}, cdUnitRef, true},
		{"unit, ended", []coretest.Option{unit(flow.UnitEnded)}, cdUnitRef, true},
		{"unit, dispatch stop alone", []coretest.Option{unit(flow.UnitImplementing), coretest.WithProjectView(stopped)}, cdUnitRef, false},
		{"unit, not in the snapshot", []coretest.Option{unit(flow.UnitImplementing)}, core.ObjectRef{Kind: core.ObjectUnit, ID: string(other)}, false},
		{"task, nothing", []coretest.Option{task(flow.TaskAwaitingUnits)}, cdTaskRef, false},
		{"task, user pause", []coretest.Option{task(flow.TaskDecomposing, taskHolds(hold("h1", flow.HoldUserPause, false)))}, cdTaskRef, true},
		{"task, released pause", []coretest.Option{task(flow.TaskDecomposing, taskHolds(hold("h1", flow.HoldUserPause, true)))}, cdTaskRef, false},
		{"task, iteration limit", []coretest.Option{task(flow.TaskDecomposing, taskHolds(hold("h1", flow.HoldIterationLimit, false)))}, cdTaskRef, false},
		{"task, awaiting pending", []coretest.Option{task(flow.TaskVerifying, taskHolds(hold("h1", flow.HoldAwaitingPending, false)))}, cdTaskRef, false},
		{"task, withdrawing", []coretest.Option{task(flow.TaskWithdrawing)}, cdTaskRef, true},
		{"task, project paused", []coretest.Option{task(flow.TaskAwaitingUnits), coretest.WithProjectView(paused)}, cdTaskRef, true},
		{"task, dispatch stop alone", []coretest.Option{task(flow.TaskAwaitingUnits), coretest.WithProjectView(stopped)}, cdTaskRef, false},
		{"project, paused", []coretest.Option{coretest.WithProjectView(paused)}, project, true},
		{"project, not paused", nil, project, false},
		{"project, dispatch stop alone", []coretest.Option{coretest.WithProjectView(stopped)}, project, false},
		{"report, paused", []coretest.Option{coretest.WithProjectView(paused)}, report, true},
		{"report, not paused", []coretest.Option{unit(flow.UnitEnded)}, report, false},
		{"report, dispatch stop alone", []coretest.Option{coretest.WithProjectView(stopped)}, report, false},
		{"requirement, paused", []coretest.Option{coretest.WithProjectView(paused)}, core.ObjectRef{Kind: core.ObjectRequirement, ID: "q"}, false},
	} {
		s := coretest.NewSnapshot(cdProject, cdNow, tc.opts...)
		if got := core.RunShouldStop(s, tc.o); got != tc.want {
			t.Errorf("%s: RunShouldStop = %v, want %v", tc.name, got, tc.want)
		}
	}
}
