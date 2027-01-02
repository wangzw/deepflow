package unitwork_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func constraintChange(kind port.LedgerChangeKind, unit ids.ItemID, d port.Dependency) core.Input {
	return coretest.Ledger(project, now, port.LedgerChange{
		Number: 1, Item: unit, Kind: kind, Detail: port.ChangeDetail{Constraint: &d},
	})
}

func constraint(kind port.ConstraintKind, blocks port.Blocks, project ids.ProjectID, value port.ConstraintValue) port.DependencyValue {
	d := port.Dependency{Kind: kind, Waiting: unitA, Counterpart: unitX}
	if kind == port.ConstraintKindDependency {
		d.Until, d.Blocks = port.UntilApproved, blocks
	}
	return port.DependencyValue{Dependency: d, Value: value, CounterpartKind: port.ItemKindUnit, CounterpartProject: project}
}

func withConstraints(ds ...port.DependencyValue) coretest.UnitEdit {
	return func(u *core.UnitView) {
		for _, d := range ds {
			if d.Dependency.Kind == port.ConstraintKindWait {
				u.Ledger.Waits = append(u.Ledger.Waits, d)
			} else {
				u.Ledger.Dependencies = append(u.Ledger.Dependencies, d)
			}
		}
	}
}

func withHold(id port.HoldID, reason flow.HoldReason, change string, released bool) coretest.UnitEdit {
	return func(u *core.UnitView) {
		h := port.Hold{ID: id, Item: u.Ledger.ID, Reason: string(reason), Awaiting: port.HoldAwaiting{Change: change}}
		if released {
			h.ReleasedAt = at(-time.Minute)
		}
		u.Ledger.Holds = append(u.Ledger.Holds, h)
	}
}

func queued(origin flow.QueueOrigin, dep *port.Dependency) coretest.Option {
	return coretest.WithTask(task, flow.TaskAwaitingUnits, func(t *core.TaskView) {
		t.Queue = append(t.Queue, core.QueueEntry{No: 1, Origin: origin, Units: []ids.ItemID{unitA}, Dependency: dep})
	})
}

func queueWrites(p core.Plan) []core.QueueWrite {
	var out []core.QueueWrite
	for _, w := range p.Flow {
		if q, ok := w.(core.QueueWrite); ok {
			out = append(out, q)
		}
	}
	return out
}

func releases(p core.Plan) []port.HoldID {
	var out []port.HoldID
	for _, w := range p.Ledger {
		if r, ok := w.(port.ReleaseHold); ok {
			out = append(out, r.Hold)
		}
	}
	return out
}

func retakes(p core.Plan) int {
	n := 0
	for _, w := range p.Flow {
		if it, ok := w.(core.EngineerItemWrite); ok && it.Item.Kind == flow.EngineerItemMoveToNewStart {
			n++
		}
	}
	return n
}

func TestDependencyMetRow(t *testing.T) {
	foreignDep := constraint(port.ConstraintKindDependency, port.BlocksStart, foreign, port.ConstraintValueMet)
	planDep := constraint(port.ConstraintKindDependency, port.BlocksPlan, project, port.ConstraintValueMet)
	startDep := constraint(port.ConstraintKindDependency, port.BlocksStart, project, port.ConstraintValueMet)
	wait := constraint(port.ConstraintKindWait, "", project, port.ConstraintValueMet)
	met := func(dv port.DependencyValue) core.Input {
		return constraintChange(port.LedgerChangeConstraintMet, unitA, dv.Dependency)
	}
	unit := func(state flow.UnitState, edits ...coretest.UnitEdit) coretest.Option {
		return coretest.WithUnit(unitA, state, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...)
	}
	check := func(t *testing.T, s *core.Snapshot, in core.Input) core.Plan {
		t.Helper()
		p := registerOf(t, s, in, inMet, unitA)
		if p.Verdict != core.VerdictApply || p.Row != "design-flow#各状态通用的规定|依赖或等待变为满足" {
			t.Fatalf("plan %+v", p)
		}
		return p
	}

	t.Run("a counterpart in another project is queued for the architect", func(t *testing.T) {
		s := snap(unit(flow.UnitAwaitingStart, withConstraints(foreignDep)))
		qs := queueWrites(check(t, s, met(foreignDep)))
		if len(qs) != 1 || qs[0].Task != task || qs[0].Removed {
			t.Fatalf("queue writes %+v", qs)
		}
		e := qs[0].Entry
		if e.Origin != flow.OriginCrossProjectChange || !reflect.DeepEqual(e.Units, []ids.ItemID{unitA}) ||
			e.Dependency == nil || *e.Dependency != foreignDep.Dependency || !e.Since.Equal(now) {
			t.Errorf("entry %+v", e)
		}
	})
	t.Run("not queued twice", func(t *testing.T) {
		d := foreignDep.Dependency
		s := snap(queued(flow.OriginCrossProjectChange, &d), unit(flow.UnitAwaitingStart, withConstraints(foreignDep)))
		if qs := queueWrites(check(t, s, met(foreignDep))); len(qs) != 0 {
			t.Errorf("queue writes %+v", qs)
		}
	})
	t.Run("not once the limited step has passed", func(t *testing.T) {
		s := snap(unit(flow.UnitImplementing, withConstraints(foreignDep)))
		if qs := queueWrites(check(t, s, met(foreignDep))); len(qs) != 0 {
			t.Errorf("queue writes %+v", qs)
		}
	})
	t.Run("a counterpart in this project is not queued", func(t *testing.T) {
		s := snap(unit(flow.UnitAwaitingStart, withConstraints(startDep)))
		if qs := queueWrites(check(t, s, met(startDep))); len(qs) != 0 {
			t.Errorf("queue writes %+v", qs)
		}
	})

	t.Run("plan-limiting dependencies all met queue the plan", func(t *testing.T) {
		s := snap(unit(flow.UnitAwaitingPlan, withConstraints(planDep)))
		qs := queueWrites(check(t, s, met(planDep)))
		if len(qs) != 1 || qs[0].Entry.Origin != flow.OriginWritePlan || qs[0].Task != task {
			t.Fatalf("queue writes %+v", qs)
		}
		other := constraint(port.ConstraintKindDependency, port.BlocksPlan, project, port.ConstraintValueNotMet)
		other.Dependency.Counterpart = unitB
		s = snap(unit(flow.UnitAwaitingPlan, withConstraints(planDep, other)))
		if qs := queueWrites(check(t, s, met(planDep))); len(qs) != 0 {
			t.Errorf("with one still unmet: %+v", qs)
		}
		s = snap(queued(flow.OriginWritePlan, nil), unit(flow.UnitAwaitingPlan, withConstraints(planDep)))
		if qs := queueWrites(check(t, s, met(planDep))); len(qs) != 0 {
			t.Errorf("already queued: %+v", qs)
		}
	})
	t.Run("a plan-limiting counterpart in another project queues only the plan", func(t *testing.T) {
		foreignPlan := constraint(port.ConstraintKindDependency, port.BlocksPlan, foreign, port.ConstraintValueMet)
		s := snap(unit(flow.UnitAwaitingPlan, withConstraints(foreignPlan)))
		qs := queueWrites(check(t, s, met(foreignPlan)))
		if len(qs) != 1 || qs[0].Entry.Origin != flow.OriginWritePlan {
			t.Fatalf("queue writes %+v", qs)
		}
		other := constraint(port.ConstraintKindDependency, port.BlocksPlan, project, port.ConstraintValueNotMet)
		other.Dependency.Counterpart = unitB
		s = snap(unit(flow.UnitAwaitingPlan, withConstraints(foreignPlan, other)))
		if qs := queueWrites(check(t, s, met(foreignPlan))); len(qs) != 0 {
			t.Errorf("with one still unmet: %+v", qs)
		}
	})
	t.Run("under a halt the new plan is queued", func(t *testing.T) {
		halt := withHold("h1", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 1}.Change(), false)
		s := snap(unit(flow.UnitImplementing, withConstraints(planDep), halt))
		qs := queueWrites(check(t, s, met(planDep)))
		if len(qs) != 1 || qs[0].Entry.Origin != flow.OriginNewPlanAfterHalt {
			t.Fatalf("queue writes %+v", qs)
		}
		s = snap(queued(flow.OriginNewPlanAfterHalt, nil), unit(flow.UnitImplementing, withConstraints(planDep), halt))
		if qs := queueWrites(check(t, s, met(planDep))); len(qs) != 0 {
			t.Errorf("already queued: %+v", qs)
		}
		s = snap(unit(flow.UnitImplementing, withConstraints(planDep)))
		if qs := queueWrites(check(t, s, met(planDep))); len(qs) != 0 {
			t.Errorf("without a halt: %+v", qs)
		}
	})

	t.Run("a wait that passed releases the halt kept for it", func(t *testing.T) {
		keep := core.HaltAwaiting{Waits: true}.Change()
		s := snap(unit(flow.UnitImplementing, withConstraints(wait),
			withHold("keep", flow.HoldHalted, keep, false),
			withHold("plan", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 2}.Change(), false),
			withHold("done", flow.HoldHalted, keep, true),
			withHold("pause", flow.HoldUserPause, keep, false)))
		p := check(t, s, met(wait))
		if got := releases(p); !reflect.DeepEqual(got, []port.HoldID{"keep"}) {
			t.Errorf("released %v", got)
		}
		stillWaiting := constraint(port.ConstraintKindWait, "", project, port.ConstraintValueNotMet)
		stillWaiting.Dependency.Counterpart = unitB
		s = snap(unit(flow.UnitImplementing, withConstraints(wait, stillWaiting), withHold("keep", flow.HoldHalted, keep, false)))
		if got := releases(check(t, s, met(wait))); len(got) != 0 {
			t.Errorf("released %v with a wait still open", got)
		}
	})

	t.Run("an implementing unit is told to move to the new start", func(t *testing.T) {
		for name, dv := range map[string]port.DependencyValue{"wait": wait, "plan dependency": planDep, "start dependency": startDep} {
			s := snap(unit(flow.UnitImplementing, withConstraints(dv)))
			if n := retakes(check(t, s, met(dv))); n != 1 {
				t.Errorf("%s: %d items", name, n)
			}
		}
		s := snap(unit(flow.UnitAwaitingStart, withConstraints(startDep)))
		if n := retakes(check(t, s, met(startDep))); n != 0 {
			t.Errorf("a unit before its start: %d items", n)
		}
		s = snap(unit(flow.UnitImplementing, withConstraints(startDep), func(u *core.UnitView) {
			u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemMoveToNewStart, Since: now}}
		}))
		if n := retakes(check(t, s, met(startDep))); n != 0 {
			t.Errorf("an item already waiting: %d items", n)
		}
	})
}

func TestDependencyUnmetRow(t *testing.T) {
	dv := constraint(port.ConstraintKindDependency, port.BlocksStart, project, port.ConstraintValueNotMet)
	in := constraintChange(port.LedgerChangeConstraintUnmet, unitA, dv.Dependency)
	for _, state := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	} {
		s := snap(coretest.WithUnit(unitA, state, coretest.OfTask(task), withConstraints(dv)))
		p := registerOf(t, s, in, inUnmetInput, unitA)
		if p.Verdict != core.VerdictApply || p.Row != "design-flow#各状态通用的规定|依赖或等待不再满足" ||
			len(p.Flow)+len(p.Ledger)+len(p.Actions)+len(p.Bound) != 0 {
			t.Errorf("%s: plan %+v", state, p)
		}
	}
}

func TestLinkToTaskIssue(t *testing.T) {
	issue := port.IssueRef{Ref: "42"}
	open := func(t *core.TaskView) { t.Ledger.Issue = &port.IssueRef{Ref: "t"} }
	theme := func(u *core.UnitView) { u.Ledger.Theme = true }
	build := func(taskEdit func(*core.TaskView), unitEdits ...coretest.UnitEdit) *core.Snapshot {
		return snap(coretest.WithTask(task, flow.TaskAwaitingUnits, taskEdit),
			coretest.WithUnit(unitA, flow.UnitApproved, append([]coretest.UnitEdit{coretest.OfTask(task)}, unitEdits...)...))
	}
	a, ok := unitwork.LinkToTaskIssue(build(open, theme), unitA, issue)
	if !ok {
		t.Fatal("no action for a theme unit whose task issue is open")
	}
	want := core.Action{
		Kind: core.ActionLinkUnitIssue, Project: project, Object: unitRef(unitA),
		Key: ids.IdempotencyKey("link-unit-issue/" + string(unitA) + "/42"), For: "42",
	}
	if !reflect.DeepEqual(a, want) || a.Validate() != nil {
		t.Errorf("action %+v, want %+v (valid: %v)", a, want, a.Validate())
	}
	for name, tc := range map[string]struct {
		s     *core.Snapshot
		issue port.IssueRef
	}{
		"not a theme unit":       {build(open), issue},
		"task without an issue":  {build(func(*core.TaskView) {}, theme), issue},
		"task that ended":        {build(func(t *core.TaskView) { open(t); t.Ledger.Status = port.StatusCompleted }, theme), issue},
		"issue without a ref":    {build(open, theme), port.IssueRef{}},
		"issue ref with a blank": {build(open, theme), port.IssueRef{Ref: "a b"}},
	} {
		if a, ok := unitwork.LinkToTaskIssue(tc.s, unitA, tc.issue); ok {
			t.Errorf("%s: action %+v", name, a)
		}
	}
	if _, ok := unitwork.LinkToTaskIssue(build(open, theme), unitB, issue); ok {
		t.Error("an action for a unit the snapshot lacks")
	}
}
