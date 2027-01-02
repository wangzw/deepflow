package stop_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	taskrules "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const rowNewPlan = "design-flow#交给 architect 的事和它的结论|叫停之后写新计划"

// newPlanEntry is the entry that asks the architect for a new plan for the
// halted unit, taken by the run that concludes it.
var newPlanEntry = core.QueueEntry{No: 3, Origin: flow.OriginNewPlanAfterHalt, Units: []ids.ItemID{unit}, Since: now, Taken: "run-a"}

// haltedUnit is a started unit halted until a new plan, with the entry of
// newPlanEntry in its task's queue; change is the halt's awaiting change.
func haltedUnit(change string) *core.Snapshot {
	return coretest.NewSnapshot(project, now,
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(tv *core.TaskView) { tv.Queue = []core.QueueEntry{newPlanEntry} }),
		coretest.WithUnit(unit, flow.UnitApproved, coretest.OfTask(task), versions(at(-3, 1)), func(u *core.UnitView) {
			u.Ledger.Current = 1
			u.Ledger.Holds = []port.Hold{{ID: "h-halt", Item: unit, Reason: string(flow.HoldHalted), Awaiting: port.HoldAwaiting{Change: change}}}
		}),
	)
}

// newPlanConcluded returns the plan of the architect's conclusion with
// outcome on newPlanEntry, through this package's rules and the task's
// dispatcher on the unit's cell of 对交办的事的结论.
func newPlanConcluded(t *testing.T, s *core.Snapshot, outcome kinds.Outcome) core.Plan {
	t.Helper()
	r := newRules(t)
	if err := taskrules.Register(r); err != nil {
		t.Fatal(err)
	}
	in := coretest.Run(project, now, "run-a", "s-arch", "", &kinds.ArchitectResult{
		Envelope:   kinds.Envelope{Kind: kinds.KindArchitectResult},
		Conclusion: kinds.Conclusion{Matter: taskrules.MatterID(newPlanEntry), Outcome: outcome},
	})
	e, ok := r.Units.Lookup("对交办的事的结论", flow.UnitApproved)
	if !ok {
		t.Fatal("no rule for the conclusion")
	}
	p := e.Rule(s, in, unitRef)
	checkPlan(t, p)
	return p
}

// TestNewPlanAfterHaltMatter checks the matter 叫停之后写新计划: its row and
// outcomes; continuing on the original plan releases the halt that waits for
// a plan, not one kept for a wait; the other conclusions leave the halt to
// the new plan, the waits and the cancellation the result registers.
func TestNewPlanAfterHaltMatter(t *testing.T) {
	e, ok := newRules(t).Matters.Lookup(flow.OriginNewPlanAfterHalt)
	want := []kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeKeepPlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel}
	if !ok || e.Row != rowNewPlan || !slices.Equal(e.Outcomes, want) {
		t.Errorf("entry %+v, %v, want row %q with %v", e, ok, rowNewPlan, want)
	}
	released := func(p core.Plan) bool {
		return slices.ContainsFunc(p.Ledger, func(w port.LedgerWrite) bool {
			r, ok := w.(port.ReleaseHold)
			return ok && r.Hold == "h-halt"
		})
	}
	p := newPlanConcluded(t, haltedUnit(core.HaltAwaiting{AfterPlan: 1}.Change()), kinds.OutcomeKeepPlan)
	if p.Row != rowNewPlan || p.Verdict != core.VerdictApply || !released(p) || len(p.Ledger) != 1 {
		t.Errorf("keep_plan: plan %+v, want only the halt released", p)
	}
	if p := newPlanConcluded(t, haltedUnit(core.HaltAwaiting{Waits: true}.Change()), kinds.OutcomeKeepPlan); released(p) {
		t.Errorf("keep_plan released the halt kept for a wait: %+v", p.Ledger)
	}
	for _, o := range []kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel} {
		p := newPlanConcluded(t, haltedUnit(core.HaltAwaiting{AfterPlan: 1}.Change()), o)
		if p.Row != rowNewPlan || p.Verdict != core.VerdictApply || len(p.Ledger) != 0 {
			t.Errorf("%s: plan %+v, want an application writing nothing to the ledger", o, p)
		}
	}
}
