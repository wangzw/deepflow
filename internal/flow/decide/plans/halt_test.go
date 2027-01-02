package plans

import (
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	engineer    = ids.SessionID("0190a0b2-0000-7000-8000-0000000000e4")
	engineerRun = ids.RunID("0190a0b2-0000-7000-8000-0000000000e5")
)

// TestHaltOnSubmittedPlan checks, for each state, how a returned plan halts a started unit and leaves an unstarted one alone, whether or not the plan file has a copy.
func TestHaltOnSubmittedPlan(t *testing.T) {
	halted := func(after int) port.PlaceHold {
		return port.PlaceHold{
			Item: unitA, Reason: string(flow.HoldHalted), Awaiting: port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: after}.Change()}, By: engine(reasonHalted),
		}
	}
	stop := core.StopRunAction(project, engineer, engineerRun)
	train := core.Action{
		Kind: core.ActionHoldOnTrain, Project: project, Object: unitRef(unitA), Key: ids.IdempotencyKey("hold-on-train/" + string(unitA) + "/after-1"),
	}
	for _, c := range []struct {
		state   flow.UnitState
		halt    bool
		actions []core.Action
	}{
		{state: flow.UnitAwaitingPlan},
		{state: flow.UnitPlanPending},
		{state: flow.UnitAwaitingStart},
		{state: flow.UnitImplementing, halt: true, actions: []core.Action{stop}},
		{state: flow.UnitInReview, halt: true, actions: []core.Action{stop}},
		{state: flow.UnitApproved, halt: true},
		{state: flow.UnitOnTrain, halt: true, actions: []core.Action{train}},
		{state: flow.UnitHandlingTrainReport, halt: true, actions: []core.Action{stop, train}},
	} {
		for _, found := range []bool{true, false} {
			name, copied := string(c.state), copyOf("plans/a.md", "aa")
			if !found {
				name, copied = name+"/missing file", core.PlanCopy{Path: "plans/a.md"}
			}
			t.Run(name, func(t *testing.T) {
				a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
				in := returned(a, &core.Prepared{Copies: []core.PlanCopy{copied}})
				edits := []coretest.UnitEdit{coretest.OfTask(task)}
				switch c.state {
				case flow.UnitAwaitingPlan:
				case flow.UnitPlanPending:
					edits = append(edits, versions(version(1, port.PlanVersionStatePending, hour(1))))
				default:
					edits = append(edits, versions(version(1, port.PlanVersionStateCurrent, hour(1))))
				}
				s := architectWorld(
					coretest.WithSession(engineer, port.SessionKindEngineer, unitRef(unitA)), coretest.WithSessionRun(engineer, engineerRun),
					coretest.WithUnit(unitA, c.state, edits...),
				)
				p := submitUnit(t, s, in, unitA, c.state)
				var wantLedger []port.LedgerWrite
				if c.halt {
					wantLedger = []port.LedgerWrite{halted(1)}
				}
				got := p.Ledger
				if found && len(got) > 0 {
					got = got[1:]
				}
				if len(got)+len(wantLedger) > 0 && !reflect.DeepEqual(got, wantLedger) {
					t.Errorf("writes besides the version %+v, want %+v", got, wantLedger)
				}
				if len(p.Actions)+len(c.actions) > 0 && !reflect.DeepEqual(p.Actions, c.actions) {
					t.Errorf("actions %+v, want %+v", p.Actions, c.actions)
				}
			})
		}
	}
}

// TestHaltForMissingPlanConcluded checks that a started unit halted on a plan file without a copy is named in a plan-check-failed entry, and that the architect's conclusion on that entry keeping the unit's plan releases the halt.
func TestHaltForMissingPlanConcluded(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{{Path: "plans/a.md"}}})
	current := versions(version(1, port.PlanVersionStateCurrent, hour(1)))
	s := architectWorld(
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef(unitA)), coretest.WithSessionRun(engineer, engineerRun),
		coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), current),
	)
	p := submitUnit(t, s, in, unitA, flow.UnitImplementing)
	i := slices.IndexFunc(p.Flow, func(f core.FlowWrite) bool { _, ok := f.(core.QueueWrite); return ok })
	if i < 0 || !reflect.DeepEqual(p.Flow[i], planCheckFailed(task, unitA)) {
		t.Fatalf("flow writes %+v, want the plan-check-failed entry naming %s", p.Flow, unitA)
	}
	entry := p.Flow[i].(core.QueueWrite).Entry
	entry.No = 9
	halted := architectWorld(coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), current,
		held("h-halt", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 1}.Change(), hour(2), "")))
	keep := returned(&kinds.ArchitectResult{KeepPlans: []ids.ItemID{unitA}}, nil)
	ledger, _, ok := ConcludeMatter(halted, keep, entry)
	if want := []port.LedgerWrite{release("h-halt", reasonContinue)}; !ok || !reflect.DeepEqual(ledger, want) {
		t.Errorf("ConcludeMatter: %v %+v, want %+v", ok, ledger, want)
	}
}

// TestHaltOnSubmittedPlanRetargetsHold checks that a unit already halted waits for the plan after this one instead of getting a second hold.
func TestHaltOnSubmittedPlanRetargetsHold(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{copyOf("plans/a.md", "aa")}})
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitApproved, coretest.OfTask(task),
		versions(version(1, port.PlanVersionStateCurrent, hour(1))),
		held("h1", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 0}.Change(), hour(2), "")))
	p := submitUnit(t, s, in, unitA, flow.UnitApproved)
	want := port.UpdateHold{Hold: "h1", Awaiting: port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: 1}.Change()}, By: engine(reasonHalted)}
	if len(p.Ledger) != 2 || !reflect.DeepEqual(p.Ledger[1], port.LedgerWrite(want)) {
		t.Errorf("ledger writes %+v, want the version and the hold retargeted", p.Ledger)
	}
}
