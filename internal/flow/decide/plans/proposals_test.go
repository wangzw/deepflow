package plans

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	dispatcher    = ids.SessionID("0190a0b2-0000-7000-8000-0000000000e6")
	dispatcherRun = ids.RunID("0190a0b2-0000-7000-8000-0000000000e7")
)

func depend(waiting, on port.ItemRef) port.ProposedConstraint {
	return port.ProposedConstraint{
		Kind: port.ConstraintKindDependency, Waiting: waiting, Counterpart: on, Until: port.UntilLanded, Blocks: port.BlocksStart,
	}
}

// TestProposalsResultAndControl checks the constraints proposed for an architect's result and for the user's change of a dependency, and that nothing is proposed twice.
func TestProposalsResultAndControl(t *testing.T) {
	a := &kinds.ArchitectResult{
		AddUnits: []kinds.NewUnit{{
			Ref: "u1", Dependencies: []kinds.Dependency{{On: unitA, Until: "landed", Blocks: "start", Reason: "r"}},
			WorkItems: []kinds.NewWorkItem{{Number: "1", Title: "w"}},
		}},
		Modify: []kinds.ItemChange{{Item: unitB, AddDependencies: []kinds.Dependency{{OnRef: "u1", Until: "landed", Blocks: "start", Reason: "r"}}}},
		Plans:  []kinds.PlanFile{planFile(unitC, "plans/c.md"), {UnitRef: "u1", Path: "plans/u1.md"}},
	}
	in := returned(a, nil)
	got, ok := proposals(architectWorld(), in, nil)
	want := core.ConstraintProposal{
		Key: core.CheckResult,
		Cycle: port.CycleProposal{
			Items: []port.ProposedItem{
				{Ref: "u1", Kind: port.ItemKindUnit, Parent: port.ItemRef{ID: task}},
				{Ref: "u1/1", Kind: port.ItemKindWorkItem, Parent: port.ItemRef{Ref: "u1"}},
			},
			Constraints: []port.ProposedConstraint{
				depend(port.ItemRef{Ref: "u1"}, port.ItemRef{ID: unitA}),
				depend(port.ItemRef{ID: unitB}, port.ItemRef{Ref: "u1"}),
			},
		},
		Counterparts: []ids.ItemID{unitA},
		Depths:       []port.ItemRef{{ID: unitC}, {Ref: "u1"}},
	}
	if !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("result proposal %+v (%v)\n want %+v", got, ok, want)
	}
	if _, again := proposals(architectWorld(), in, []core.ConstraintCheck{{Key: core.CheckResult}}); again {
		t.Error("a second proposal for the result, want none")
	}
	control := coretest.Control(project, now, "call-1", flow.ChangeDependency{
		Unit: unitA, Add: []flow.DependencySpec{{On: unitD, Until: "landed", Blocks: "start", Reason: "r"}},
	})
	got, ok = proposals(architectWorld(), control, nil)
	want = core.ConstraintProposal{
		Key:          core.CheckControl,
		Cycle:        port.CycleProposal{Constraints: []port.ProposedConstraint{depend(port.ItemRef{ID: unitA}, port.ItemRef{ID: unitD})}},
		Counterparts: []ids.ItemID{unitD},
	}
	if !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("control proposal %+v (%v)\n want %+v", got, ok, want)
	}
	if _, any := proposals(architectWorld(), anyInput(), nil); any {
		t.Error("a proposal for a run that returned no result, want none")
	}
}

func wait(waiting, on ids.ItemID) port.ProposedConstraint {
	return port.ProposedConstraint{Kind: port.ConstraintKindWait, Waiting: port.ItemRef{ID: waiting}, Counterpart: port.ItemRef{ID: on}}
}

// TestProposalsCollationInOrder checks that each batch of a collation is proposed in the entry's order with the waits of the earlier batches that pass and without those of one that fails.
func TestProposalsCollationInOrder(t *testing.T) {
	check := &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{
		{Unit: unitA, Version: 1, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{unitB}, Explanation: "e"},
		{Unit: unitC, Version: 1, Conclusion: kinds.PlanConclusionMissingDependency, Explanation: "e"},
		{Unit: unitB, Version: 1, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{unitA}, Explanation: "e"},
		{Unit: unitD, Version: 1, Conclusion: kinds.PlanConclusionStart},
	}}
	in := coretest.Run(project, now, dispatcherRun, dispatcher, "", check)
	pending := versions(version(1, port.PlanVersionStatePending, hour(1)))
	s := coretest.NewSnapshot(project, now,
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, core.ObjectRef{Kind: core.ObjectProject}),
		coretest.WithSessionRun(dispatcher, dispatcherRun),
		coretest.WithUnit(unitA, flow.UnitPlanPending, pending), coretest.WithUnit(unitB, flow.UnitPlanPending, pending),
		coretest.WithUnit(unitC, flow.UnitPlanPending, pending), coretest.WithUnit(unitD, flow.UnitPlanPending, pending),
		coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitC, 1)}}),
		coretest.WithBatch(core.Batch{No: 2, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitB, 1)}}),
		coretest.WithBatch(core.Batch{No: 3, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitD, 1)}}),
		coretest.WithDispatcherEntry(core.DispatcherEntry{No: 7, Kind: flow.DispatcherCollation, Batches: []int64{1, 2, 3}, Session: dispatcher, Running: true, Since: now}),
	)
	first, ok := proposals(s, in, nil)
	if !ok || first.Key != core.CheckBatch(1) || !reflect.DeepEqual(first.Cycle.Constraints, []port.ProposedConstraint{wait(unitA, unitB)}) || !reflect.DeepEqual(first.Counterparts, []ids.ItemID{unitB}) {
		t.Fatalf("first proposal %+v (%v), want batch 1 with the wait of the unit", first, ok)
	}
	second, ok := proposals(s, in, []core.ConstraintCheck{{Key: core.CheckBatch(1)}})
	if !ok || second.Key != core.CheckBatch(2) || !reflect.DeepEqual(second.Cycle.Constraints, []port.ProposedConstraint{wait(unitB, unitA)}) {
		t.Errorf("second proposal %+v (%v), want batch 2 without the waits of the failing batch 1", second, ok)
	}
	if third, more := proposals(s, in, []core.ConstraintCheck{{Key: core.CheckBatch(1)}, {Key: core.CheckBatch(2)}}); more {
		t.Errorf("third proposal %+v, want none: batch 3 has no waits", third)
	}
}

// TestProposalsCollationBeforeStartResult checks that a collation's batch is proposed when the conclusions arrive before the start's result, while the running entry names no session yet.
func TestProposalsCollationBeforeStartResult(t *testing.T) {
	check := &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{
		{Unit: unitA, Version: 1, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{unitB}, Explanation: "e"},
		{Unit: unitB, Version: 1, Conclusion: kinds.PlanConclusionStart},
	}}
	in := coretest.Run(project, now, dispatcherRun, dispatcher, "", check)
	pending := versions(version(1, port.PlanVersionStatePending, hour(1)))
	s := coretest.NewSnapshot(project, now,
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, core.ObjectRef{Kind: core.ObjectProject}),
		coretest.WithSessionRun(dispatcher, dispatcherRun),
		coretest.WithUnit(unitA, flow.UnitPlanPending, pending), coretest.WithUnit(unitB, flow.UnitPlanPending, pending),
		coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}}),
		coretest.WithDispatcherEntry(core.DispatcherEntry{No: 7, Kind: flow.DispatcherCollation, Batches: []int64{1}, Running: true, Since: now}),
	)
	p, ok := proposals(s, in, nil)
	if !ok || p.Key != core.CheckBatch(1) || !reflect.DeepEqual(p.Cycle.Constraints, []port.ProposedConstraint{wait(unitA, unitB)}) {
		t.Errorf("proposal %+v (%v), want batch 1 with the wait of the unit", p, ok)
	}
}

// TestProposalsCollationCountsStoredConclusions replays two results of one collation: the first gives unitA's wait on unitB and nothing for unitB, the second unitB's wait on unitA. The batch's check proposes both waits, as the conclusions are merged, so the cycle is found and no wait reaches the ledger.
func TestProposalsCollationCountsStoredConclusions(t *testing.T) {
	pending := versions(version(1, port.PlanVersionStatePending, hour(1)))
	world := func(b core.Batch) *core.Snapshot {
		return coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task), pending),
			coretest.WithUnit(unitB, flow.UnitPlanPending, coretest.OfTask(task), pending),
			coretest.WithBatch(b), runningEntry(1))
	}
	b := core.Batch{
		No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)},
		Notes: []core.MemberNote{depth(unitA, 0), depth(unitB, 0)},
	}
	first := batchWrites(decideQueue(t, world(b), inputCollated, conclusions(nil, conclude(unitA, 1, kinds.PlanConclusionWait, "", unitB))).Flow)
	if len(first) != 1 {
		t.Fatalf("batch writes of the first result %+v, want the batch with unitA's conclusion", first)
	}
	s := world(first[0].Batch)
	second := conclusions(nil, conclude(unitB, 1, kinds.PlanConclusionWait, "", unitA))
	p, ok := proposals(s, second, nil)
	if want := []port.ProposedConstraint{wait(unitA, unitB), wait(unitB, unitA)}; !ok || p.Key != core.CheckBatch(1) ||
		!reflect.DeepEqual(p.Cycle.Constraints, want) || !reflect.DeepEqual(p.Counterparts, []ids.ItemID{unitB, unitA}) {
		t.Fatalf("proposal %+v (%v), want batch 1 with the waits of both results", p, ok)
	}
	second.Prepared.Checks = []core.ConstraintCheck{{Key: core.CheckBatch(1), Cycle: true, CycleItems: []ids.ItemID{unitA, unitB}}}
	got := decideQueue(t, s, inputCollated, second)
	for _, l := range got.Ledger {
		if w, ok := l.(port.StartWait); ok {
			t.Errorf("wait %+v registered, want none: the waits make a cycle", w)
		}
	}
	if bs := batchWrites(got.Flow); len(bs) != 1 || bs[0].Batch.Stage != flow.BatchFailed || !reflect.DeepEqual(bs[0].Batch.Failed, []ids.ItemID{unitA, unitB}) {
		t.Errorf("batch writes %+v, want batch 1 failed for both units", bs)
	}
}
