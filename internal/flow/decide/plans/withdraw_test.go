package plans

import (
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func invalidated(unit ids.ItemID, v int, why port.PlanInvalidation, reason string) port.LedgerWrite {
	return port.RecordEvent{Item: unit, Payload: port.PlanInvalidated{Version: v, Invalidation: why}, By: engine(reason)}
}

// TestWithdrawPlanNotStarted checks that withdrawing the plan of a unit not
// started invalidates every valid version and takes the unit out of its batch.
func TestWithdrawPlanNotStarted(t *testing.T) {
	row := rowGeneral + string(inputWithdrawn)
	t.Run("awaiting start", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitAwaitingStart,
				versions(version(1, port.PlanVersionStateCurrent, hour(1))),
				held("h-conflict", flow.HoldDefinitionConflict, "", hour(2), unitB),
				held("h-change", flow.HoldAwaitingArchitect, changes(unitA), hour(2), ""),
			),
		)
		wantPlan(t, decide(t, s, inputWithdrawn, unitA), row, []port.LedgerWrite{
			invalidated(unitA, 1, port.PlanInvalidationWithdrawn, reasonWithdrawn),
			release("h-conflict", reasonWithdrawn),
			release("h-change", reasonSettled),
		}, nil)
	})
	t.Run("plan pending in a batch", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, versions(
				version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStateFailed, hour(2)),
				version(3, port.PlanVersionStatePending, hour(3)), version(4, port.PlanVersionStateInvalidated, hour(4)),
				version(5, port.PlanVersionStatePending, hour(5)),
			)),
			coretest.WithUnit(unitC, flow.UnitPlanPending),
			coretest.WithBatch(core.Batch{
				No: 5, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitA, 5), member(unitC, 1)},
				Failed: []ids.ItemID{unitA},
				Notes:  []core.MemberNote{note(unitA, kinds.PlanConclusionInsufficient), note(unitC, kinds.PlanConclusionStart)},
			}),
		)
		wantPlan(t, decide(t, s, inputWithdrawn, unitA), row, []port.LedgerWrite{
			invalidated(unitA, 1, port.PlanInvalidationWithdrawn, reasonWithdrawn),
			invalidated(unitA, 2, port.PlanInvalidationWithdrawn, reasonWithdrawn),
			invalidated(unitA, 3, port.PlanInvalidationWithdrawn, reasonWithdrawn),
			invalidated(unitA, 5, port.PlanInvalidationWithdrawn, reasonWithdrawn),
		}, []core.FlowWrite{core.BatchWrite{Batch: core.Batch{
			No: 5, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitC, 1)},
			Failed: []ids.ItemID{}, Notes: []core.MemberNote{note(unitC, kinds.PlanConclusionStart)},
		}}})
		if got := s.ProjectView.Batches[0].Members; len(got) != 2 {
			t.Errorf("the rule changed the snapshot's batch: members %v", got)
		}
	})
}

// TestWithdrawPlanStartedNotAdopted checks that a started unit's withdrawal is
// not adopted and goes back to the architect's queue.
func TestWithdrawPlanStartedNotAdopted(t *testing.T) {
	row := rowGeneral + string(inputWithdrawn)
	unit := func(state flow.UnitState) coretest.Option {
		return coretest.WithUnit(unitA, state, coretest.OfTask(task),
			versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(3))),
			held("h-conflict", flow.HoldDefinitionConflict, "", hour(2), unitB))
	}
	queued := func(to ids.ItemID) []core.FlowWrite {
		return []core.FlowWrite{core.QueueWrite{Task: to, Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitA}, Since: now,
		}}}
	}
	for _, state := range startedStates {
		t.Run(string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, unit(state))
			wantPlan(t, decide(t, s, inputWithdrawn, unitA), row, nil, queued(task))
		})
	}
	t.Run("the result's architect", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, unit(flow.UnitImplementing),
			coretest.WithSession(session, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(otherTask)}))
		wantPlan(t, decide(t, s, inputWithdrawn, unitA), row, nil, queued(otherTask))
	})
}

// TestContinueAsPlanned checks the writes of keeping a unit's current plan.
func TestContinueAsPlanned(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitImplementing,
			versions(
				version(1, port.PlanVersionStateInvalidated, hour(1)), version(2, port.PlanVersionStateCurrent, hour(2)),
				version(3, port.PlanVersionStateFailed, hour(3)), version(4, port.PlanVersionStatePending, hour(4)),
			),
			held("h-halt", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 2}.Change(), hour(3), ""),
			held("h-waits", flow.HoldHalted, core.HaltAwaiting{Waits: true}.Change(), hour(1), ""),
			held("h-conflict", flow.HoldDefinitionConflict, "", hour(3), unitB),
			held("h-change", flow.HoldAwaitingArchitect, changes(unitA), hour(3), ""),
		),
		coretest.WithUnit(unitB, flow.UnitPlanPending),
		coretest.WithBatch(core.Batch{
			No: 2, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitA, 4), member(unitB, 1)},
			Failed: []ids.ItemID{unitA, unitB},
		}),
	)
	ledger, flows := ContinueAsPlanned(s, unitA)
	wantWrites(t, ledger, flows, []port.LedgerWrite{
		invalidated(unitA, 3, port.PlanInvalidationContinueAsPlanned, reasonContinue),
		invalidated(unitA, 4, port.PlanInvalidationContinueAsPlanned, reasonContinue),
		release("h-halt", reasonContinue),
		release("h-conflict", reasonContinue),
		release("h-change", reasonSettled),
	}, []core.FlowWrite{core.BatchWrite{Batch: core.Batch{
		No: 2, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitB, 1)},
		Failed: []ids.ItemID{unitB},
	}}})

	t.Run("ended", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, flow.UnitEnded))
		if ledger, flows := ContinueAsPlanned(s, unitA); len(ledger)+len(flows) > 0 {
			t.Errorf("writes for an ended unit: %v, %v", ledger, flows)
		}
	})
}
