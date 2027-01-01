package plans

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func changes(units ...ids.ItemID) string { return core.PlanChanges(units) }

// TestSettlePlanChanges checks which plan changes count as settled when
// releasing the holds that await them.
func TestSettlePlanChanges(t *testing.T) {
	releasedHold := held("h-released", flow.HoldAwaitingArchitect, changes(unitC), hour(1), "")
	s := coretest.NewSnapshot(project, now,
		// A's latest version failed; B's current version is superseded by a
		// pending one; C ended; D's latest version is current; E's is
		// invalidated.
		coretest.WithUnit(unitA, flow.UnitPlanPending,
			versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStateFailed, hour(2)))),
		coretest.WithUnit(unitB, flow.UnitImplementing,
			versions(version(2, port.PlanVersionStateCurrent, hour(1)), version(3, port.PlanVersionStatePending, hour(2)))),
		coretest.WithUnit(unitC, flow.UnitEnded),
		coretest.WithUnit(unitD, flow.UnitImplementing,
			versions(version(1, port.PlanVersionStateInvalidated, hour(1)), version(2, port.PlanVersionStateCurrent, hour(2))),
			held("h-settled", flow.HoldAwaitingArchitect, changes(unitC, unitD), hour(3), ""),
			held("h-failed", flow.HoldAwaitingArchitect, changes(unitA), hour(3), ""),
			held("h-superseded", flow.HoldAwaitingArchitect, changes(unitB, unitD), hour(3), ""),
			held("h-halt", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 1}.Change(), hour(3), ""),
			releasedHold,
			func(u *core.UnitView) {
				at := hour(4)
				u.Ledger.Holds[len(u.Ledger.Holds)-1].ReleasedAt = &at
			},
		),
		coretest.WithUnit(unitE, flow.UnitAwaitingPlan,
			versions(version(1, port.PlanVersionStateInvalidated, hour(1)))),
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(tv *core.TaskView) {
			tv.Ledger.Holds = append(tv.Ledger.Holds, port.Hold{
				ID: "h-task", Item: task, Reason: string(flow.HoldAwaitingArchitect),
				Awaiting: port.HoldAwaiting{Change: changes(unitE)}, PlacedAt: hour(3),
			})
		}),
	)
	var w writes
	settle(s, "", &w)
	wantWrites(t, w.ledger, w.flow, []port.LedgerWrite{
		release("h-settled", reasonSettled),
		release("h-task", reasonSettled),
	}, nil)

	t.Run("settled by the rule", func(t *testing.T) {
		var w writes
		settle(s, unitA, &w)
		wantWrites(t, w.ledger, w.flow, []port.LedgerWrite{release("h-failed", reasonSettled)}, nil)
	})
}

// TestSettleReleasesHeldAnswers checks that settled plan changes release the
// answers held for them and hand them over.
func TestSettleReleasesHeldAnswers(t *testing.T) {
	answer := func(owner core.ObjectRef, ref string, heldFor string) core.HeldDelivery {
		return core.HeldDelivery{Owner: owner, Delivery: core.Delivery{
			Kind: core.DeliveryAnswer, Ref: ref, Session: session, Held: true, HeldFor: heldFor,
		}}
	}
	taskRef := core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	entry := core.QueueEntry{
		No: 7, Origin: flow.OriginQuestion, Units: []ids.ItemID{unitA}, Since: hour(1),
		HeldBack: &flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: "q-3"},
	}
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitImplementing),
		coretest.WithUnit(unitB, flow.UnitImplementing),
		coretest.WithUnit(unitC, flow.UnitEnded),
		coretest.WithUnit(unitD, flow.UnitImplementing, func(u *core.UnitView) {
			u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemAnswers, Since: hour(1)}}
		}),
		coretest.WithUnit(unitE, flow.UnitPlanPending),
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(tv *core.TaskView) { tv.Queue = []core.QueueEntry{entry} }),
		coretest.WithHeldDelivery(answer(unitRef(unitA), "q-1", changes(unitC))),
		coretest.WithHeldDelivery(answer(unitRef(unitA), "q-2", changes(unitC))),
		coretest.WithHeldDelivery(answer(taskRef, "q-3", changes(unitC))),
		coretest.WithHeldDelivery(answer(unitRef(unitB), "q-4", changes(unitE))),
		coretest.WithHeldDelivery(answer(unitRef(unitD), "q-5", changes(unitC))),
	)
	released := func(item ids.ItemID, ref string) core.FlowWrite {
		return core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryAnswer, Ref: ref, Session: session}, Item: item}
	}
	letGo := entry
	letGo.HeldBack = nil
	var w writes
	settle(s, "", &w)
	wantWrites(t, w.ledger, w.flow, nil, []core.FlowWrite{
		released(unitA, "q-1"),
		core.EngineerItemWrite{Unit: unitA, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: now}},
		released(unitA, "q-2"),
		released(task, "q-3"),
		core.QueueWrite{Task: task, Entry: letGo},
		released(unitD, "q-5"),
	})
}
