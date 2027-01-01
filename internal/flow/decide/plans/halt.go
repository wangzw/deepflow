package plans

import (
	"slices"
	"strconv"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// effects are the writes and actions of halting a unit.
type effects struct {
	ledger  []port.LedgerWrite
	actions []core.Action
}

// halt halts the started unit as design-flow "停下来的办法" says: its hold
// halted waits for a plan above version after, and the runs and the train
// hold its state needs are asked for. A unit already halted waits for the
// plan above after instead.
func halt(s *core.Snapshot, unit ids.ItemID, after int, by port.By) effects {
	u := s.Units[unit]
	var e effects
	target := port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: after}.Change()}
	i := slices.IndexFunc(u.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldHalted)
	})
	switch {
	case i < 0:
		e.ledger = append(e.ledger, port.PlaceHold{Item: unit, Reason: string(flow.HoldHalted), Awaiting: target, By: by})
	case u.Ledger.Holds[i].Awaiting != target:
		e.ledger = append(e.ledger, port.UpdateHold{Hold: u.Ledger.Holds[i].ID, Awaiting: target, By: by})
	}
	state, _ := s.UnitState(unit)
	object := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	if state == flow.UnitImplementing || state == flow.UnitInReview || state == flow.UnitHandlingTrainReport {
		for _, r := range s.RunsOf(object) {
			e.actions = append(e.actions, core.StopRunAction(s.Project, r.Session, r.ID))
		}
	}
	if state == flow.UnitOnTrain || state == flow.UnitHandlingTrainReport {
		e.actions = append(e.actions, core.Action{
			Kind: core.ActionHoldOnTrain, Project: s.Project, Object: object,
			Key: ids.IdempotencyKey("hold-on-train/" + string(unit) + "/after-" + strconv.Itoa(after)),
		})
	}
	return e
}
