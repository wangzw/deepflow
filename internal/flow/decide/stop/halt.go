package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Halt returns the writes that halt unit until a plan version after version
// after is registered: the halted hold waiting for it, the stop of the
// unit's runs and the train hold, as design-flow "停下来的办法" says for the
// unit's state. An open halted hold is re-targeted with UpdateHold instead of
// a second one placed. It is empty for a unit that has ended or that the
// snapshot lacks. Input is the identity of the input that halts the unit,
// for TrainHoldEffects.
func Halt(s *core.Snapshot, unit ids.ItemID, after int, input string, by port.By) core.Fragment {
	if state, err := s.UnitState(unit); err != nil || state == flow.UnitEnded {
		return core.Fragment{}
	}
	awaiting := port.HoldAwaiting{Change: core.HaltAwaiting{AfterPlan: after}.Change()}
	holds := Holds(s, unit)
	i := slices.IndexFunc(holds, func(h OpenHold) bool { return h.Reason == flow.HoldHalted })
	if i < 0 {
		return PlaceHolds(s, unit, input, by, HoldSpec{Reason: flow.HoldHalted, Awaiting: awaiting})
	}
	f := core.Fragment{Ledger: []port.LedgerWrite{port.UpdateHold{Hold: holds[i].ID, Awaiting: awaiting, By: by}}}
	f.Actions = StopRuns(s, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})
	g := TrainHoldEffects(s, unit, true, input)
	f.Flow = append(f.Flow, g.Flow...)
	f.Actions = append(f.Actions, g.Actions...)
	return f
}
