package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// trainRecordOf returns the train record of unit when train can be asked to
// hold or release it: the unit is on train or handling a train report, has a
// record and is not being taken off.
func trainRecordOf(s *core.Snapshot, unit ids.ItemID) *core.TrainRecord {
	u := s.Units[unit]
	if u == nil || u.Flow.Train == nil || u.Flow.Train.Unboard != core.UnboardNone {
		return nil
	}
	if state, err := s.UnitState(unit); err != nil || (state != flow.UnitOnTrain && state != flow.UnitHandlingTrainReport) {
		return nil
	}
	return u.Flow.Train
}

// TrainHoldWanted reports whether train is to hold unit: the unit is on train
// or handling a train report, no unboarding is asked, and it has a hold that
// holds train or its task is paused by the user (design-flow "停下来的办法",
// the table of the reasons of a unit's holds).
func TrainHoldWanted(s *core.Snapshot, unit ids.ItemID) bool {
	if trainRecordOf(s, unit) == nil {
		return false
	}
	return core.UserPaused(s, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}) ||
		slices.ContainsFunc(Holds(s, unit), func(h OpenHold) bool { return h.Effect().HoldsTrain })
}

// TrainHoldEffects returns the writes that bring train's hold of unit to what
// wanted says, or nothing. Wanted asks train to hold a unit it does not hold.
// Not wanted asks it to release a unit whose hold was yielded, unless the
// unit is to be taken off, is decided for rework or waits for other items:
// its worktree is handed over by the unboarding instead. While a release is
// asked, or once unboarding is asked, it asks for nothing. The record is
// written whole with the new Hold. The kinds do not advance the unit, so the
// action's key comes from input, the identity of the input that asks, and
// the unit: a replayed input keeps the key and another input gets another.
func TrainHoldEffects(s *core.Snapshot, unit ids.ItemID, wanted bool, input string) core.Fragment {
	rec := trainRecordOf(s, unit)
	if rec == nil {
		return core.Fragment{}
	}
	var kind core.ActionKind
	var next core.TrainHold
	switch {
	case wanted && rec.Hold == core.TrainHoldNone:
		kind, next = core.ActionHoldOnTrain, core.TrainHoldAsked
	case !wanted && rec.Hold == core.TrainHoldYielded && !rec.Rework && !WaitsOnOthers(s, unit):
		kind, next = core.ActionReleaseOnTrain, core.TrainHoldReleaseAsked
	default:
		return core.Fragment{}
	}
	object := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	out := *rec
	out.Hold = next
	return core.Fragment{
		Flow: []core.FlowWrite{core.TrainRecordWrite{Unit: unit, Record: out}},
		Actions: []core.Action{{
			Kind:    kind,
			Project: s.Project,
			Object:  object,
			Key:     ids.IdempotencyKey(string(kind) + "/" + string(unit) + "/" + input),
		}},
	}
}
