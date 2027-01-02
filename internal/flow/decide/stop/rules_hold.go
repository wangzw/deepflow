package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowHoldTask    = "design-flow#任务的判定表|搁置条目"
	rowReleaseTask = "design-flow#任务的判定表|解除条目"
	rowReleaseUnit = "design-flow#停下来的办法|解除条目"
	rowTaskHold    = "design-flow#停下来的办法|一条搁置解除"
)

// openUnits returns the units of task that have not ended, in identifier
// order.
func openUnits(s *core.Snapshot, task ids.ItemID) []ids.ItemID {
	var units []ids.ItemID
	for id, u := range s.Units {
		if state, err := s.UnitState(id); err == nil && u.Ledger.Task == task && state != flow.UnitEnded {
			units = append(units, id)
		}
	}
	slices.Sort(units)
	return units
}

// holdTask is the row 搁置条目 of the task table. For a task that is open
// it holds the task, stops its architect's runs and its units' runs, and
// asks train to hold its units on train, unless the task is paused already;
// otherwise it refuses with refusal.
func holdTask(open bool, refusal string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p := core.Plan{Row: rowHoldTask, Verdict: core.VerdictApply}
		if !open {
			p.Flow = notApplied(in, refusal)
			return p
		}
		task := ids.ItemID(object.ID)
		if !Holds(s, task).Has(flow.HoldUserPause) {
			PlaceHold(s, task, flow.HoldUserPause, core.HoldMark{}, InputKey(in), byOf(in, "pause the task"), "").AppendTo(&p)
			p.Actions = append(p.Actions, StopRuns(s, object)...)
			for _, unit := range openUnits(s, task) {
				p.Actions = append(p.Actions, StopRuns(s, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})...)
				TrainHoldEffects(s, unit, true, InputKey(in)).AppendTo(&p)
			}
		}
		p.Flow = append(p.Flow, applied(in)...)
		return p
	}
}

// userPauses returns the releases of the open user-pause holds of item.
func userPauses(s *core.Snapshot, item ids.ItemID, by port.By) []port.LedgerWrite {
	var out []port.LedgerWrite
	for _, h := range Holds(s, item) {
		if h.Reason == flow.HoldUserPause {
			out = append(out, port.ReleaseHold{Hold: h.ID, By: by})
		}
	}
	return out
}

// releaseTask is the row 解除条目 of the task table: the task's user pause is
// released in the states that can have one, and nothing changes in the
// others.
func releaseTask(open bool) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p := core.Plan{Row: rowReleaseTask, Verdict: core.VerdictApply}
		if open {
			p.Ledger = userPauses(s, ids.ItemID(object.ID), byOf(in, "release the pause of the task"))
		}
		p.Flow = applied(in)
		return p
	}
}

// releaseUnit is the input 解除条目 about a unit: its own user pause is
// released, and an ended unit refuses. Train is asked to release when the
// release is read.
func releaseUnit(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowReleaseUnit, Verdict: core.VerdictApply}
	unit := ids.ItemID(object.ID)
	if state, err := s.UnitState(unit); err == nil && state == flow.UnitEnded {
		p.Flow = notApplied(in, ReasonUnitEnded)
		return p
	}
	p.Ledger = userPauses(s, unit, byOf(in, "release the pause of the unit"))
	p.Flow = applied(in)
	return p
}

// taskHoldReleased is the input 一条搁置解除 about a task: train is asked to
// release each unit of the task on train that no hold holds any more.
func taskHoldReleased(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowTaskHold, Verdict: core.VerdictApply}
	for _, unit := range openUnits(s, ids.ItemID(object.ID)) {
		if !TrainHoldWanted(s, unit) {
			TrainHoldEffects(s, unit, false, InputKey(in)).AppendTo(&p)
		}
	}
	return p
}
