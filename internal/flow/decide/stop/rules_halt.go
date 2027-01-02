package stop

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowHalt         = "design-flow#各状态通用的规定|叫停单元"
	rowHold         = "design-flow#各状态通用的规定|搁置条目"
	rowHoldReleased = "design-flow#各状态通用的规定|一条搁置解除"
	rowLateStop     = "design-flow#迟到或重复的输入|叫停单元、让单元下车、搁置条目、一条搁置解除"
)

// haltUnit is the row 叫停单元 of the general table, for the architect's
// result and the user's control. The hold waits for a plan registered after
// the versions that exist before the input; a plan returned in the same
// result is not one of them. Only a unit that has a registered plan gets
// the entry that asks the architect for a new one.
func haltUnit(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowHalt, Verdict: core.VerdictApply}
	unit := ids.ItemID(object.ID)
	if u := s.Units[unit]; u != nil {
		Halt(s, unit, planBefore(u, in.At), InputKey(in), byOf(in, "halt the unit until a new plan")).AppendTo(&p)
		if len(u.Ledger.Versions) > 0 && !planReturned(in, unit) && !planLimited(u) &&
			!newPlanQueued(s.Tasks[u.Ledger.Task], unit) {
			entry := core.QueueEntry{Origin: flow.OriginNewPlanAfterHalt, Units: []ids.ItemID{unit}, Since: s.Now}
			p.Flow = append(p.Flow, core.QueueWrite{Task: u.Ledger.Task, Entry: entry})
		}
	}
	p.Flow = append(p.Flow, applied(in)...)
	return p
}

// planBefore returns the latest plan version of u registered before at.
func planBefore(u *core.UnitView, at time.Time) int {
	var latest int
	for _, v := range u.Ledger.Versions {
		if v.RegisteredAt.Before(at) {
			latest = max(latest, v.Version)
		}
	}
	return latest
}

// planReturned reports whether in is an architect's result that returns a
// plan for unit.
func planReturned(in core.Input, unit ids.ItemID) bool {
	r, ok := in.Payload.(core.RunInput)
	if !ok {
		return false
	}
	res, ok := r.Result.(*kinds.ArchitectResult)
	return ok && slices.ContainsFunc(res.Plans, func(f kinds.PlanFile) bool { return f.Unit == unit })
}

// planLimited reports whether u has a dependency that limits the writing of
// its plan and is not met.
func planLimited(u *core.UnitView) bool {
	return slices.ContainsFunc(u.Ledger.Dependencies, func(d port.DependencyValue) bool {
		return d.Dependency.Blocks == port.BlocksPlan && d.Value != port.ConstraintValueMet
	})
}

// newPlanQueued reports whether the queue of t holds, waiting or handed to
// a run, the entry that asks for a new plan for unit.
func newPlanQueued(t *core.TaskView, unit ids.ItemID) bool {
	return t != nil && slices.ContainsFunc(t.Queue, func(e core.QueueEntry) bool {
		return e.Origin == flow.OriginNewPlanAfterHalt && slices.Contains(e.Units, unit)
	})
}

// holdUnit is the row 搁置条目 of the general table: a user-pause hold
// unless the unit has one open.
func holdUnit(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowHold, Verdict: core.VerdictApply}
	unit := ids.ItemID(object.ID)
	if !Holds(s, unit).Has(flow.HoldUserPause) {
		PlaceHold(s, unit, flow.HoldUserPause, core.HoldMark{}, InputKey(in), byOf(in, "pause the unit"), "").AppendTo(&p)
	}
	p.Flow = append(p.Flow, applied(in)...)
	return p
}

// holdReleased is the row 一条搁置解除 of the general table. It registers
// nothing; once no hold that holds train remains it asks train to release.
func holdReleased(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowHoldReleased, Verdict: core.VerdictApply}
	unit := ids.ItemID(object.ID)
	if !TrainHoldWanted(s, unit) {
		TrainHoldEffects(s, unit, false, InputKey(in)).AppendTo(&p)
	}
	return p
}

// lateStop is the late row of the inputs that stop a unit, for a unit that
// has ended: a control is not applied, another input changes nothing.
func lateStop(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if _, ok := in.Payload.(core.ControlInput); !ok {
		return core.Plan{Row: rowLateStop, Verdict: core.VerdictDiscard}
	}
	return core.Plan{Row: rowLateStop, Verdict: core.VerdictApply, Flow: notApplied(in, ReasonUnitEnded)}
}
