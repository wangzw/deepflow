package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// OpenHold is one unreleased hold of an item with what the engine recorded
// about it.
type OpenHold struct {
	// ID identifies the hold in the ledger (搁置).
	ID port.HoldID
	// Reason is why the hold was placed (搁置).
	Reason flow.HoldReason
	// Mark is the engine's mark of a unit's hold; a task's holds have none
	// (单元的引擎记录).
	Mark core.HoldMark
}

// Effect returns what the hold does (design-flow "停下来的办法", the table of
// the reasons of a unit's holds).
func (h OpenHold) Effect() core.HoldEffect { return core.HoldEffectOf(h.Reason, h.Mark) }

// HoldSet is the unreleased holds of one item, in the ledger's order.
type HoldSet []OpenHold

// Holds returns the unreleased holds of item, a unit or a task, each with the
// mark the unit's engine record keeps for it. It is empty for an item the
// snapshot does not hold.
func Holds(s *core.Snapshot, item ids.ItemID) HoldSet {
	var (
		holds []port.Hold
		marks map[port.HoldID]core.HoldMark
	)
	if u := s.Units[item]; u != nil {
		holds, marks = u.Ledger.Holds, u.Flow.Engine.Holds
	} else if t := s.Tasks[item]; t != nil {
		holds = t.Ledger.Holds
	}
	var set HoldSet
	for _, h := range holds {
		if h.ReleasedAt == nil {
			set = append(set, OpenHold{ID: h.ID, Reason: flow.HoldReason(h.Reason), Mark: marks[h.ID]})
		}
	}
	return set
}

// Has reports whether the set has a hold of reason.
func (h HoldSet) Has(reason flow.HoldReason) bool {
	return slices.ContainsFunc(h, func(o OpenHold) bool { return o.Reason == reason })
}

// Except returns the holds of the set whose reason is not reason.
func (h HoldSet) Except(reason flow.HoldReason) HoldSet {
	return slices.DeleteFunc(slices.Clone(h), func(o OpenHold) bool { return o.Reason == reason })
}
