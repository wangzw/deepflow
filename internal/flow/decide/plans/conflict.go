package plans

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// conflictEntries queues each definition conflict a failing member of b
// concluded to the architect of the unit whose plan was written later, once
// for a pair.
func conflictEntries(s *core.Snapshot, b core.Batch, w *writes) {
	seen := make(map[[2]ids.ItemID]bool)
	for _, unit := range b.Failed {
		n, ok := noteOf(b, unit)
		if !ok || n.Conclusion != kinds.PlanConclusionConflict {
			continue
		}
		for _, c := range n.On {
			holder, other := later(s, b, unit, c)
			pair := [2]ids.ItemID{min(holder, other), max(holder, other)}
			if seen[pair] {
				continue
			}
			seen[pair] = true
			w.flow = append(w.flow, core.QueueWrite{Task: s.Units[holder].Ledger.Task, Entry: core.QueueEntry{
				Origin: flow.OriginDefinitionConflict, Units: []ids.ItemID{holder, other}, Since: s.Now,
			}})
		}
	}
}

// later returns the unit of the conflict between member unit of b and c
// whose plan was written later, then the other, as the conflict's hold is
// placed: c only when it is a unit of the project that has not ended and
// whose latest version was registered after unit's version in b.
func later(s *core.Snapshot, b core.Batch, unit, c ids.ItemID) (ids.ItemID, ids.ItemID) {
	cu := s.Units[c]
	if cu == nil || cu.Ledger.Project != s.Project || cu.Ledger.Status.Ended() {
		return unit, c
	}
	var registered time.Time
	if i := slices.IndexFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == unit }); i >= 0 {
		for _, v := range s.Units[unit].Ledger.Versions {
			if v.Version == b.Members[i].Version {
				registered = v.RegisteredAt
			}
		}
	}
	if l, ok := latest(cu.Ledger.Versions); ok && l.RegisteredAt.After(registered) {
		return c, unit
	}
	return unit, c
}

// counterpartEnded is the rule of the cells of 定义冲突的对方结束. A
// counterpart cancelled or completed without commits ends the conflict: the
// queued conflict entry is withdrawn and the unit's note handled, so its
// batch is formed again and collated. A landed counterpart leaves the entry
// for the architect, and a conflict already settled registers nothing.
func counterpartEnded(s *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	row := rowGeneral + string(inputEnded)
	u := s.Units[unit]
	if u == nil {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	var w writes
	ended := false
	for _, h := range u.Ledger.Holds {
		c := s.Units[h.Counterpart]
		if h.ReleasedAt != nil || h.Reason != string(flow.HoldDefinitionConflict) || c == nil ||
			(c.Ledger.Status != port.StatusCancelled && c.Ledger.Status != port.StatusCompleted) {
			continue
		}
		ended = true
		if t := s.Tasks[u.Ledger.Task]; t != nil {
			for _, e := range t.Queue {
				if e.Origin == flow.OriginDefinitionConflict && e.Taken == "" && slices.Contains(e.Units, unit) && slices.Contains(e.Units, h.Counterpart) {
					w.flow = append(w.flow, core.QueueWrite{Task: t.Ledger.ID, Entry: e, Removed: true})
				}
			}
		}
	}
	if ended {
		for _, b := range handled(s, []ids.ItemID{unit}, nil) {
			w.flow = append(w.flow, b)
		}
	}
	return w.plan(row)
}

// lateChange is the rule of the late cells of 改优先级, 修改单元, 交回新计划
// and 收回计划: the change to an ended unit is not adopted. The user is told
// the unit has ended; an architect's goes back to its queue.
func lateChange(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	var w writes
	switch p := in.Payload.(type) {
	case core.ControlInput:
		w.flow = append(w.flow, core.ControlResultWrite{
			Control: p.Request.ID, Reply: flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the unit has ended"},
		})
	case core.RunInput:
		if u := s.Units[unit]; u != nil {
			w.flow = append(w.flow, core.QueueWrite{Task: resultTask(s, in, u), Entry: core.QueueEntry{
				Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unit}, Since: s.Now,
			}})
		}
	}
	return w.plan(rowLateChanges)
}
