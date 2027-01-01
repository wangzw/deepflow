package plans

import (
	"cmp"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// withdrawn is the rule of the cells of 收回计划. A started unit's withdrawal
// goes back to the architect that returned it, or else to the unit's task's.
func withdrawn(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	row := rowGeneral + string(inputWithdrawn)
	var w writes
	state, err := s.UnitState(unit)
	if err != nil {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	u := s.Units[unit]
	if slices.Contains(startedStates, state) {
		w.flow = append(w.flow, core.QueueWrite{Task: resultTask(s, in, u), Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unit}, Since: s.Now,
		}})
		return w.plan(row)
	}
	invalidate(u, port.PlanInvalidationWithdrawn, reasonWithdrawn, &w, func(v port.PlanVersion) bool {
		return v.State != port.PlanVersionStateInvalidated
	})
	leaveBatch(s, unit, &w)
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt == nil && h.Reason == string(flow.HoldDefinitionConflict) {
			w.release(h.ID, reasonWithdrawn)
		}
	}
	settle(s, unit, &w)
	return w.plan(row)
}

// ContinueAsPlanned returns the writes of an architect's conclusion to keep
// unit's current plan: its newer pending and failed versions invalidated, its
// definition conflict holds and the halt holds that wait for a plan
// released, the unit out of its batch and its change settled. It returns
// nothing for a unit s does not hold or that has ended.
func ContinueAsPlanned(s *core.Snapshot, unit ids.ItemID) ([]port.LedgerWrite, []core.FlowWrite) {
	u := s.Units[unit]
	if u == nil || u.Ledger.Status.Ended() {
		return nil, nil
	}
	var w writes
	invalidate(u, port.PlanInvalidationContinueAsPlanned, reasonContinue, &w, func(v port.PlanVersion) bool {
		return v.Version > u.Ledger.Current && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed)
	})
	for _, h := range u.Ledger.Holds {
		a, parsed := core.ParseHaltAwaiting(h.Awaiting.Change)
		halt := h.Reason == string(flow.HoldHalted) && (!parsed || !a.Waits)
		if h.ReleasedAt == nil && (halt || h.Reason == string(flow.HoldDefinitionConflict)) {
			w.release(h.ID, reasonContinue)
		}
	}
	leaveBatch(s, unit, &w)
	settle(s, unit, &w)
	return w.ledger, w.flow
}

func invalidate(u *core.UnitView, why port.PlanInvalidation, reason string, w *writes, which func(port.PlanVersion) bool) {
	vs := slices.SortedFunc(slices.Values(u.Ledger.Versions), func(a, b port.PlanVersion) int { return cmp.Compare(a.Version, b.Version) })
	for _, v := range vs {
		if which(v) {
			w.ledger = append(w.ledger, port.RecordEvent{
				Item: u.Ledger.ID, Payload: port.PlanInvalidated{Version: v.Version, Invalidation: why}, By: engine(reason),
			})
		}
	}
}

func leaveBatch(s *core.Snapshot, unit ids.ItemID, w *writes) {
	for _, b := range s.ProjectView.Batches {
		if !slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == unit }) {
			continue
		}
		b.Members = slices.DeleteFunc(slices.Clone(b.Members), func(m flow.BatchUnit) bool { return m.Unit == unit })
		b.Failed = slices.DeleteFunc(slices.Clone(b.Failed), func(f ids.ItemID) bool { return f == unit })
		b.Notes = slices.DeleteFunc(slices.Clone(b.Notes), func(n core.MemberNote) bool { return n.Unit == unit })
		w.flow = append(w.flow, core.BatchWrite{Batch: b})
	}
}

func resultTask(s *core.Snapshot, in core.Input, u *core.UnitView) ids.ItemID {
	if r, ok := in.Payload.(core.RunInput); ok {
		if v := s.Sessions[r.Session]; v != nil && v.Role == port.SessionKindArchitect && v.Object.Kind == core.ObjectTask {
			return ids.ItemID(v.Object.ID)
		}
	}
	return u.Ledger.Task
}
