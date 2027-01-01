package plans

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons the engine gives the ledger for the writes of these rules.
const (
	reasonActivated = "the unit's new plan version took effect"
	reasonFailed    = "the unit's new plan version did not pass"
	reasonWait      = "the dispatcher concluded the unit starts after the counterpart"
	reasonWaitKept  = "the halt is kept until the unit's waits have passed"
	reasonReReview  = "the new current plan version has not been re-reviewed"
	reasonConflict  = "the dispatcher found a definition conflict"
	reasonSettled   = "the plan changes awaited are settled"
	reasonWithdrawn = "the architect withdrew the unit's plan"
	reasonContinue  = "the architect keeps the unit's current plan"
)

// writes gathers the ledger and flow writes of one rule, releasing each hold
// once.
type writes struct {
	ledger   []port.LedgerWrite
	flow     []core.FlowWrite
	released map[port.HoldID]bool
}

func (w *writes) release(h port.HoldID, reason string) {
	if w.released[h] {
		return
	}
	if w.released == nil {
		w.released = make(map[port.HoldID]bool)
	}
	w.released[h] = true
	w.ledger = append(w.ledger, port.ReleaseHold{Hold: h, By: engine(reason)})
}

func (w *writes) plan(row string) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: w.ledger, Flow: w.flow}
}

func engine(reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason}
}

// activated is the rule of the cells of 新版本成为当前版本. No input reaches
// it: the rule deciding a batch applies it to a passing member, on a snapshot
// whose batch holds the member and its note; a unit in no batch, or whose
// version there is neither pending nor failed, gets a discard.
func activated(s *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	row, u, state := cell(s, unit, inputActivated)
	b, v, ok := deciding(s, u)
	if !ok {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	var w writes
	w.ledger = append(w.ledger, port.RecordEvent{Item: unit, Payload: port.PlanActivated{Version: v.Version}, By: engine(reasonActivated)})
	n, _ := noteOf(b, unit)
	wait := n.Conclusion == kinds.PlanConclusionWait
	if wait {
		for _, c := range n.On {
			w.ledger = append(w.ledger, port.StartWait{Unit: unit, On: c, By: engine(reasonWait)})
		}
	}
	keep := wait && slices.Contains(startedStates, state)
	for _, h := range u.Ledger.Holds {
		switch {
		case h.ReleasedAt != nil:
		case h.Reason == string(flow.HoldDefinitionConflict):
			w.release(h.ID, reasonActivated)
		case h.Reason != string(flow.HoldHalted) || !haltLifted(h, v):
		case keep:
			awaiting := port.HoldAwaiting{Change: core.HaltAwaiting{Waits: true}.Change()}
			w.ledger = append(w.ledger, port.UpdateHold{Hold: h.ID, Awaiting: awaiting, By: engine(reasonWaitKept)})
		default:
			w.release(h.ID, reasonActivated)
		}
	}
	if reReviewDue(u, state) {
		w.ledger = append(w.ledger, port.PlaceHold{Item: unit, Reason: string(flow.HoldAwaitingReReview), By: engine(reasonReReview)})
	}
	if l, ok := latest(u.Ledger.Versions); ok && l.Version == v.Version {
		settle(s, unit, &w)
	}
	return w.plan(row)
}

// failed is the rule of the cells of 新版本没有通过, applied like activated to
// a failing member; only the rule of the batch's first failing unit queues
// the batch's entry.
func failed(s *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	row, u, _ := cell(s, unit, inputFailed)
	b, v, ok := deciding(s, u)
	if !ok {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	n, noted := noteOf(b, unit)
	failure, reason := port.PlanFailureValidation, strings.Join(b.Reasons, "; ")
	if noted || b.Stage == flow.BatchCollating {
		failure = port.PlanFailureComparison
	}
	if noted && n.Conclusion != kinds.PlanConclusionStart && n.Conclusion != kinds.PlanConclusionWait {
		reason = string(n.Conclusion)
		if n.Explanation != "" {
			reason += ": " + n.Explanation
		}
	}
	if reason == "" {
		reason = "the batch did not pass"
	}
	var w writes
	w.ledger = append(w.ledger, port.RecordEvent{Item: unit, Payload: port.PlanFailed{
		Version: v.Version, Failure: failure, Reason: reason,
	}, By: engine(reasonFailed)})
	if f := failing(b); f[0] == unit {
		w.flow = append(w.flow, core.QueueWrite{Task: b.Task, Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: f, Since: s.Now,
		}})
	}
	if noted && n.Conclusion == kinds.PlanConclusionConflict {
		for _, c := range n.On {
			conflictHold(s, b, v, unit, c, &w)
		}
	}
	return w.plan(row)
}

// conflictHold adds the definition conflict hold between unit, whose version
// v failed, and c, on c only when c can hold it. Of two members that failed
// on a conflict with each other, the smaller identifier's rule writes it.
func conflictHold(s *core.Snapshot, b core.Batch, v port.PlanVersion, unit, c ids.ItemID, w *writes) {
	if cn, ok := noteOf(b, c); ok && c < unit && slices.Contains(failing(b), c) &&
		cn.Conclusion == kinds.PlanConclusionConflict && slices.Contains(cn.On, unit) {
		return
	}
	holder, other := unit, c
	if cu := s.Units[c]; cu != nil && cu.Ledger.Project == s.Project && !cu.Ledger.Status.Ended() {
		if l, ok := latest(cu.Ledger.Versions); ok && l.RegisteredAt.After(v.RegisteredAt) {
			holder, other = c, unit
		}
	}
	if hu := s.Units[holder]; hu != nil && slices.ContainsFunc(hu.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldDefinitionConflict) && h.Counterpart == other
	}) {
		return
	}
	w.ledger = append(w.ledger, port.PlaceHold{
		Item: holder, Reason: string(flow.HoldDefinitionConflict), Counterpart: other, By: engine(reasonConflict),
	})
}

func cell(s *core.Snapshot, unit ids.ItemID, input core.TableInput) (string, *core.UnitView, flow.UnitState) {
	state, err := s.UnitState(unit)
	if err == nil && state == flow.UnitPlanPending {
		return rowPending + string(input), s.Units[unit], state
	}
	return rowGeneral + string(input), s.Units[unit], state
}

// deciding returns the batch holding u and u's version there.
func deciding(s *core.Snapshot, u *core.UnitView) (core.Batch, port.PlanVersion, bool) {
	if u == nil {
		return core.Batch{}, port.PlanVersion{}, false
	}
	for _, b := range s.ProjectView.Batches {
		for _, m := range b.Members {
			if m.Unit != u.Ledger.ID {
				continue
			}
			for _, v := range u.Ledger.Versions {
				if v.Version == m.Version && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed) {
					return b, v, true
				}
			}
			return core.Batch{}, port.PlanVersion{}, false
		}
	}
	return core.Batch{}, port.PlanVersion{}, false
}

// noteOf returns the dispatcher's conclusion on unit; a note that holds only
// the unit's depth is not one.
func noteOf(b core.Batch, unit ids.ItemID) (core.MemberNote, bool) {
	i := slices.IndexFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == unit && n.Conclusion != "" })
	if i < 0 {
		return core.MemberNote{}, false
	}
	return b.Notes[i], true
}

// failing returns Failed, or every member when Failed is empty.
func failing(b core.Batch) []ids.ItemID {
	if len(b.Failed) > 0 {
		return b.Failed
	}
	units := make([]ids.ItemID, len(b.Members))
	for i, m := range b.Members {
		units[i] = m.Unit
	}
	return units
}

// haltLifted reports whether v lifts the halt hold h; a hold without a
// core.HaltAwaiting text is lifted by a version registered since its placing.
func haltLifted(h port.Hold, v port.PlanVersion) bool {
	if a, ok := core.ParseHaltAwaiting(h.Awaiting.Change); ok {
		return !a.Waits && v.Version > a.AfterPlan
	}
	return !v.RegisteredAt.Before(h.PlacedAt)
}

func reReviewDue(u *core.UnitView, state flow.UnitState) bool {
	switch {
	case state != flow.UnitApproved && state != flow.UnitOnTrain && state != flow.UnitHandlingTrainReport,
		u.Flow.Train != nil && u.Flow.Train.Rework:
		return false
	}
	return !slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldAwaitingReReview)
	})
}

func latest(versions []port.PlanVersion) (port.PlanVersion, bool) {
	var l port.PlanVersion
	for _, v := range versions {
		if v.Version > l.Version {
			l = v
		}
	}
	return l, l.Version > 0
}
