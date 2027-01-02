package review

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// collated is the rule of 对照新计划的结论 for a unit that has not ended.
// Whatever the conclusion, the new plan counts as handed to the engineer; a
// conclusion is not adopted while the engineer waits for an answer, nor when
// its run did not compare the current version (comparedVersion), and then
// the next step hands the current version again.
func collated(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	unit := ids.ItemID(o.ID)
	u := s.Units[unit]
	if !ok || u == nil {
		return stall(rowCollation, "the input is not the end of a collation run about a unit the snapshot holds")
	}
	p := core.Plan{Row: rowCollation, Verdict: core.VerdictApply, Flow: dispatch.Returned(s, in)}
	var needed bool
	switch run.Result.(type) {
	case *kinds.EngineerNoRework:
	case *kinds.EngineerRework:
		needed = true
	default:
		return stall(rowCollation, "the result of the collation run is neither no rework nor rework")
	}
	if comparedVersion(s, u, run.Session) != u.Ledger.Current || awaitsAnswers(u) {
		return p
	}
	rec := u.Flow.Engine
	rec.HandedPlanVersion = u.Ledger.Current
	p.Flow = append(p.Flow, core.EngineRecordWrite{Unit: unit, Record: rec})
	by := engineBy(run.Run, "the engineer compared the new plan")
	hold, held := openHold(u, flow.HoldAwaitingReReview)
	switch {
	case needed:
		collationRework(s, u, unit, hold, held, by, &p)
	case inReview(s, unit):
		if sub := validSubmission(u); sub != nil && sub.PlanVersion != u.Ledger.Current {
			p.Ledger = append(p.Ledger, port.RepointSubmission{Submission: sub.ID, PlanVersion: u.Ledger.Current, By: by})
		}
	case !held:
		placeHold(s, unit, flow.HoldAwaitingReReview, core.HoldMark{}, by).AppendTo(&p)
	}
	return p
}

// comparedVersion returns the plan version a run of session compared: while
// the unit's start of the engineer is unfinished, the one that start's brief
// hands over, as the run may end before the start's result is processed;
// otherwise the one the session's done start recorded. It is 0 for a session
// the snapshot lacks.
func comparedVersion(s *core.Snapshot, u *core.UnitView, session ids.SessionID) int {
	v := s.Sessions[session]
	switch {
	case v == nil:
		return 0
	case u.Flow.Advancing != nil && u.Flow.Advancing.Kind == core.ActionStartEngineer:
		return v.StartingPlanVersion
	}
	return v.PlanVersion
}

// collationRework adds the writes of a conclusion that the unit has to be
// reworked: the rework itself, or for a unit with train the mark for the
// rework, the release of the hold for the re-review, and the reason for the
// engineer.
func collationRework(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, hold port.Hold, held bool, by port.By, p *core.Plan) {
	if withTrain(s, unit) {
		p.Flow = append(p.Flow, markRework(u, unit))
	} else {
		p.Ledger = append(p.Ledger, port.RecordEvent{Item: unit, Payload: port.Reworked{}, By: by})
	}
	if held {
		p.Ledger = append(p.Ledger, releaseHold(hold, by))
	}
	p.Flow = append(p.Flow, engineerItem(unit, flow.EngineerItemReworkReason, s.Now))
}

// collatedAfterEnd is the rule of 对照新计划的结论 for a unit that ended: a
// landed unit that needs rework puts the matter in its task's queue, and
// nothing else is registered.
func collatedAfterEnd(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	unit := ids.ItemID(o.ID)
	u := s.Units[unit]
	if !ok || u == nil {
		return stall(rowCollationEnded, "the input is not the end of a collation run about a unit the snapshot holds")
	}
	p := core.Plan{Row: rowCollationEnded, Verdict: core.VerdictApply, Flow: dispatch.Returned(s, in)}
	if _, needed := run.Result.(*kinds.EngineerRework); needed && u.Ledger.Status == port.StatusLanded {
		p.Flow = append(p.Flow, queueEntry(u.Ledger.Task, flow.OriginEndedWithOpenPlan, unit, s.Now))
	}
	return p
}

func inReview(s *core.Snapshot, unit ids.ItemID) bool {
	state, err := s.UnitState(unit)
	return err == nil && state == flow.UnitInReview
}

func validSubmission(u *core.UnitView) *port.Submission {
	for i := range u.Ledger.Submissions {
		if u.Ledger.Submissions[i].ID == u.Ledger.ValidSubmission {
			return &u.Ledger.Submissions[i]
		}
	}
	return nil
}

// awaitsAnswers reports whether the unit has a question without an answer,
// an answer that has not reached the engineer, or a pending item the
// engineer raised that is not answered.
func awaitsAnswers(u *core.UnitView) bool {
	answered := make(map[string]bool)
	for _, d := range u.Flow.Deliveries {
		if d.Kind == core.DeliveryAnswer {
			if !d.Delivered {
				return true
			}
			answered[d.Ref] = true
		}
	}
	for _, d := range u.Flow.Deliveries {
		if d.Kind == core.DeliveryQuestion && !answered[d.Ref] {
			return true
		}
	}
	for _, v := range u.Ledger.Pendings {
		if v.Raiser != "" && !v.Answered && !v.Withdrawn {
			return true
		}
	}
	return false
}
