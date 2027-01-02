package unitwork

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const textCheck = "engineer 交回了可以送审或报告，或 architect 驳回了退回的全部问题，还没有核对"

func registerCheck(r *core.Rules) error {
	if err := r.UnitNext.Add(flow.UnitImplementing, 11, row(headingNext, textCheck), checkRow); err != nil {
		return err
	}
	at := row(headingImplementing, string(inSubmitOrReport))
	if err := r.Units.Add(inSubmitOrReport, flow.UnitImplementing, core.WhereOwn, at, submitOrReportRule(at)); err != nil {
		return err
	}
	at = row(headingImplementing, string(inCheckResult))
	if err := r.Units.Add(inCheckResult, flow.UnitImplementing, core.WhereOwn, at, checkResultRule(at)); err != nil {
		return err
	}
	states := append(append([]flow.UnitState{flow.UnitAwaitingStart}, statesBeforeStart...), statesAfterStart...)
	return addCells(r, inCheckResult, core.WhereImpossible, row(headingImpossible, string(inCheckResult)), nil, states...)
}

// submitOrReportRule registers the return of an engineer's submission or
// report as waiting for its check, unless a question is unanswered or the
// session whose run returned it was not handed the current plan version. The
// session's version is read, not the engine record's: a run's outcome may be
// processed before the result of the start that began the run. While that
// start is unfinished the session may still show no version or an earlier
// start's, so the return waits and checkRow judges its version once the
// start's result is processed.
func submitOrReportRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		run, isRun := in.Payload.(core.RunInput)
		unit := ids.ItemID(object.ID)
		u := s.Units[unit]
		if !isRun || u == nil || run.Result == nil {
			return plan
		}
		kind := run.Result.ResultKind()
		if kind != kinds.KindEngineerSubmit && kind != kinds.KindEngineerReport {
			return plan
		}
		plan.Flow = append(plan.Flow, core.RunStallsCleared(object, run.Run)...)
		plan.Flow = append(plan.Flow, dispatch.Returned(s, in)...)
		v := s.Sessions[run.Session]
		if AwaitingAnswers(s, unit) || !starting(u) && (v == nil || v.PlanVersion != u.Ledger.Current) {
			return plan
		}
		rec := u.Flow.Engine
		rec.PendingReturn = &core.PendingReturn{Kind: kind, Run: run.Run, At: in.At}
		plan.Flow = append(plan.Flow, core.EngineRecordWrite{Unit: unit, Record: rec})
		return plan
	}
}

// checkResultRule registers the result of a submission check.
func checkResultRule(at string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		plan := applied(at)
		res, isResult := in.Payload.(core.ActionResultInput)
		unit := ids.ItemID(object.ID)
		u := s.Units[unit]
		if !isResult || u == nil || res.Action.Kind != core.ActionCheckSubmission {
			return plan
		}
		if res.Outcome.Status != core.StatusDone {
			plan.Flow = append(plan.Flow, core.RetryLimitStall(in)...)
			return plan
		}
		var d core.SubmissionChecked
		if json.Unmarshal(res.Outcome.Data, &d) != nil {
			return stalled(at, "a finished check-submission carries no check data")
		}
		rec := u.Flow.Engine
		rec.PendingReturn, rec.EngineCheck = nil, nil
		last, haveLast := lastSubmission(u)
		pass := d.Passed && len(u.Ledger.OpenWorkItems) == 0
		engineCheck := d.Run == ""
		var after core.Fragment
		switch {
		case d.WorkBranchGone:
			after = awaitingArchitect(s, u, rec, detailBranchGone, flow.OriginWorkBranchGone)
		case d.PlanVersion != u.Ledger.Current:
		case pass && approvable(u, d, last, haveLast):
			plan.Ledger = append(plan.Ledger, port.RecordEvent{Item: unit, Payload: port.Approved{Submission: last.ID}, By: engineBy("submission check passed unchanged")})
		case pass && !engineCheck:
			plan.Ledger = append(plan.Ledger, port.RegisterSubmission{
				Unit: unit, PlanVersion: d.PlanVersion, Commits: d.Commits, Evidence: d.Evidence,
				Report: d.Report, Export: d.Export, Size: d.Size, By: engineBy("submission check passed"),
			})
			if limit := s.ProjectView.Policy.Sizes.ChangeSize; limit > 0 && d.Size != nil && d.Size.CodeAdded+d.Size.CodeDeleted > limit {
				plan.Flow = append(plan.Flow, core.MailboxWrite{Task: u.Ledger.Task, Entry: core.MailboxEntry{
					Kind: flow.MailboxSizeExceeded, Units: []ids.ItemID{unit}, Since: s.Now,
				}})
			}
		case engineCheck:
			plan.Flow = append(plan.Flow, engineerItem(unit, flow.EngineerItemArchitectConclusion, s.Now, ""),
				engineerItem(unit, flow.EngineerItemCheckFailure, s.Now, engineCheckReason(d, pass)))
		default:
			reason := failureReason(d)
			rec.CheckFailures = append(rec.CheckFailures, core.CheckFailure{At: s.Now, Reason: reason})
			plan.Flow = append(plan.Flow, engineerItem(unit, flow.EngineerItemCheckFailure, s.Now, reason))
			if limit := s.ProjectView.Policy.Loops.SubmissionCheckFailures; limit > 0 && checkFailureRounds(s, u, rec) >= limit {
				after = loops.OnLimit(withEngine(s, unit, rec), unit, core.LoopSubmissionCheckFailures, core.HoldMark{}, s.Now, engineBy("submission check failed too often"))
			}
		}
		plan.Flow = append([]core.FlowWrite{core.EngineRecordWrite{Unit: unit, Record: rec}}, plan.Flow...)
		after.AppendTo(&plan)
		return plan
	}
}

func engineerItem(unit ids.ItemID, kind flow.EngineerItemKind, at time.Time, text string) core.EngineerItemWrite {
	return core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: kind, Since: at, Text: text}}
}
