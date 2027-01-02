package review

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// reReviewed is the rule of 重审的结论 for a unit with an approval. The
// conclusion counts only while the unit holds the re-review and the engineer
// compared the current plan version; otherwise the session ends and the next
// step compares or re-reviews again, in a new session: either way the
// session is recorded as concluded.
func reReviewed(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	unit := ids.ItemID(o.ID)
	if !ok || s.Units[unit] == nil {
		return stall(rowReReview, "the input is not the end of a re-review run about a unit the snapshot holds")
	}
	s = concluded(s, unit, run.Session)
	u := s.Units[unit]
	p := core.Plan{
		Row:     rowReReview,
		Verdict: core.VerdictApply,
		Flow:    dispatch.Returned(s, in),
		Actions: []core.Action{core.EndSessionAction(s.Project, run.Session)},
	}
	hold, held := openHold(u, flow.HoldAwaitingReReview)
	if held && u.Flow.Engine.HandedPlanVersion == u.Ledger.Current && run.Submission == u.Ledger.ValidSubmission {
		release := releaseHold(hold, engineBy(run.Run, "the re-review concluded"))
		switch r := run.Result.(type) {
		case *kinds.ReviewerRereviewPass:
			p.Ledger = append(p.Ledger,
				port.RepointSubmission{
					Submission: run.Submission, PlanVersion: u.Ledger.Current,
					By: runBy(run.Run, "the re-review passed the submission for the current plan"),
				},
				release)
		case *kinds.ReviewerRereviewReturn:
			reReturned(s, u, unit, run, r.Issues, release, &p)
		default:
			return stall(rowReReview, "the result of the re-review run is neither a pass nor a return")
		}
	}
	keepConcluded(s, unit, &p)
	return p
}

// reReturned adds the writes of a re-review return: the return, the rework
// when the unit is not with train, the release of the hold for the re-review,
// and who takes up the issues.
func reReturned(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, run core.RunInput, issues []kinds.Issue, release port.LedgerWrite, p *core.Plan) {
	task := u.Ledger.Task
	list, implementation := issueList(issues)
	handed := withTrain(s, unit)
	p.Ledger = append(p.Ledger, port.RecordEvent{
		Item:    unit,
		Payload: port.Returned{Submission: run.Submission, ReturnKind: port.ReturnKindReReview, Issues: list},
		By:      runBy(run.Run, "the re-review returned the submission"),
	})
	if handed {
		p.Flow = append(p.Flow, markRework(u, unit))
	} else {
		p.Ledger = append(p.Ledger, port.RecordEvent{
			Item: unit, Payload: port.Reworked{}, By: engineBy(run.Run, "the re-review returned the submission"),
		})
	}
	p.Ledger = append(p.Ledger, release)
	p.Flow = append(p.Flow, engineerItem(unit, flow.EngineerItemReworkReason, s.Now))
	mark := core.HoldMark{ReReview: true}
	atLimit := reachesLimit(s, u, unit)
	switch {
	case implementation:
		p.Flow = append(p.Flow, mailboxEntry(task, flow.MailboxReturned, unit, s.Now))
	case !atLimit:
		placeHold(s, unit, flow.HoldAwaitingArchitect, mark, engineBy(run.Run, "the return has issues of the plan or of other units")).AppendTo(p)
		p.Flow = append(p.Flow, queueEntry(task, flow.OriginReviewPlanIssues, unit, s.Now))
	}
	if atLimit {
		loops.OnLimit(s, unit, core.LoopReviewReturns, mark, s.Now, engineBy(run.Run, "the review returns reached their limit")).AppendTo(p)
	}
}
