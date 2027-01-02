package review

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// conclude is the rule of 评审的结论 for a unit in review. Whatever the
// conclusion, the review session ends and is recorded as concluded.
func conclude(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	unit := ids.ItemID(o.ID)
	if !ok || s.Units[unit] == nil {
		return stall(rowConclusion, "the input is not the end of a review run about a unit the snapshot holds")
	}
	s = concluded(s, unit, run.Session)
	u := s.Units[unit]
	p := core.Plan{
		Row:     rowConclusion,
		Verdict: core.VerdictApply,
		Actions: []core.Action{core.EndSessionAction(s.Project, run.Session)},
	}
	if run.Submission == u.Ledger.ValidSubmission {
		switch r := run.Result.(type) {
		case *kinds.ReviewerApprove:
			approve(s, u, unit, run, &p)
		case *kinds.ReviewerReturn:
			returned(s, u, unit, run, r.Issues, &p)
		default:
			return stall(rowConclusion, "the result of the review run is neither an approval nor a return")
		}
	}
	keepConcluded(s, unit, &p)
	return p
}

// endSessionOnly is the rule of a conclusion that arrives when the
// submission is no longer in review: it is discarded, and the session that
// judged it ends and, while the unit has not ended, is recorded as
// concluded.
func endSessionOnly(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	if !ok {
		return stall(rowLate, "the input is not the end of a review run")
	}
	p := core.Plan{
		Row:     rowLate,
		Verdict: core.VerdictApply,
		Actions: []core.Action{core.EndSessionAction(s.Project, run.Session)},
	}
	if unit := ids.ItemID(o.ID); s.Units[unit] != nil && !s.Units[unit].Ledger.Status.Ended() {
		keepConcluded(concluded(s, unit, run.Session), unit, &p)
	}
	return p
}

func approve(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, run core.RunInput, p *core.Plan) {
	task := u.Ledger.Task
	p.Ledger = append(p.Ledger, port.RecordEvent{
		Item: unit, Payload: port.Approved{Submission: run.Submission}, By: runBy(run.Run, "review approved the submission"),
	})
	p.Flow = append(p.Flow, mailboxEntry(task, flow.MailboxApproved, unit, s.Now))
	handed := u.Flow.Engine.HandedPlanVersion == u.Ledger.Current
	if !withoutCommits(u, run.Submission) {
		if !handed {
			placeHold(s, unit, flow.HoldAwaitingReReview, core.HoldMark{}, engineBy(run.Run, "the current plan was not compared")).AppendTo(p)
		}
		return
	}
	p.Ledger = append(p.Ledger, port.RecordEvent{
		Item: unit, Payload: port.Completed{}, By: engineBy(run.Run, "a unit without commits ends with its approval"),
	})
	queueOpenPlan(s, u, unit, p)
}

// queueOpenPlan queues the architect's matter of a unit without commits that
// ended while its current plan was not handed to the engineer or a new
// version is still pending.
func queueOpenPlan(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, p *core.Plan) {
	if u.Flow.Engine.HandedPlanVersion != u.Ledger.Current || hasPendingVersion(u) {
		p.Flow = append(p.Flow, queueEntry(u.Ledger.Task, flow.OriginEndedWithOpenPlan, unit, s.Now))
	}
}

func returned(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, run core.RunInput, issues []kinds.Issue, p *core.Plan) {
	task := u.Ledger.Task
	list, implementation := issueList(issues)
	p.Ledger = append(p.Ledger, port.RecordEvent{
		Item: unit,
		Payload: port.Returned{
			Submission: run.Submission, ReturnKind: port.ReturnKindReview, Issues: list,
		},
		By: runBy(run.Run, "review returned the submission"),
	})
	atLimit := reachesLimit(s, u, unit)
	switch {
	case implementation:
		p.Flow = append(p.Flow,
			mailboxEntry(task, flow.MailboxReturned, unit, s.Now),
			engineerItem(unit, flow.EngineerItemIssueList, s.Now))
	case !atLimit:
		placeHold(s, unit, flow.HoldAwaitingArchitect, core.HoldMark{}, engineBy(run.Run, "the return has issues of the plan or of other units")).AppendTo(p)
		p.Flow = append(p.Flow, queueEntry(task, flow.OriginReviewPlanIssues, unit, s.Now))
	}
	if atLimit {
		loops.OnLimit(s, unit, core.LoopReviewReturns, core.HoldMark{}, s.Now, engineBy(run.Run, "the review returns reached their limit")).AppendTo(p)
	}
}

// issueList returns the issues in the ledger's form and whether every one of
// them is about the implementation.
func issueList(issues []kinds.Issue) ([]port.ReviewIssue, bool) {
	list := make([]port.ReviewIssue, len(issues))
	implementation := true
	for i, is := range issues {
		list[i] = port.ReviewIssue{ID: is.ID, Owner: port.IssueOwner(is.Owner), Text: is.Text}
		implementation = implementation && is.Owner == kinds.IssueOwnerImplementation
	}
	return list, implementation
}

// reachesLimit reports whether the return being registered is the one that
// brings the returns since the loop last reached its limit to the policy's
// limit.
func reachesLimit(s *core.Snapshot, u *core.UnitView, unit ids.ItemID) bool {
	since := loops.Since(s, unit, core.LoopReviewReturns)
	n := 1
	for _, r := range u.Ledger.Returns {
		if r.At.After(since) {
			n++
		}
	}
	limit := s.ProjectView.Policy.Loops.ReviewReturns
	return limit > 0 && n >= limit
}

func withoutCommits(u *core.UnitView, sub ids.SubmissionID) bool {
	for _, x := range u.Ledger.Submissions {
		if x.ID == sub {
			return x.Commits == nil
		}
	}
	return false
}

func hasPendingVersion(u *core.UnitView) bool {
	for _, v := range u.Ledger.Versions {
		if v.State == port.PlanVersionStatePending {
			return true
		}
	}
	return false
}
