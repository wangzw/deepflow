package review

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const rowIssuesConcluded = "design-flow#交给 architect 的事和它的结论|评审或重审指出的计划或设计问题"

// registerIssues adds the matter 评审或重审指出的计划或设计问题 of design-flow
// "交给 architect 的事和它的结论", whose entries a return with issues of the
// plan or of other units queues.
func registerIssues(r *core.Rules) error {
	return r.Matters.AddChecked(flow.OriginReviewPlanIssues, rowIssuesConcluded,
		[]kinds.Outcome{kinds.OutcomeDisposeIssues, kinds.OutcomeCancel, kinds.OutcomeResplit}, issuesConcluded, issuesCheck)
}

// issuesCheck is the check of a conclusion on the entry e, read on a snapshot
// taken after the conclusion's decisions and plan versions were registered:
// the conclusion changes the unit's plan when a disposition changes it, and
// misses what dispositions finds missing. Cancelling or splitting the unit
// again changes no plan of it.
func issuesCheck(s *core.Snapshot, _ core.Input, _ ids.ItemID, e core.QueueEntry, c kinds.Conclusion) ([]ids.ItemID, string) {
	unit, u := entryUnit(s, e)
	switch {
	case u == nil || c.Outcome == kinds.OutcomeCancel || c.Outcome == kinds.OutcomeResplit:
		return nil, ""
	case c.Outcome != kinds.OutcomeDisposeIssues:
		return nil, fmt.Sprintf("the outcome %s does not dispose of the review issues", c.Outcome)
	}
	if planChange, missing := dispositions(u, c.Issues); !planChange {
		return nil, missing
	}
	return []ids.ItemID{unit}, ""
}

// issuesConcluded is the rule of the matter for the unit of the entry e once
// the check passed the conclusion: the engineer gets the issues left and the
// conclusion, or, the list being empty, the unit's submission is checked or
// approved. The hold is the dispatcher's.
func issuesConcluded(s *core.Snapshot, in core.Input, _ ids.ItemID, e core.QueueEntry, c kinds.Conclusion) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	unit, u := entryUnit(s, e)
	if !ok || u == nil {
		return stall(rowIssuesConcluded, "the input is not the end of an architect run and the unit is in the snapshot")
	}
	state, err := s.UnitState(unit)
	if err != nil {
		return stall(rowIssuesConcluded, "the unit has no state")
	}
	p := core.Plan{Row: rowIssuesConcluded, Verdict: core.VerdictApply}
	if c.Outcome != kinds.OutcomeDisposeIssues || state == flow.UnitEnded {
		return p
	}
	if planChange, _ := dispositions(u, c.Issues); planChange || len(u.Ledger.OpenIssues) > 0 {
		handToEngineer(s, unit, true, &p)
		return p
	}
	hold, _ := openHold(u, flow.HoldAwaitingArchitect)
	reReview := u.Flow.Engine.Holds[hold.ID].ReReview
	sub := latestSubmission(u)
	switch {
	case sub == nil || reReview && u.Flow.Engine.HandedPlanVersion != u.Ledger.Current:
		handToEngineer(s, unit, false, &p)
	case sub.Commits != nil:
		rec := u.Flow.Engine
		rec.EngineCheck = &core.EngineCheck{Submission: sub.ID, At: s.Now}
		p.Flow = append(p.Flow, core.EngineRecordWrite{Unit: unit, Record: rec})
	case engineerRanAfter(s, unit, sub.RegisteredAt):
		handToEngineer(s, unit, false, &p)
	default:
		by := engineBy(run.Run, "the architect concluded the review issues")
		p.Ledger = append(p.Ledger,
			port.RecordEvent{Item: unit, Payload: port.Approved{Submission: sub.ID}, By: by},
			port.RecordEvent{Item: unit, Payload: port.Completed{}, By: by})
		queueOpenPlan(s, u, unit, &p)
	}
	return p
}

// entryUnit returns the unit of e, the one a return queued it for, and its
// view in s.
func entryUnit(s *core.Snapshot, e core.QueueEntry) (ids.ItemID, *core.UnitView) {
	if len(e.Units) == 0 {
		return "", nil
	}
	return e.Units[0], s.Units[e.Units[0]]
}

// dispositions checks that the conclusion disposes of every issue of the
// open return that is the plan's or other units', and reports whether one
// of them changes the plan. An issue is missing when it is still in force
// and has no disposition, when it is rejected and still in force because no
// decision rejected it, or when it changes the plan and the unit has no new
// version that has not settled.
func dispositions(u *core.UnitView, issues []kinds.IssueDisposition) (planChange bool, missing string) {
	open := make(map[string]bool, len(u.Ledger.OpenIssues))
	for _, is := range u.Ledger.OpenIssues {
		open[is.ID] = true
	}
	by := make(map[string]kinds.Disposition, len(issues))
	for _, d := range issues {
		by[d.Issue] = d.Disposition
	}
	var need []string
	note := func(is port.ReviewIssue) {
		if is.Owner != port.IssueOwnerImplementation && !slices.Contains(need, is.ID) {
			need = append(need, is.ID)
		}
	}
	if n := len(u.Ledger.Returns); n > 0 {
		for _, is := range u.Ledger.Returns[n-1].Issues {
			note(is)
		}
	}
	for _, is := range u.Ledger.OpenIssues {
		note(is)
	}
	for _, id := range need {
		switch d, ok := by[id]; {
		case !ok && open[id]:
			return false, fmt.Sprintf("the issue %s has no disposition", id)
		case ok && d == kinds.DispositionReject && open[id]:
			return false, fmt.Sprintf("the issue %s is rejected but no decision rejected it", id)
		case ok && d == kinds.DispositionPlan:
			if !hasNewVersion(u) {
				return false, fmt.Sprintf("the issue %s changes the plan and the unit has no new version", id)
			}
			planChange = true
		}
	}
	return planChange, ""
}

// hasNewVersion reports whether the unit has a plan version that has not
// settled: a pending one, or one newer than the current version that the
// check marked failed, such as the version the conclusion's own result
// registered (design-flow "计划的生效").
func hasNewVersion(u *core.UnitView) bool {
	for _, v := range u.Ledger.Versions {
		if v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed && v.Version > u.Ledger.Current {
			return true
		}
	}
	return false
}

// handToEngineer adds the architect's conclusion for the engineer, and the
// issue list before it when issues are left.
func handToEngineer(s *core.Snapshot, unit ids.ItemID, issues bool, p *core.Plan) {
	if issues {
		p.Flow = append(p.Flow, engineerItem(unit, flow.EngineerItemIssueList, s.Now))
	}
	p.Flow = append(p.Flow, engineerItem(unit, flow.EngineerItemArchitectConclusion, s.Now))
}

// latestSubmission returns the unit's latest submission not deleted, nil when
// it has none.
func latestSubmission(u *core.UnitView) *port.Submission {
	var latest *port.Submission
	for i := range u.Ledger.Submissions {
		x := &u.Ledger.Submissions[i]
		if !x.Deleted && (latest == nil || !x.RegisteredAt.Before(latest.RegisteredAt)) {
			latest = x
		}
	}
	return latest
}

// engineerRanAfter reports whether the unit's engineer started a run after
// at: a run in progress, or the latest run of any engineer session of the
// unit, an ended session included.
func engineerRanAfter(s *core.Snapshot, unit ids.ItemID, at time.Time) bool {
	o := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	for _, r := range s.RunsOf(o) {
		if v := s.Sessions[r.Session]; v != nil && v.Role == port.SessionKindEngineer && r.StartedAt.After(at) {
			return true
		}
	}
	for _, v := range s.Sessions {
		if v == nil || v.Role != port.SessionKindEngineer || v.Object != o {
			continue
		}
		if r := s.Runs[v.Latest]; r != nil && r.StartedAt.After(at) {
			return true
		}
	}
	return false
}
