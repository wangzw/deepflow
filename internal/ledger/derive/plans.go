package derive

import (
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Plans returns the item's plan versions, in ascending order, with their
// states and its current version; for a unit also its submissions, in the
// order of their submitted events, and what its submissions, returns,
// approvals and boardings derive. A version whose plan-registered event is
// deleted is left out; a submission whose submitted event is deleted is listed
// with Deleted set and takes no part in the derived values.
func Plans(b *model.Book, id ids.ItemID) (ledger.ItemPlans, error) {
	rec, err := record(b, id)
	if err != nil {
		return ledger.ItemPlans{}, err
	}
	live := liveEvents(b, id)
	plans := ledger.ItemPlans{Item: id}
	if plans.Versions, plans.Current, err = versions(b, id, live); err != nil {
		return ledger.ItemPlans{}, err
	}
	if rec.Kind != ledger.ItemUnit {
		return plans, nil
	}
	if plans.Submissions, err = submissions(b, id, live); err != nil {
		return ledger.ItemPlans{}, err
	}
	review(b, id, live, &plans)
	return plans, nil
}

func versions(b *model.Book, id ids.ItemID, live []ledger.EventRecord) ([]ledger.PlanVersion, int, error) {
	registered := map[int]bool{}
	for _, e := range live {
		if p, ok := e.Payload.(ledger.PlanRegistered); ok {
			registered[p.Version] = true
		}
	}
	current := 0
	failed, invalidated := map[int]bool{}, map[int]bool{}
	for _, e := range live {
		switch p := e.Payload.(type) {
		case ledger.PlanRegistered:
			failed[p.Version] = false
		case ledger.PlanActivated:
			failed[p.Version] = false
			if registered[p.Version] {
				current = p.Version
			}
		case ledger.PlanFailed:
			failed[p.Version] = true
		case ledger.PlanInvalidated:
			invalidated[p.Version] = true
			if p.Version == current {
				current = 0
			}
		}
	}
	numbers := slices.Sorted(maps.Keys(registered))
	var out []ledger.PlanVersion
	for _, v := range numbers {
		i := slices.IndexFunc(b.PlanVersions[id], func(r ledger.PlanVersionRecord) bool { return r.Version == v })
		if i < 0 {
			return nil, 0, missing(ledger.RecordKindPlanVersion, fmt.Sprintf("%s/%d", id, v))
		}
		state := ledger.PlanVersionStatePending
		switch {
		case invalidated[v]:
			state = ledger.PlanVersionStateInvalidated
		case v == current:
			state = ledger.PlanVersionStateCurrent
		case v < numbers[len(numbers)-1]:
			state = ledger.PlanVersionStateInvalidated
		case failed[v]:
			state = ledger.PlanVersionStateFailed
		}
		out = append(out, ledger.PlanVersion{PlanVersionRecord: b.PlanVersions[id][i], State: state})
	}
	return out, current, nil
}

func submissions(b *model.Book, id ids.ItemID, live []ledger.EventRecord) ([]ledger.Submission, error) {
	returns := map[ids.SubmissionID][]ledger.Return{}
	approvals := map[ids.SubmissionID][]ledger.Approval{}
	for _, e := range live {
		switch p := e.Payload.(type) {
		case ledger.Returned:
			returns[p.Submission] = append(returns[p.Submission], ledger.Return{
				Event: e.ID, At: e.At, Kind: p.ReturnKind, Issues: p.Issues,
			})
		case ledger.Approved:
			approvals[p.Submission] = append(approvals[p.Submission], ledger.Approval{
				ID: p.Approval, Submission: p.Submission, At: e.At,
			})
		}
	}
	var out []ledger.Submission
	for _, e := range slices.SortedFunc(slices.Values(b.Events[id]), bySeq) {
		p, ok := e.Payload.(ledger.Submitted)
		if !ok {
			continue
		}
		rec, ok := b.Submissions[p.Submission]
		if !ok {
			return nil, missing(ledger.RecordKindSubmission, string(p.Submission))
		}
		out = append(out, ledger.Submission{
			SubmissionRecord: rec, Deleted: e.Deleted != nil,
			Returns: returns[p.Submission], Approvals: approvals[p.Submission],
		})
	}
	return out, nil
}

func review(b *model.Book, id ids.ItemID, live []ledger.EventRecord, plans *ledger.ItemPlans) {
	var (
		latest   ids.SubmissionID
		returned bool
		issues   []ledger.ReviewIssue
		tip      ledger.Commit
	)
	for _, e := range live {
		switch p := e.Payload.(type) {
		case ledger.Submitted:
			latest, returned, issues = p.Submission, false, nil
		case ledger.Returned:
			issues = p.Issues
			if p.ReturnKind == ledger.ReturnKindReview {
				plans.ReviewReturns++
				returned = returned || p.Submission == latest
			}
		case ledger.Approved:
			returned = returned && p.Submission != latest
			plans.ValidApproval = &ledger.Approval{ID: p.Approval, Submission: p.Submission, At: e.At}
			issues = nil
		case ledger.Reworked, ledger.Cancelled:
			latest, plans.ValidApproval = "", nil
		case ledger.Boarded:
			plans.OnTrain, tip = true, p.Tip
		case ledger.Unboarded:
			plans.OnTrain, plans.UnboardedTip = false, tip
		case ledger.Voided, ledger.Landed:
			plans.OnTrain = false
		}
	}
	if !returned {
		plans.ValidSubmission = latest
	}
	rejected := map[string]bool{}
	for _, d := range b.Decisions {
		if d.Item == id {
			for _, issue := range d.RejectedIssues {
				rejected[issue] = true
			}
		}
	}
	for _, issue := range issues {
		if !rejected[issue.ID] {
			plans.OpenIssues = append(plans.OpenIssues, issue)
		}
	}
}
