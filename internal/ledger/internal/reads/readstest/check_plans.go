package readstest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// PlanQueries is the part of reads.Queries that CheckPlans asserts.
type PlanQueries interface {
	Plans(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.ItemPlans, error)
	TaskVerdicts(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]ledger.TaskVerdict, error)
	StartableAt(ctx context.Context, tx *gorm.DB, units []ids.ItemID) (map[ids.ItemID]time.Time, error)
}

// CheckPlans asserts the answers of Plans, TaskVerdicts and StartableAt over
// Fixture. ctx carries the tenant and q reads a ledger that holds Fixture.
func CheckPlans(t *testing.T, ctx context.Context, q PlanQueries) {
	t.Helper()
	checkPlanValues(t, ctx, q)
	checkApprovalWithoutValidSubmission(t, ctx, q)
	checkVerdicts(t, ctx, q)
	checkStartable(t, ctx, q)

	if _, err := q.Plans(ctx, nil, []ids.ItemID{UnitReturned, UnknownItem}); !isNotFound(err, UnknownItem) {
		t.Errorf("Plans(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
	if _, err := q.Plans(ctx, nil, []ids.ItemID{WorkItemStarted}); !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("Plans(work item) error = %v, want ErrInvalidQuery", err)
	}
	if _, err := q.TaskVerdicts(ctx, nil, []ids.ItemID{UnitReturned}); !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("TaskVerdicts(unit) error = %v, want ErrInvalidQuery", err)
	}
	if _, err := q.StartableAt(ctx, nil, []ids.ItemID{TaskA}); !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("StartableAt(task) error = %v, want ErrInvalidQuery", err)
	}
	if _, err := q.StartableAt(ctx, nil, []ids.ItemID{UnknownItem}); !isNotFound(err, UnknownItem) {
		t.Errorf("StartableAt(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
}

func isNotFound(err error, id ids.ItemID) bool {
	var nf *ledger.NotFoundError
	return errors.As(err, &nf) && nf.Kind == ledger.RecordKindItem && nf.ID == string(id)
}

func checkPlanValues(t *testing.T, ctx context.Context, q PlanQueries) {
	t.Helper()
	got, err := q.Plans(ctx, nil, []ids.ItemID{UnitReturned, TaskA, UnitLanded, UnitReturned})
	if err != nil {
		t.Fatalf("Plans: %v", err)
	}
	if len(got) != 4 || got[0].Item != UnitReturned || got[1].Item != TaskA || got[2].Item != UnitLanded ||
		got[3].Item != UnitReturned {
		t.Fatalf("Plans returned %d results, want one per identifier in order", len(got))
	}

	returned := got[0]
	states := []ledger.PlanVersionState{}
	for _, v := range returned.Versions {
		states = append(states, v.State)
	}
	if !slices.Equal(states, []ledger.PlanVersionState{ledger.PlanVersionStateCurrent, ledger.PlanVersionStatePending}) ||
		returned.Current != 1 {
		t.Errorf("Plans(%s) versions %v current %d, want [current pending] and 1", UnitReturned, states, returned.Current)
	}
	if len(returned.Submissions) != 1 || returned.Submissions[0].ID != SubmissionReturned ||
		len(returned.Submissions[0].Returns) != 1 || returned.ReviewReturns != 1 || returned.ValidSubmission != "" {
		t.Errorf("Plans(%s) = %+v, want the returned submission and no valid one", UnitReturned, returned)
	}
	if len(returned.OpenIssues) != 1 || returned.OpenIssues[0].ID != IssueOpen {
		t.Errorf("Plans(%s) open issues = %+v, want only %s (%s is rejected by %s)",
			UnitReturned, returned.OpenIssues, IssueOpen, IssueRejected, DecisionRejects)
	}

	if task := got[1]; task.Current != 1 || len(task.Versions) != 1 || len(task.Submissions) != 0 {
		t.Errorf("Plans(%s) = %+v, want one current version and no submissions", TaskA, task)
	}
	landed := got[2]
	if landed.ValidSubmission != SubmissionApproved || landed.ValidApproval == nil ||
		landed.ValidApproval.ID != ApprovalLanded || landed.OnTrain {
		t.Errorf("Plans(%s) = %+v, want %s approved by %s and off the train", UnitLanded, landed, SubmissionApproved, ApprovalLanded)
	}
}

// checkApprovalWithoutValidSubmission asserts that, in the two orders the
// checks allow that leave a valid approval and no valid submission, Plans
// returns the valid approval as derived.
func checkApprovalWithoutValidSubmission(t *testing.T, ctx context.Context, q PlanQueries) {
	t.Helper()
	fixture := Fixture()
	cases := []struct {
		name       string
		unit       ids.ItemID
		submission ids.SubmissionID
		approval   ids.ApprovalID
	}{
		{"approved then returned", UnitApprovedReturned, SubmissionApprovedReturned, ApprovalBeforeReturn},
		{"reworked then approved", UnitReworkedApproved, SubmissionReworked, ApprovalAfterRework},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := q.Plans(ctx, nil, []ids.ItemID{c.unit})
			if err != nil || len(got) != 1 {
				t.Fatalf("Plans(%s) = %d results, %v; want one", c.unit, len(got), err)
			}
			want := ledger.Approval{ID: c.approval, Submission: c.submission, At: approvedAt(fixture, c.unit)}
			p := got[0]
			if p.ValidSubmission != "" || p.ValidApproval == nil || p.ValidApproval.ID != want.ID ||
				p.ValidApproval.Submission != want.Submission || !p.ValidApproval.At.Equal(want.At) {
				t.Errorf("Plans(%s) valid submission %q, valid approval %+v; want none and %+v",
					c.unit, p.ValidSubmission, p.ValidApproval, want)
			}
		})
	}
}

// approvedAt returns the time of the unit's approved event in b.
func approvedAt(b *model.Book, unit ids.ItemID) time.Time {
	for _, e := range b.Events[unit] {
		if e.Kind == ledger.EventApproved {
			return e.At
		}
	}
	return time.Time{}
}

func checkVerdicts(t *testing.T, ctx context.Context, q PlanQueries) {
	t.Helper()
	got, err := q.TaskVerdicts(ctx, nil, []ids.ItemID{TaskEnded, TaskA, TaskEnded})
	if err != nil {
		t.Fatalf("TaskVerdicts: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("TaskVerdicts returned %d results, want 3", len(got))
	}
	for _, i := range []int{0, 2} {
		v := got[i]
		if v.Task != TaskEnded || !v.NoMoreUnits || v.Verification == nil || !*v.Verification || !v.UnitsEnded {
			t.Errorf("TaskVerdicts[%d] = %+v, want %s declared, verified and with its units ended", i, v, TaskEnded)
		}
	}
	if v := got[1]; v.Task != TaskA || v.NoMoreUnits || v.Verification != nil || v.UnitsEnded {
		t.Errorf("TaskVerdicts[1] = %+v, want %s with nothing declared, verified or ended", v, TaskA)
	}
}

func checkStartable(t *testing.T, ctx context.Context, q PlanQueries) {
	t.Helper()
	got, err := q.StartableAt(ctx, nil, []ids.ItemID{UnitBlocked, UnitStartableB, UnitStartableB})
	if err != nil {
		t.Fatalf("StartableAt: %v", err)
	}
	if _, blocked := got[UnitBlocked]; blocked {
		t.Errorf("StartableAt has %s, which may not start", UnitBlocked)
	}
	if at, ok := got[UnitStartableB]; !ok || at.IsZero() || len(got) != 1 {
		t.Errorf("StartableAt = %v, want only %s with a time", got, UnitStartableB)
	}
}
