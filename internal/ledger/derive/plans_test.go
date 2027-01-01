package derive

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// planState is the part of ItemPlans that the unit walkthroughs check after
// each step.
type planState struct {
	Valid    ids.SubmissionID
	Approval ids.ApprovalID
	Returns  int
	Open     []string
	OnTrain  bool
}

func stateOf(p ledger.ItemPlans) planState {
	s := planState{Valid: p.ValidSubmission, Returns: p.ReviewReturns, OnTrain: p.OnTrain}
	if p.ValidApproval != nil {
		s.Approval = p.ValidApproval.ID
	}
	for _, issue := range p.OpenIssues {
		s.Open = append(s.Open, issue.ID)
	}
	return s
}

func reviewIssues(idList ...string) []ledger.ReviewIssue {
	var out []ledger.ReviewIssue
	for _, id := range idList {
		out = append(out, ledger.ReviewIssue{ID: id, Owner: ledger.IssueOwnerImplementation, Text: "issue " + id})
	}
	return out
}

// unitWithPlan builds task-t with unit-u, whose plan version 1 is current.
func unitWithPlan() *fixture {
	f := newFixture()
	f.task("task-t")
	f.unit("unit-u", "task-t")
	f.plan("unit-u", 1)
	f.event("unit-u", ledger.PlanActivated{Version: 1})
	f.event("unit-u", ledger.Started{})
	return f
}

// TestUnitPlansWalkthrough checks the valid submission and approval, the
// review returns, the issues still in force and the merge segment through the
// design's walkthrough of unit U and through returns, rework, dismissed issues
// and deletions.
func TestUnitPlansWalkthrough(t *testing.T) {
	const u = ids.ItemID("unit-u")
	approve := func(f *fixture, s ids.SubmissionID, a ids.ApprovalID) ledger.EventRecord {
		return f.event(u, ledger.Approved{Submission: s, Approval: a})
	}
	ret := func(f *fixture, s ids.SubmissionID, k ledger.ReturnKind, idList ...string) ledger.EventRecord {
		return f.event(u, ledger.Returned{Submission: s, ReturnKind: k, Issues: reviewIssues(idList...)})
	}
	type step struct {
		name string
		do   func(f *fixture)
		want planState
	}
	var s2, a1 ledger.EventRecord
	scenarios := []struct {
		name  string
		steps []step
	}{
		{"walkthrough U", []step{
			{"submit", func(f *fixture) { f.submit(u, "s1", 1) }, planState{Valid: "s1"}},
			{"approve", func(f *fixture) { approve(f, "s1", "a1") }, planState{Valid: "s1", Approval: "a1"}},
			{"board", func(f *fixture) { f.event(u, ledger.Boarded{Segment: "seg-1"}) }, planState{Valid: "s1", Approval: "a1", OnTrain: true}},
			{"void", func(f *fixture) { f.event(u, ledger.Voided{Segment: "seg-1"}) }, planState{Valid: "s1", Approval: "a1"}},
			{"board again", func(f *fixture) { f.event(u, ledger.Boarded{Segment: "seg-2"}) }, planState{Valid: "s1", Approval: "a1", OnTrain: true}},
			{"land", func(f *fixture) { f.event(u, ledger.Landed{}) }, planState{Valid: "s1", Approval: "a1"}},
		}},
		{"re-review return keeps the approval until rework", []step{
			{"submit", func(f *fixture) { f.submit(u, "s1", 1) }, planState{Valid: "s1"}},
			{"approve", func(f *fixture) { approve(f, "s1", "a1") }, planState{Valid: "s1", Approval: "a1"}},
			{"unboard", func(f *fixture) { f.event(u, ledger.Unboarded{Reason: ledger.UnboardReasonRework}) }, planState{Valid: "s1", Approval: "a1"}},
			{"re-review return", func(f *fixture) { ret(f, "s1", ledger.ReturnKindReReview, "i1") }, planState{Valid: "s1", Approval: "a1", Open: []string{"i1"}}},
			{"rework", func(f *fixture) { f.event(u, ledger.Reworked{}) }, planState{Open: []string{"i1"}}},
			{"submit again", func(f *fixture) { f.submit(u, "s2", 1) }, planState{Valid: "s2"}},
		}},
		{"review return then approval restores the submission", []step{
			{"submit", func(f *fixture) { f.submit(u, "s1", 1) }, planState{Valid: "s1"}},
			{"review return", func(f *fixture) { ret(f, "s1", ledger.ReturnKindReview, "i1", "i2") }, planState{Returns: 1, Open: []string{"i1", "i2"}}},
			{"dismiss one issue", func(f *fixture) { f.decision(u, "i1") }, planState{Returns: 1, Open: []string{"i2"}}},
			{"dismiss the other", func(f *fixture) { f.decision(u, "i2") }, planState{Returns: 1}},
			{"approve", func(f *fixture) { approve(f, "s1", "a1") }, planState{Valid: "s1", Approval: "a1", Returns: 1}},
			{"cancel", func(f *fixture) { f.event(u, ledger.Cancelled{}) }, planState{Returns: 1}},
		}},
		{"deletions", []step{
			{"submit", func(f *fixture) { f.submit(u, "s1", 1) }, planState{Valid: "s1"}},
			{"review return", func(f *fixture) { ret(f, "s1", ledger.ReturnKindReview, "i1") }, planState{Returns: 1, Open: []string{"i1"}}},
			{"submit again", func(f *fixture) { s2 = f.submit(u, "s2", 1) }, planState{Valid: "s2", Returns: 1}},
			{"approve", func(f *fixture) { a1 = approve(f, "s2", "a1") }, planState{Valid: "s2", Approval: "a1", Returns: 1}},
			{"delete the approval", func(f *fixture) { f.deleteEvent(a1) }, planState{Valid: "s2", Returns: 1}},
			{"delete the submission", func(f *fixture) { f.deleteEvent(s2) }, planState{Returns: 1, Open: []string{"i1"}}},
		}},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			f := unitWithPlan()
			for _, st := range sc.steps {
				st.do(f)
				for _, b := range []*model.Book{f.book, reversed(f.book)} {
					p, err := Plans(b, u)
					if got := stateOf(p); err != nil || !reflect.DeepEqual(got, st.want) {
						t.Errorf("after %s: Plans = %+v, %v; want %+v", st.name, got, err, st.want)
					}
				}
			}
		})
	}

	t.Run("submissions with their returns and approvals", func(t *testing.T) {
		f := unitWithPlan()
		f.submit(u, "s1", 1)
		returned := ret(f, "s1", ledger.ReturnKindReview, "i1")
		f.submit(u, "s2", 1)
		deleted := approve(f, "s2", "a0")
		f.deleteEvent(deleted)
		approved := approve(f, "s2", "a1")
		f.deleteEvent(f.submit(u, "s3", 1))
		p, err := Plans(f.book, u)
		if err != nil {
			t.Fatalf("Plans: %v", err)
		}
		want := []ledger.Submission{
			{SubmissionRecord: f.book.Submissions["s1"], Returns: []ledger.Return{{Event: returned.ID, At: returned.At, Kind: ledger.ReturnKindReview, Issues: reviewIssues("i1")}}},
			{SubmissionRecord: f.book.Submissions["s2"], Approvals: []ledger.Approval{{ID: "a1", Submission: "s2", At: approved.At}}},
			{SubmissionRecord: f.book.Submissions["s3"], Deleted: true},
		}
		if !reflect.DeepEqual(p.Submissions, want) {
			t.Errorf("Plans.Submissions = %+v, want %+v", p.Submissions, want)
		}
		if p.ValidSubmission != "s2" || p.ValidApproval == nil || *p.ValidApproval != want[1].Approvals[0] {
			t.Errorf("Plans = valid %s, approval %+v; want s2, a1", p.ValidSubmission, p.ValidApproval)
		}
	})

	t.Run("deleted plan registration", func(t *testing.T) {
		f := unitWithPlan()
		f.deleteEvent(f.plan(u, 2))
		p, err := Plans(f.book, u)
		want := []ledger.PlanVersion{{PlanVersionRecord: f.book.PlanVersions[u][0], State: ledger.PlanVersionStateCurrent}}
		if err != nil || p.Current != 1 || !reflect.DeepEqual(p.Versions, want) {
			t.Errorf("Plans = current %d, versions %+v, %v; want 1, %+v", p.Current, p.Versions, err, want)
		}
	})
}

// TestPlanVersionStates checks the state of each plan version and the current
// version of a unit's plan and of a task's interface list.
func TestPlanVersionStates(t *testing.T) {
	const (
		pending     = ledger.PlanVersionStatePending
		current     = ledger.PlanVersionStateCurrent
		failed      = ledger.PlanVersionStateFailed
		invalidated = ledger.PlanVersionStateInvalidated
	)
	activate := func(v int) ledger.Payload { return ledger.PlanActivated{Version: v} }
	fail := func(v int) ledger.Payload {
		return ledger.PlanFailed{Version: v, Failure: ledger.PlanFailureValidation, Reason: "does not validate"}
	}
	invalidate := func(v int) ledger.Payload {
		return ledger.PlanInvalidated{Version: v, Invalidation: ledger.PlanInvalidationWithdrawn}
	}
	// A step is either a version number to register or a payload to record.
	cases := []struct {
		name    string
		kind    ledger.ItemKind
		steps   []any
		current int
		states  []ledger.PlanVersionState
	}{
		{"pending", ledger.ItemUnit, []any{1}, 0, []ledger.PlanVersionState{pending}},
		{"current", ledger.ItemUnit, []any{1, activate(1)}, 1, []ledger.PlanVersionState{current}},
		{"failed", ledger.ItemUnit, []any{1, fail(1)}, 0, []ledger.PlanVersionState{failed}},
		{"failed then activated", ledger.ItemUnit, []any{1, fail(1), activate(1)}, 1, []ledger.PlanVersionState{current}},
		{"invalidated", ledger.ItemUnit, []any{1, invalidate(1)}, 0, []ledger.PlanVersionState{invalidated}},
		{"current while a newer one is pending", ledger.ItemUnit, []any{1, activate(1), 2}, 1, []ledger.PlanVersionState{current, pending}},
		{"newer one activated", ledger.ItemUnit, []any{1, activate(1), 2, activate(2)}, 2, []ledger.PlanVersionState{invalidated, current}},
		{"newer one failed", ledger.ItemUnit, []any{1, activate(1), 2, fail(2)}, 1, []ledger.PlanVersionState{current, failed}},
		{"older pending one after a newer registration", ledger.ItemUnit, []any{1, fail(1), 2}, 0, []ledger.PlanVersionState{invalidated, pending}},
		{"current one invalidated", ledger.ItemUnit, []any{1, activate(1), invalidate(1)}, 0, []ledger.PlanVersionState{invalidated}},
		{"newer one invalidated", ledger.ItemUnit, []any{1, activate(1), 2, invalidate(2)}, 1, []ledger.PlanVersionState{current, invalidated}},
		{"task interface list", ledger.ItemTask, []any{1, activate(1), 2}, 1, []ledger.PlanVersionState{current, pending}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture()
			id := f.task("task-t")
			if c.kind == ledger.ItemUnit {
				id = f.unit("unit-u", "task-t")
			}
			for _, s := range c.steps {
				switch step := s.(type) {
				case int:
					f.plan(id, step)
				case ledger.Payload:
					f.event(id, step)
				}
			}
			var want []ledger.PlanVersion
			for i, state := range c.states {
				want = append(want, ledger.PlanVersion{PlanVersionRecord: f.book.PlanVersions[id][i], State: state})
			}
			for _, b := range []*model.Book{f.book, reversed(f.book)} {
				p, err := Plans(b, id)
				if err != nil || p.Current != c.current || !reflect.DeepEqual(p.Versions, want) {
					t.Fatalf("Plans = current %d, versions %+v, %v; want %d, %+v", p.Current, p.Versions, err, c.current, want)
				}
				if c.kind == ledger.ItemTask {
					rest := p
					rest.Item, rest.Versions, rest.Current = "", nil, 0
					if !reflect.DeepEqual(rest, ledger.ItemPlans{}) {
						t.Errorf("Plans of a task sets more than Versions and Current: %+v", rest)
					}
				}
			}
		})
	}
}

// TestPlansUnboardedTip checks the tip of the latest boarded event before the
// latest unboarded event, both live, for the orders of boardings, unboardings
// and landings, for deletions, and for a task.
func TestPlansUnboardedTip(t *testing.T) {
	const u = ids.ItemID("unit-u")
	board := func(tip ledger.Commit) func(f *fixture) []ledger.EventRecord {
		return func(f *fixture) []ledger.EventRecord {
			return []ledger.EventRecord{f.event(u, ledger.Boarded{Segment: "seg", Base: "base", Tip: tip})}
		}
	}
	unboard := func(f *fixture) []ledger.EventRecord {
		return []ledger.EventRecord{f.event(u, ledger.Unboarded{Reason: ledger.UnboardReasonRework})}
	}
	land := func(f *fixture) []ledger.EventRecord {
		return []ledger.EventRecord{f.event(u, ledger.Landed{Base: "base", Tip: "landed"})}
	}
	cases := []struct {
		name  string
		steps []func(f *fixture) []ledger.EventRecord
		del   []int
		want  ledger.Commit
	}{
		{"never unboarded", []func(f *fixture) []ledger.EventRecord{board("t1")}, nil, ""},
		{"boarded then unboarded", []func(f *fixture) []ledger.EventRecord{board("t1"), unboard}, nil, "t1"},
		{"boarded twice then unboarded", []func(f *fixture) []ledger.EventRecord{board("t1"), board("t2"), unboard}, nil, "t2"},
		{"unboarded, boarded again and landed", []func(f *fixture) []ledger.EventRecord{board("t1"), unboard, board("t2"), land}, nil, "t1"},
		{"latest unboarding wins", []func(f *fixture) []ledger.EventRecord{board("t1"), unboard, board("t2"), unboard}, nil, "t2"},
		{"deleted boarded skipped", []func(f *fixture) []ledger.EventRecord{board("t1"), board("t2"), unboard}, []int{1}, "t1"},
		{"deleted unboarded skipped", []func(f *fixture) []ledger.EventRecord{board("t1"), unboard, board("t2"), unboard}, []int{3}, "t1"},
		{"unboarding with no boarding before it", []func(f *fixture) []ledger.EventRecord{unboard, board("t1")}, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := unitWithPlan()
			var evs []ledger.EventRecord
			for _, step := range tc.steps {
				evs = append(evs, step(f)...)
			}
			for _, i := range tc.del {
				f.deleteEvent(evs[i])
			}
			got, err := Plans(f.book, u)
			if err != nil {
				t.Fatalf("Plans: %v", err)
			}
			if got.UnboardedTip != tc.want {
				t.Errorf("UnboardedTip = %q, want %q", got.UnboardedTip, tc.want)
			}
		})
	}
	t.Run("task", func(t *testing.T) {
		f := unitWithPlan()
		f.event("task-t", ledger.Boarded{Segment: "seg", Tip: "t1"})
		f.event("task-t", ledger.Unboarded{Reason: ledger.UnboardReasonRework})
		got, err := Plans(f.book, "task-t")
		if err != nil {
			t.Fatalf("Plans: %v", err)
		}
		if got.UnboardedTip != "" {
			t.Errorf("UnboardedTip = %q, want empty for a task", got.UnboardedTip)
		}
	})
}
