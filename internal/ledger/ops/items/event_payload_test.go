package items

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// TestEventRequiredContent checks what each kind must carry, with a refusing
// and an accepting case per rule.
func TestEventRequiredContent(t *testing.T) {
	f, d := eventBook()
	noReason := func(item ids.ItemID, p ledger.Payload) ledger.EventInput {
		in := eventOn(item, p)
		in.By.Reason = " "
		return in
	}
	landed := func(edit func(*ledger.ChangeSize)) ledger.Landed {
		s := ledger.ChangeSize{Files: 2, CodeAdded: 10, TestAdded: 5}
		edit(&s)
		return ledger.Landed{Base: "c0", Tip: "c1", Size: &s}
	}
	byReason := wantErr{form: "By.Reason"}.check
	runEventCases(t, f.book, d, []eventCase{
		{"issue reference without a link", eventOn("task-c", validPayload(ledger.EventIssueLinked)), accepted},
		{"issue link without a reference", eventOn("task-c", ledger.IssueLinked{Issue: ledger.IssueRef{Link: "https://example.com/49"}}), eventForm(".Issue.Ref")},
		{"plan failure", eventOn("unit-b", ledger.PlanFailed{Version: 1, Failure: ledger.PlanFailureComparison, Reason: "differs"}), accepted},
		{"invalid plan failure", eventOn("unit-b", ledger.PlanFailed{Version: 1, Failure: "late", Reason: "differs"}), eventForm(".Failure")},
		{"plan failure without a reason", eventOn("unit-b", ledger.PlanFailed{Version: 1, Failure: ledger.PlanFailureValidation}), eventForm(".Reason")},
		{"plan invalidation", eventOn("task-c", ledger.PlanInvalidated{Version: 1, Invalidation: ledger.PlanInvalidationContinueAsPlanned}), accepted},
		{"invalid plan invalidation", eventOn("task-c", ledger.PlanInvalidated{Version: 1}), eventForm(".Invalidation")},
		{"approval given", eventOn("unit-b", ledger.Approved{Submission: "submission-s", Approval: "approval-a"}), eventForm(".Approval")},
		{"rework after a report", eventOn("unit-b", ledger.Reworked{Report: 7}), accepted},
		{"negative report", eventOn("unit-b", ledger.Reworked{Report: -1}), eventForm(".Report")},
		{"boarding", eventOn("unit-b", validPayload(ledger.EventBoarded)), accepted},
		{"boarding without a target branch", eventOn("unit-b", ledger.Boarded{Segment: "segment-1", Base: "c0", Tip: "c1"}), eventForm(".TargetBranch")},
		{"boarding without a segment", eventOn("unit-b", ledger.Boarded{TargetBranch: "main", Base: "c0", Tip: "c1"}), eventForm(".Segment")},
		{"boarding without a base", eventOn("unit-b", ledger.Boarded{TargetBranch: "main", Segment: "segment-1", Tip: "c1"}), eventForm(".Base")},
		{"boarding without a tip", eventOn("unit-b", ledger.Boarded{TargetBranch: "main", Segment: "segment-1", Base: "c0"}), eventForm(".Tip")},
		{"voiding", eventOn("unit-b", validPayload(ledger.EventVoided)), accepted},
		{"voiding without a segment", eventOn("unit-b", ledger.Voided{Reason: "the base moved"}), eventForm(".Segment")},
		{"voiding without a reason", eventOn("unit-b", ledger.Voided{Segment: "segment-1"}), eventForm(".Reason")},
		{"unboarding to wait", eventOn("unit-b", ledger.Unboarded{Reason: ledger.UnboardReasonWait}), accepted},
		{"invalid unboarding reason", eventOn("unit-b", ledger.Unboarded{Reason: "bored"}), eventForm(".Reason")},
		{"landing with a size", eventOn("unit-b", landed(func(*ledger.ChangeSize) {})), accepted},
		{"landing by other commits without a size", eventOn("unit-b", ledger.Landed{Base: "c0", Tip: "c1", ByOtherCommits: true}), accepted},
		{"landing without a base", eventOn("unit-b", ledger.Landed{Tip: "c1"}), eventForm(".Base")},
		{"landing without a tip", eventOn("unit-b", ledger.Landed{Base: "c0"}), eventForm(".Tip")},
		{"negative size", eventOn("unit-b", landed(func(s *ledger.ChangeSize) { s.DocDeleted = -3 })), eventForm(".Size.DocDeleted")},
		{"verification grounds", eventOn("task-c", validPayload(ledger.EventVerificationPassed)), accepted},
		{"passed without grounds", eventOn("task-c", ledger.VerificationPassed{}), eventForm(".Grounds")},
		{"failed without grounds", eventOn("task-c", ledger.VerificationFailed{Grounds: " "}), eventForm(".Grounds")},
		{"cancelled without a reason", noReason("unit-b", ledger.Cancelled{}), byReason},
		{"reopened without a reason", noReason("task-d", ledger.Reopened{}), byReason},
		{"reworked without a reason", noReason("unit-b", ledger.Reworked{}), byReason},
		{"completed without a reason", noReason("work-a", ledger.Completed{}), accepted},
	})
}

// TestReturnIssues checks the return kind and the issues of a return, which
// are stored as given.
func TestReturnIssues(t *testing.T) {
	f, d := eventBook()
	returned := func(edit func(*ledger.Returned)) ledger.EventInput {
		r := ledger.Returned{Submission: "submission-s", ReturnKind: ledger.ReturnKindReReview, Issues: []ledger.ReviewIssue{
			{ID: "R2", Owner: ledger.IssueOwnerPlan, Text: "the plan misses a case"},
			{ID: "R1", Owner: ledger.IssueOwnerOtherUnits, Text: "unit-y breaks the reader"},
		}}
		edit(&r)
		return eventOn("unit-b", r)
	}
	runEventCases(t, f.book, d, []eventCase{
		{"two issues", returned(func(*ledger.Returned) {}), accepted},
		{"invalid return kind", returned(func(r *ledger.Returned) { r.ReturnKind = "audit" }), eventForm(".ReturnKind")},
		{"no issue", returned(func(r *ledger.Returned) { r.Issues = nil }), eventForm(".Issues")},
		{"blank identifier", returned(func(r *ledger.Returned) { r.Issues[1].ID = " " }), eventForm(".Issues[1].ID")},
		{"repeated identifier", returned(func(r *ledger.Returned) { r.Issues[1].ID = "R2" }), eventForm(".Issues[1].ID")},
		{"invalid owner", returned(func(r *ledger.Returned) { r.Issues[0].Owner = "reviewer" }), eventForm(".Issues[0].Owner")},
		{"blank text", returned(func(r *ledger.Returned) { r.Issues[0].Text = "\n" }), eventForm(".Issues[0].Text")},
	})
	in := returned(func(*ledger.Returned) {})
	w, err := registerEvent(f.book, d, in)
	if err != nil || len(w.Events) != 1 || !reflect.DeepEqual(w.Events[0].Payload, in.Payload) {
		t.Errorf("writes = %+v, error = %v, want the return as given", w, err)
	}
}

// TestApproveTargetsLatestSubmission checks that an approval or a return names
// the unit's latest submission whose submitted event is not deleted.
func TestApproveTargetsLatestSubmission(t *testing.T) {
	f, d := eventBook()
	f.book.Submissions["submission-r"] = ledger.SubmissionRecord{ID: "submission-r", Unit: "unit-b", PlanVersion: 1}
	latest := f.event("unit-b", ledger.Submitted{Submission: "submission-r"})
	f.book.Submissions["submission-q"] = ledger.SubmissionRecord{ID: "submission-q", Unit: "unit-x", PlanVersion: 1}
	f.event(f.unit("unit-x", "task-c"), ledger.Submitted{Submission: "submission-q"})
	approve := func(s ids.SubmissionID) ledger.EventInput { return eventOn("unit-b", ledger.Approved{Submission: s}) }
	reject := func(s ids.SubmissionID) ledger.EventInput {
		r := validPayload(ledger.EventReturned).(ledger.Returned)
		r.Submission = s
		return eventOn("unit-b", r)
	}
	runEventCases(t, f.book, d, []eventCase{
		{"approve the latest", approve("submission-r"), accepted},
		{"return the latest", reject("submission-r"), accepted},
		{"approve an older one", approve("submission-s"), eventForm(".Submission")},
		{"return an older one", reject("submission-s"), eventForm(".Submission")},
		{"approve another unit's", approve("submission-q"), eventForm(".Submission")},
		{"return another unit's", reject("submission-q"), eventForm(".Submission")},
		{"approve a missing one", approve("submission-gone"), notFoundErr(ledger.RecordKindSubmission, "submission-gone").check},
	})
	f.deleteEvent("unit-b", latest)
	runEventCases(t, f.book, d, []eventCase{
		{"the previous one after the latest was deleted", approve("submission-s"), accepted},
		{"a deleted one", approve("submission-r"), notFoundErr(ledger.RecordKindSubmission, "submission-r").check},
	})
}

// TestActivatePlanVersion checks that plan version events name a version of
// the item, and that a version no longer valid cannot take effect. The
// derivation leaves out a version whose plan-registered event is deleted, so
// such a version is missing here.
func TestActivatePlanVersion(t *testing.T) {
	f, d := eventBook()
	d.versions[planVersionKey{"unit-b", 1}] = ledger.PlanVersionStateInvalidated
	d.versions[planVersionKey{"unit-b", 2}] = ledger.PlanVersionStateFailed
	d.versions[planVersionKey{"unit-b", 3}] = ledger.PlanVersionStateCurrent
	fail := ledger.PlanFailed{Failure: ledger.PlanFailureValidation, Reason: "the check failed"}
	failVersion := func(v int) ledger.PlanFailed { p := fail; p.Version = v; return p }
	runEventCases(t, f.book, d, []eventCase{
		{"current version", eventOn("unit-b", ledger.PlanActivated{Version: 3}), accepted},
		{"failed version", eventOn("unit-b", ledger.PlanActivated{Version: 2}), accepted},
		{"pending version of a task", eventOn("task-c", ledger.PlanActivated{Version: 1}), accepted},
		{"replaced version", eventOn("unit-b", ledger.PlanActivated{Version: 1}), eventForm(".Version")},
		{"fail a replaced version", eventOn("unit-b", failVersion(1)), accepted},
		{"missing version", eventOn("unit-b", ledger.PlanActivated{Version: 4}), notFoundErr(ledger.RecordKindPlanVersion, "unit-b/4").check},
		{"fail a missing version", eventOn("unit-b", failVersion(4)), notFoundErr(ledger.RecordKindPlanVersion, "unit-b/4").check},
		{"invalidate a missing version", eventOn("task-c", ledger.PlanInvalidated{Version: 2, Invalidation: ledger.PlanInvalidationWithdrawn}), notFoundErr(ledger.RecordKindPlanVersion, "task-c/2").check},
	})
}

// TestDependencyArranged checks that dependency-arranged names a live
// dependency of its unit.
func TestDependencyArranged(t *testing.T) {
	f, d := eventBook()
	removed := dependencyKey("unit-b", "unit-y", ledger.UntilLanded, ledger.BlocksBoard)
	other := dependencyKey("unit-e", "unit-y", ledger.UntilApproved, ledger.BlocksStart)
	wait := ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: "unit-b", Counterpart: "unit-y"}
	f.book.Constraints = append(f.book.Constraints,
		ledger.ConstraintRecord{Key: removed, Reason: "needs the reader", Removed: &ledger.Removal{At: testNow, By: testEngine, Reason: "not needed"}},
		ledger.ConstraintRecord{Key: other, Reason: "needs the reader"},
		ledger.ConstraintRecord{Key: wait, Reason: "the scheduler said so"},
	)
	arrange := func(k ledger.ConstraintKey) ledger.EventInput {
		return eventOn("unit-b", ledger.DependencyArranged{Dependency: k})
	}
	constraint := func(id string) func(*testing.T, error) { return notFoundErr(ledger.RecordKindConstraint, id).check }
	runEventCases(t, f.book, d, []eventCase{
		{"live dependency", arrange(arranged), accepted},
		{"removed dependency", arrange(removed), constraint("unit-b/unit-y/landed/board")},
		{"another unit's dependency", arrange(other), constraint("unit-e/unit-y/approved/start")},
		{"a wait", arrange(wait), constraint("unit-b/unit-y//")},
		{"never registered", arrange(dependencyKey("unit-b", "task-z", ledger.UntilCompleted, ledger.BlocksStart)), constraint("unit-b/task-z/completed/start")},
	})
}

// TestCheckCountsRefusesNonCounts checks that a field that is not an integer
// gives an error and never a panic.
func TestCheckCountsRefusesNonCounts(t *testing.T) {
	type sized struct {
		Files int
		Name  string
	}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("checkCounts panicked: %v", r)
		}
	}()
	wantErr{form: "Size.Name"}.check(t, checkCounts("Size", sized{Files: 1, Name: "x"}))
	wantErr{form: "Size.Files"}.check(t, checkCounts("Size", sized{Files: -1}))
	wantErr{}.check(t, checkCounts("Size", ledger.ChangeSize{Files: 3}))
}
