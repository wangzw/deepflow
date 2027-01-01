package items

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

var (
	reasonBy = ledger.By{Registrant: testEngine, Reason: "as planned"}
	arranged = dependencyKey("unit-b", "unit-y", ledger.UntilApproved, ledger.BlocksStart)
	accepted = wantErr{}.check
)

// eventBook returns createBook() with the submission submission-s of unit-b
// and its submitted event, and the live dependency arranged of unit-b on
// unit-y. The derivation says task-c, unit-b, task-d and unit-e have plan
// version 1, pending.
func eventBook() (*bookBuilder, *fakeDerivation) {
	f, d := createBook()
	f.book.Submissions["submission-s"] = ledger.SubmissionRecord{ID: "submission-s", Unit: "unit-b", PlanVersion: 1}
	f.event("unit-b", ledger.Submitted{Submission: "submission-s"})
	f.book.Constraints = []ledger.ConstraintRecord{{Key: arranged, Reason: "uses its code"}}
	d.versions = map[planVersionKey]ledger.PlanVersionState{}
	for _, id := range []ids.ItemID{"task-c", "unit-b", "task-d", "unit-e"} {
		d.versions[planVersionKey{id, 1}] = ledger.PlanVersionStatePending
	}
	return f, d
}

func eventOn(item ids.ItemID, p ledger.Payload) ledger.EventInput {
	return ledger.EventInput{Item: item, Payload: p, By: reasonBy}
}

// registerEvent runs the mutation of in on b with a new Env.
func registerEvent(b *model.Book, d Derivation, in ledger.EventInput) (model.Writes, error) {
	return (&recordEvent{in: in, derivation: d}).Apply(b, testEnv())
}

type eventCase struct {
	name  string
	in    ledger.EventInput
	check func(*testing.T, error)
}

// runEventCases registers each case's event on b, which no case changes.
func runEventCases(t *testing.T, b *model.Book, d Derivation, cases []eventCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := registerEvent(b, d, tt.in)
			tt.check(t, err)
		})
	}
}

// eventForm wants an ErrForm naming the field f of EventInput.Payload.
func eventForm(f string) func(*testing.T, error) {
	return wantErr{form: "EventInput.Payload" + f}.check
}

func wantEnded(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ledger.ErrEnded) || ledger.IsRecoverable(err) {
		t.Errorf("error = %v, want ErrEnded", err)
	}
}

// validPayload returns a payload of kind k that the rules accept on unit-b
// and task-c wherever k applies.
func validPayload(k ledger.EventKind) ledger.Payload {
	switch k {
	case ledger.EventIssueLinked:
		return ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-49"}}
	case ledger.EventPlanActivated:
		return ledger.PlanActivated{Version: 1}
	case ledger.EventPlanFailed:
		return ledger.PlanFailed{Version: 1, Failure: ledger.PlanFailureValidation, Reason: "the check failed"}
	case ledger.EventPlanInvalidated:
		return ledger.PlanInvalidated{Version: 1, Invalidation: ledger.PlanInvalidationWithdrawn}
	case ledger.EventDependencyArranged:
		return ledger.DependencyArranged{Dependency: arranged}
	case ledger.EventReturned:
		return ledger.Returned{Submission: "submission-s", ReturnKind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{
			{ID: "R1", Owner: ledger.IssueOwnerImplementation, Text: "check the **order**"},
		}}
	case ledger.EventApproved:
		return ledger.Approved{Submission: "submission-s"}
	case ledger.EventBoarded:
		return ledger.Boarded{TargetBranch: "main", Segment: "segment-1", Base: "c0", Tip: "c1"}
	case ledger.EventVoided:
		return ledger.Voided{Segment: "segment-1", Reason: "the base moved"}
	case ledger.EventUnboarded:
		return ledger.Unboarded{Reason: ledger.UnboardReasonRework}
	case ledger.EventLanded:
		return ledger.Landed{Base: "c0", Tip: "c1"}
	case ledger.EventVerificationPassed:
		return ledger.VerificationPassed{Grounds: "the checks pass"}
	case ledger.EventVerificationFailed:
		return ledger.VerificationFailed{Grounds: "a check fails"}
	}
	return ledger.PayloadFor(k)
}

// TestRecordEventKinds registers every kind on a task, a unit and a work item:
// a kind is accepted exactly where it is recordable and applies.
func TestRecordEventKinds(t *testing.T) {
	f, d := eventBook()
	count := 0
	for _, k := range ledger.EventKind("").Values() {
		for _, item := range []ids.ItemID{"task-c", "unit-b", "work-a"} {
			t.Run(string(k)+" on "+string(item), func(t *testing.T) {
				w, err := registerEvent(f.book, d, eventOn(item, validPayload(k)))
				if !k.Recordable() || !k.AppliesTo(f.book.Items[item].Kind) {
					eventForm("")(t, err)
					return
				}
				count++
				if err != nil || len(w.Events) != 1 || w.Events[0].Kind != k || w.Events[0].Item != item {
					t.Errorf("error = %v, events = %+v, want one %s event", err, w.Events, k)
				}
			})
		}
	}
	if count != 28 {
		t.Errorf("%d pairs accepted, want 28", count)
	}
}

// embedded is a type of another package that passes for a started payload.
type embedded struct{ ledger.Started }

// TestEventPayloadNotPointer checks that the payload is one of the ledger's
// types held as a value.
func TestEventPayloadNotPointer(t *testing.T) {
	f, d := eventBook()
	runEventCases(t, f.book, d, []eventCase{
		{"value", eventOn("unit-b", ledger.Started{}), accepted},
		{"nil", eventOn("unit-b", nil), eventForm("")},
		{"pointer", eventOn("unit-b", &ledger.Started{}), eventForm("")},
		{"nil pointer", eventOn("unit-b", (*ledger.Approved)(nil)), eventForm("")},
		{"pointer to a return", eventOn("unit-b", &ledger.Returned{Submission: "submission-s"}), eventForm("")},
		{"type of another package", eventOn("unit-b", embedded{}), eventForm("")},
	})
}

// TestEventOnEndedItem checks the ended rule of units, tasks and work items,
// and that the order of the flow is not checked.
func TestEventOnEndedItem(t *testing.T) {
	f, d := eventBook()
	d.ended["work-a"] = true
	issue := validPayload(ledger.EventIssueLinked)
	runEventCases(t, f.book, d, []eventCase{
		{"ended unit takes issue-linked", eventOn("unit-e", issue), accepted},
		{"ended unit refuses completed", eventOn("unit-e", ledger.Completed{}), wantEnded},
		{"ended unit refuses started", eventOn("unit-e", ledger.Started{}), wantEnded},
		{"unit takes no reopened", eventOn("unit-e", ledger.Reopened{}), eventForm("")},
		{"ended task takes issue-linked", eventOn("task-d", issue), accepted},
		{"ended task takes reopened", eventOn("task-d", ledger.Reopened{}), accepted},
		{"ended task refuses completed", eventOn("task-d", ledger.Completed{}), wantEnded},
		{"task takes no started", eventOn("task-d", ledger.Started{}), eventForm("")},
		{"ended work item takes completed", eventOn("work-a", ledger.Completed{}), accepted},
		{"ended work item takes started", eventOn("work-a", ledger.Started{}), accepted},
		{"work item takes no issue-linked", eventOn("work-a", issue), eventForm("")},
		{"work item takes no reopened", eventOn("work-a", ledger.Reopened{}), eventForm("")},
		{"started with an unmet dependency", eventOn("unit-b", ledger.Started{}), accepted},
		{"reopened on an open task", eventOn("task-c", ledger.Reopened{}), accepted},
	})
	d.err = errors.New("derivation failed")
	if _, err := registerEvent(f.book, d, eventOn("unit-b", ledger.Started{})); !errors.Is(err, d.err) {
		t.Errorf("error = %v, want the derivation's", err)
	}
}

// TestEventSeqAndIDs checks the record of an approval: Seq after a deleted
// event, identifiers and time from the Env, the approval assigned by the
// ledger in the record and nowhere else, By as given.
func TestEventSeqAndIDs(t *testing.T) {
	f, d := eventBook()
	f.deleteEvent("unit-b", f.event("unit-b", validPayload(ledger.EventIssueLinked)))
	in := eventOn("unit-b", ledger.Approved{Submission: "submission-s"})
	in.By.Cause = ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-r"}
	w, err := registerEvent(f.book, d, in)
	want := model.Writes{By: in.By, Events: []ledger.EventRecord{{
		ID: "event-9", Item: "unit-b", Seq: 4, Kind: ledger.EventApproved,
		Payload: ledger.Approved{Submission: "submission-s", Approval: "approval-8"}, By: in.By, At: testNow,
	}}}
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("writes = %+v, error = %v, want %+v", w, err, want)
	}
	w, err = registerEvent(f.book, d, eventOn("work-a", ledger.Started{}))
	if err != nil || len(w.Events) != 1 || w.Events[0].ID != "event-8" || w.Events[0].Seq != 2 {
		t.Errorf("started: writes = %+v, error = %v, want event-8 with Seq 2", w, err)
	}
}

// TestEventCause checks that a cause on the ledger must exist and other
// causes are not looked up.
func TestEventCause(t *testing.T) {
	f, d := eventBook()
	caused := func(c ledger.Cause) ledger.EventInput {
		in := eventOn("unit-b", ledger.Started{})
		in.By.Cause = c
		return in
	}
	runEventCases(t, f.book, d, []eventCase{
		{"event of another item", caused(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "task-d/e2"}), accepted},
		{"run", caused(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-gone"}), accepted},
		{"missing event", caused(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-gone"}), targetErr(ledger.TargetRoleCause, ledger.RecordKindEvent, "event-gone").check},
		{"missing decision", caused(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-gone"}), targetErr(ledger.TargetRoleCause, ledger.RecordKindDecision, "decision-gone").check},
		{"wrong shape", caused(ledger.Cause{Kind: ledger.CauseKindEvent, Run: "run-r"}), wantErr{form: "By.Cause.Event"}.check},
	})
}

// TestEventText checks By.Reason and the texts of returned issues; other
// payload texts are not checked.
func TestEventText(t *testing.T) {
	f, d := eventBook()
	ret := validPayload(ledger.EventReturned).(ledger.Returned)
	ret.Issues = append(ret.Issues, ledger.ReviewIssue{ID: "R2", Owner: ledger.IssueOwnerPlan, Text: "- a list\n- of two"})
	long := ret
	long.Issues = slices.Clone(ret.Issues)
	long.Issues[1].Text = strings.Repeat("x", 401)
	because := func(p ledger.Payload, reason string) ledger.EventInput {
		in := eventOn("unit-b", p)
		in.By.Reason = reason
		return in
	}
	runEventCases(t, f.book, d, []eventCase{
		{"block issue texts", eventOn("unit-b", ret), accepted},
		{"no reason", because(ledger.Started{}, ""), accepted},
		{"reason with a link", because(ledger.Started{}, "see [the plan](https://example.com/plan)"), accepted},
		{"reason too long", because(ledger.Started{}, strings.Repeat("r", 201)), wantErr{text: "By.Reason"}.check},
		{"reason read as a list", because(ledger.Cancelled{}, "- stop"), wantErr{text: "By.Reason"}.check},
		{"issue paragraph too long", eventOn("unit-b", long), wantErr{text: "EventInput.Payload.Issues[1].Text"}.check},
		{"payload reason not checked", eventOn("unit-b", ledger.Voided{Segment: "segment-1", Reason: "- moved\n- twice"}), accepted},
	})
}

// TestEventErrorOrder checks that of two defects the one earlier in the order
// of checks is returned.
func TestEventErrorOrder(t *testing.T) {
	f, d := eventBook()
	gone := ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-gone"}
	bad := validPayload(ledger.EventReturned).(ledger.Returned)
	bad.Issues = []ledger.ReviewIssue{{ID: "R1", Owner: ledger.IssueOwnerPlan, Text: strings.Repeat("x", 401)}}
	in := func(item ids.ItemID, p ledger.Payload, by ledger.By) ledger.EventInput {
		return ledger.EventInput{Item: item, Payload: p, By: by}
	}
	runEventCases(t, f.book, d, []eventCase{
		{"By before payload", in("unit-b", nil, ledger.By{Registrant: ledger.Registrant{Kind: "robot"}}), wantErr{form: "By.Registrant.Kind"}.check},
		{"payload before item", in("unit-gone", &ledger.Started{}, reasonBy), eventForm("")},
		{"item before its kind", in("unit-gone", ledger.Reopened{}, reasonBy), notFoundErr(ledger.RecordKindItem, "unit-gone").check},
		{"kind before ended", in("unit-e", ledger.Reopened{}, reasonBy), eventForm("")},
		{"ended before content", in("unit-e", ledger.Voided{}, reasonBy), wantEnded},
		{"content before records", in("unit-b", ledger.Approved{Submission: "submission-gone", Approval: "approval-a"}, reasonBy), eventForm(".Approval")},
		{"records before cause", in("unit-b", ledger.PlanActivated{Version: 3}, ledger.By{Registrant: testEngine, Cause: gone}), notFoundErr(ledger.RecordKindPlanVersion, "unit-b/3").check},
		{"cause before text", in("unit-b", ledger.Started{}, ledger.By{Registrant: testEngine, Cause: gone, Reason: "- x"}), targetErr(ledger.TargetRoleCause, ledger.RecordKindEvent, "event-gone").check},
		{"issue texts before By.Reason", in("unit-b", bad, ledger.By{Registrant: testEngine, Reason: "- x"}), wantErr{text: "EventInput.Payload.Issues[0].Text"}.check},
	})
}

// TestEventScope checks that the scope names the item, the submission of a
// return or an approval and the cause, with the closure and without the open
// graph, and holds the item of the event written.
func TestEventScope(t *testing.T) {
	f, d := eventBook()
	for _, tt := range []struct {
		name        string
		p           ledger.Payload
		submissions []ids.SubmissionID
	}{
		{"started", ledger.Started{}, nil},
		{"returned", validPayload(ledger.EventReturned), []ids.SubmissionID{"submission-s"}},
		{"approved", validPayload(ledger.EventApproved), []ids.SubmissionID{"submission-s"}},
	} {
		in := eventOn("unit-b", tt.p)
		in.By.Cause = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-d"}
		want := model.Scope{
			Items: []ids.ItemID{"unit-b"}, Closure: true, Submissions: tt.submissions, Decisions: []ids.DecisionID{"decision-d"},
		}
		got := (&recordEvent{in: in}).Scope()
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: scope = %+v, want %+v", tt.name, got, want)
		}
		in.By.Cause = ledger.Cause{}
		w, err := registerEvent(f.book, d, in)
		if err != nil || len(w.Events) != 1 || !slices.Contains(got.Items, w.Events[0].Item) {
			t.Errorf("%s: writes = %+v, error = %v, want one event on an item of the scope", tt.name, w, err)
		}
	}
}

// TestEventApplyDoesNotChangeBook checks that neither a call that writes nor
// one that fails changes the book, and that the same input gives the same
// writes.
func TestEventApplyDoesNotChangeBook(t *testing.T) {
	f, d := eventBook()
	before := deepCopy(f.book)
	in := eventOn("unit-b", validPayload(ledger.EventReturned))
	first, err := registerEvent(f.book, d, in)
	again, errAgain := registerEvent(f.book, d, in)
	if err != nil || errAgain != nil || len(first.Events) != 1 || !reflect.DeepEqual(first, again) {
		t.Errorf("writes = %+v then %+v, errors %v and %v, want the same event twice", first, again, err, errAgain)
	}
	_, err = registerEvent(f.book, d, eventOn("unit-b", ledger.Approved{Submission: "submission-gone"}))
	notFoundErr(ledger.RecordKindSubmission, "submission-gone").check(t, err)
	if !reflect.DeepEqual(f.book, before) {
		t.Error("Apply changed the book")
	}
}
