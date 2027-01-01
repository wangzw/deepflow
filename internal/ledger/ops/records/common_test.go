package records

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
)

// TestCheckBy checks the form of a registrant and a cause, and that a cause
// naming an event, decision or pending item must be in the Book while other
// causes are not looked up.
func TestCheckBy(t *testing.T) {
	f := newBook()
	f.item("task-3", ledger.ItemTask, projectP, "")
	f.book.Decisions["decision-12"] = ledger.DecisionRecord{ID: "decision-12", Project: projectP}
	f.book.Pendings["pending-9"] = ledger.PendingRecord{ID: "pending-9"}
	cause := func(c ledger.Cause) ledger.By { return ledger.By{Registrant: testEngine, Cause: c} }
	missing := func(k ledger.RecordKind, id string) error {
		return &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: k, ID: id}
	}
	for _, tc := range []struct {
		name  string
		by    ledger.By
		field string
		want  error
	}{
		{name: "engine", by: ledger.By{Registrant: testEngine}},
		{name: "run", by: ledger.By{Registrant: testRun}},
		{name: "control", by: ledger.By{Registrant: testControl}},
		{name: "unknown registrant", by: ledger.By{Registrant: ledger.Registrant{Kind: "user"}}, field: "By.Registrant.Kind"},
		{name: "run without run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun}}, field: "By.Registrant.Run"},
		{name: "control with run", by: ledger.By{Registrant: ledger.Registrant{
			Kind: ledger.RegistrantKindControl, Run: "run-5", Control: "pause-2",
		}}, field: "By.Registrant.Run"},
		{name: "engine with control", by: ledger.By{Registrant: ledger.Registrant{
			Kind: ledger.RegistrantKindEngine, Control: "pause-2",
		}}, field: "By.Registrant.Control"},
		{name: "cause with two fields", by: cause(ledger.Cause{
			Kind: ledger.CauseKindEvent, Event: "task-3/e1", Decision: "decision-12",
		}), field: "By.Cause.Decision"},
		{name: "cause without its field", by: cause(ledger.Cause{Kind: ledger.CauseKindPending}), field: "By.Cause.Pending"},
		{name: "cause of unknown kind", by: cause(ledger.Cause{Kind: "mail", Run: "run-5"}), field: "By.Cause.Kind"},
		{name: "cause field without kind", by: cause(ledger.Cause{Run: "run-5"}), field: "By.Cause.Kind"},
		{name: "cause event held", by: cause(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "task-3/e1"})},
		{name: "cause decision held", by: cause(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-12"})},
		{name: "cause pending held", by: cause(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-9"})},
		{
			name: "cause event missing", by: cause(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"}),
			want: missing(ledger.RecordKindEvent, "event-10"),
		},
		{
			name: "cause decision missing", by: cause(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-8"}),
			want: missing(ledger.RecordKindDecision, "decision-8"),
		},
		{
			name: "cause pending missing", by: cause(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-11"}),
			want: missing(ledger.RecordKindPending, "pending-11"),
		},
		{name: "cause run not looked up", by: cause(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-7"})},
		{name: "cause train report not looked up", by: cause(ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 4})},
		{name: "cause control not looked up", by: cause(ledger.Cause{Kind: ledger.CauseKindControl, Control: "resume-6"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkByForm(tc.by)
			if err == nil {
				err = checkCause(f.book, tc.by.Cause)
			}
			switch {
			case tc.field != "":
				assertError(t, err, ledger.ErrForm)
				if !strings.Contains(err.Error(), tc.field+" ") {
					t.Fatalf("error %q does not name %s", err, tc.field)
				}
			case tc.want != nil:
				assertError(t, err, tc.want)
			case err != nil:
				t.Fatalf("error = %v, want nil", err)
			}
		})
	}
}

// TestCheckText checks that a text defect becomes a *ledger.TextError with
// every field the text check reported, and that blank text passes.
func TestCheckText(t *testing.T) {
	long := strings.Repeat("x", 201)
	want := &ledger.TextError{
		Field: "By.Reason", Problem: ledger.TextProblemTooLong, Got: 201, Limit: 200,
		Message: ledgertext.Reason.Check("By.Reason", long).Error(),
	}
	if err := checkText(ledgertext.Reason, "By.Reason", long); !reflect.DeepEqual(err, want) {
		t.Fatalf("checkText(201 characters) = %#v, want %#v", err, want)
	}
	err := checkText(ledgertext.Reason, "Detail", "first\nsecond")
	got, ok := errors.AsType[*ledger.TextError](err)
	if !ok || got.Field != "Detail" || got.Problem != ledger.TextProblemNotOneLine || got.Line != 1 || got.Message != err.Error() {
		t.Fatalf("checkText(two lines) = %#v", err)
	}
	if !ledger.IsRecoverable(err) {
		t.Fatalf("a text error is not recoverable")
	}
	for _, text := range []string{"", " \t", "waits for the review of `unit-10`"} {
		if err := checkText(ledgertext.Reason, "By.Reason", text); err != nil {
			t.Fatalf("checkText(%q) = %v", text, err)
		}
	}
}

// TestLookups checks the typed lookups and the ended and plan-version checks:
// a missing record is a *ledger.NotFoundError named as the ledger names it, and
// a derivation error comes back unchanged.
func TestLookups(t *testing.T) {
	f := newBook()
	f.item("task-3", ledger.ItemTask, projectP, "")
	f.item("unit-9", ledger.ItemUnit, projectP, "task-3")
	started := f.event("unit-9", ledger.Started{})
	b := f.book
	if rec, err := find(b.Items, ledger.RecordKindItem, "unit-9"); err != nil || rec.ID != "unit-9" {
		t.Fatalf("find(unit-9) = %v, %v", rec.ID, err)
	}
	assertError(t, second(find(b.Items, ledger.RecordKindItem, "unit-10")), &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-10"})
	assertError(t, second(find(b.Holds, ledger.RecordKindHold, "hold-8")), &ledger.NotFoundError{Kind: ledger.RecordKindHold, ID: "hold-8"})
	if e, err := findEvent(b, started); err != nil || e.Kind != ledger.EventStarted {
		t.Fatalf("findEvent(%s) = %v, %v", started, e.Kind, err)
	}
	assertError(t, second(findEvent(b, "event-10")), &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "event-10"})

	failure := errors.New("book lacks the item")
	d := &fakeDerivation{
		ended:    map[ids.ItemID]bool{"task-3": true},
		versions: map[ids.ItemID]map[int]ledger.PlanVersionState{"unit-9": {2: ledger.PlanVersionStatePending}},
	}
	if err := checkNotEnded(d, b, "unit-9"); err != nil {
		t.Fatalf("checkNotEnded(unit-9) = %v", err)
	}
	assertError(t, checkNotEnded(d, b, "task-3"), ledger.ErrEnded)
	if err := checkPlanVersion(d, b, "unit-9", 2); err != nil {
		t.Fatalf("checkPlanVersion(unit-9, 2) = %v", err)
	}
	assertError(t, checkPlanVersion(d, b, "unit-9", 10), &ledger.NotFoundError{Kind: ledger.RecordKindPlanVersion, ID: "unit-9/10"})
	d.err = failure
	assertError(t, checkNotEnded(d, b, "unit-9"), failure)
	assertError(t, checkPlanVersion(d, b, "unit-9", 2), failure)
}

// TestNewEvent checks that a new event takes the next Seq of its item, deleted
// events included, and its identifier and time from the Env.
func TestNewEvent(t *testing.T) {
	f := newBook()
	f.item("unit-9", ledger.ItemUnit, projectP, "task-3")
	f.event("unit-9", ledger.Started{})
	f.book.Events["unit-9"][1].Deleted = &ledger.Deletion{At: testNow, By: testEngine, Reason: "registered twice"}
	before := f.book.Events["unit-9"]
	by := ledger.By{Registrant: testRun, Reason: "the plan is ready"}
	got := newEvent(f.book, testEnv(), "unit-9", ledger.PlanRegistered{Version: 1}, by)
	want := ledger.EventRecord{
		ID: "event-8", Item: "unit-9", Seq: 3, Kind: ledger.EventPlanRegistered,
		Payload: ledger.PlanRegistered{Version: 1}, By: by, At: testNow,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("newEvent = %#v, want %#v", got, want)
	}
	if len(f.book.Events["unit-9"]) != len(before) {
		t.Fatalf("newEvent changed the Book")
	}
	if got := newEvent(f.book, testEnv(), "unit-10", ledger.Started{}, by); got.Seq != 1 {
		t.Fatalf("first event Seq = %d, want 1", got.Seq)
	}
}

func second[T any](_ T, err error) error { return err }

// TestRecordRulesNameInputTypeInPaths checks that every form or text refusal
// of a record rule names the input field by a path rooted at the input's type
// name, or at By.
func TestRecordRulesNameInputTypeInPaths(t *testing.T) {
	derivation := func(ended bool, in ids.ItemID) *fakeDerivation {
		return &fakeDerivation{ended: map[ids.ItemID]bool{in: ended}}
	}
	for _, tc := range []struct {
		name string
		path string
		text bool
		run  func() error
	}{
		{name: "wait unit is a task", path: "WaitInput.Unit", run: func() error {
			in := changed(waitInput(testEngine, "waits"), unitIs("task-3"))
			return second((&startWait{in: in, derivation: derivation(false, in.Unit), cycles: &fakeCycles{}}).Apply(waitBook(nil)(), testEnv()))
		}},
		{name: "wait counterpart is a task", path: "WaitInput.On", run: func() error {
			in := changed(waitInput(testEngine, "waits"), counterIs("task-4"))
			return second((&startWait{in: in, derivation: derivation(false, in.Unit), cycles: &fakeCycles{}}).Apply(waitBook(nil)(), testEnv()))
		}},
		{name: "wait reason blank", path: "By.Reason", run: func() error {
			in := changed(waitInput(testEngine, "waits"), blankReason)
			return second((&startWait{in: in, derivation: derivation(false, in.Unit), cycles: &fakeCycles{}}).Apply(waitBook(nil)(), testEnv()))
		}},
		{name: "hold item is a work item", path: "HoldInput.Item", run: func() error {
			in := edited(placeInput(), func(in *ledger.HoldInput) { in.Item = "work-11" })
			return second((&placeHold{in: in, derivation: derivation(false, in.Item)}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold reason blank", path: "HoldInput.Reason", run: func() error {
			in := edited(placeInput(), func(in *ledger.HoldInput) { in.Reason = " " })
			return second((&placeHold{in: in, derivation: derivation(false, in.Item)}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold awaits two things", path: "HoldInput.Awaiting", run: func() error {
			in := edited(placeInput(), func(in *ledger.HoldInput) { in.Awaiting.Change = "the plan" })
			return second((&placeHold{in: in, derivation: derivation(false, in.Item)}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold detail on two lines", path: "HoldInput.Detail", text: true, run: func() error {
			in := edited(placeInput(), func(in *ledger.HoldInput) { in.Detail = "waits\nfor it" })
			return second((&placeHold{in: in, derivation: derivation(false, in.Item)}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold update of a released hold", path: "HoldUpdateInput.Hold", run: func() error {
			in := ledger.HoldUpdateInput{Hold: holdReleased, By: ledger.By{Registrant: testEngine}}
			return second((&updateHold{in: in}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold update awaits two things", path: "HoldUpdateInput.Awaiting", run: func() error {
			in := ledger.HoldUpdateInput{
				Hold: holdLive, Awaiting: ledger.HoldAwaiting{Pending: pendingNew, Change: "the plan"},
				By: ledger.By{Registrant: testEngine},
			}
			return second((&updateHold{in: in}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "hold release reason blank", path: "By.Reason", run: func() error {
			in := ledger.HoldReleaseInput{Hold: holdLive, By: ledger.By{Registrant: testEngine}}
			return second((&releaseHold{in: in}).Apply(holdBook(nil)(), testEnv()))
		}},
		{name: "plan item is a work item", path: "PlanVersionInput.Item", run: func() error {
			in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.Item = "work-11" })
			return second(applyPlan(in, planBook(nil)(), false))
		}},
		{name: "plan copy path blank", path: "PlanVersionInput.CopyPath", run: func() error {
			in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.CopyPath = "" })
			return second(applyPlan(in, planBook(nil)(), false))
		}},
		{name: "plan digest blank", path: "PlanVersionInput.Digest", run: func() error {
			in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.Digest = "" })
			return second(applyPlan(in, planBook(nil)(), false))
		}},
		{name: "plan credential blank", path: "PlanVersionInput.Credentials", run: func() error {
			in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.Credentials = []string{" "} })
			return second(applyPlan(in, planBook(nil)(), false))
		}},
		{name: "size event is not landed", path: "SizeInput.Event", run: func() error {
			in := edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = startedEvent })
			return second(applySize(in, sizeBook(nil)()))
		}},
		{name: "size negative", path: "SizeInput.Size.TestDeleted", run: func() error {
			in := edited(sizeInput(), func(in *ledger.SizeInput) { in.Size.TestDeleted = -1 })
			return second(applySize(in, sizeBook(nil)()))
		}},
		{name: "size differs", path: "SizeInput.Size", run: func() error {
			in := edited(sizeInput(), func(in *ledger.SizeInput) { in.Event = landedWithSize; in.Size = sizeB })
			return second(applySize(in, sizeBook(nil)()))
		}},
		{name: "submission unit is a task", path: "SubmissionInput.Unit", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Unit = "task-3" })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission base blank", path: "SubmissionInput.Commits.Base", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Commits = &ledger.CommitRange{Tip: "c0ffee9"} })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission tip blank", path: "SubmissionInput.Commits.Tip", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Commits = &ledger.CommitRange{Base: "c0ffee1"} })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission evidence without path", path: "SubmissionInput.Evidence.Path", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Evidence = &ledger.Artifact{Digest: "d"} })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission report without digest", path: "SubmissionInput.Report.Digest", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Report = &ledger.Artifact{Path: "p"} })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission commits without size", path: "SubmissionInput.Size", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Size = nil })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "submission size negative", path: "SubmissionInput.Size.Files", run: func() error {
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Size.Files = -1 })
			return second(applySubmission(in, submissionBook(nil)()))
		}},
		{name: "repoint reason too long", path: "By.Reason", text: true, run: func() error {
			in := edited(repointInput(), func(in *ledger.RepointInput) { in.By.Reason = strings.Repeat("x", 201) })
			return second(applyRepoint(in, submissionBook(nil)()))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run()
			if tc.text {
				got, ok := errors.AsType[*ledger.TextError](err)
				if !ok || got.Field != tc.path {
					t.Fatalf("error = %v, want a text error at %s", err, tc.path)
				}
				return
			}
			if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), ": "+tc.path+" ") {
				t.Fatalf("error = %v, want a form error at %s", err, tc.path)
			}
		})
	}
}
