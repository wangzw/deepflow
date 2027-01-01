package decisions

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// earlierAnswer is the answer of pendingBook's pending-d.
var earlierAnswer = ledger.PendingAnswer{At: testNow.Add(-time.Hour), Text: "origin/main", By: testControl}

// pendingBook returns decisionBook's builder with two more pending items on
// item-u: pending-d, answered with earlierAnswer, and pending-w, withdrawn.
func pendingBook() *bookBuilder {
	f := decisionBook()
	subject := ledger.PendingSubject{Project: testProject, Item: "item-u"}
	answer := earlierAnswer
	f.pending("pending-d", ledger.PendingRecord{Subject: subject, Answer: &answer})
	f.pending("pending-w", ledger.PendingRecord{Subject: subject, Withdrawn: &ledger.Removal{
		At: testNow.Add(-time.Hour), By: testEngine, Reason: "the question is moot",
	}})
	return f
}

// itemPending returns a pending item on item-u that run-r raises, with every
// field set and no project in the subject.
func itemPending() ledger.PendingInput {
	return ledger.PendingInput{
		Subject: ledger.PendingSubject{Item: "item-u"}, Kind: ledger.PendingKindDecision, Raiser: "run-r",
		Stops: ledger.PendingStopsItem, Question: "Which base does the unit cut from?",
		Background: "The plan names a branch that has landed.", Options: []string{"origin/main", "the old branch"},
		Recommendation: "Cut from origin/main.", By: ledger.By{Registrant: testRun, Reason: "the base is unclear"},
	}
}

// projectPending returns a blocker on otherProject that the engine raises,
// described by a credential's name.
func projectPending() ledger.PendingInput {
	in := itemPending()
	in.Subject = ledger.PendingSubject{Project: otherProject, Credential: "build-key"}
	in.Kind, in.Raiser, in.Stops = ledger.PendingKindBlocker, "", ledger.PendingStopsAction
	in.By = ledger.By{Registrant: testEngine, Reason: "the key is missing"}
	return in
}

// pendingRecord returns the record RaisePending writes for in with subject s,
// testEnv's first identifier and testNow.
func pendingRecord(in ledger.PendingInput, s ledger.PendingSubject) ledger.PendingRecord {
	return ledger.PendingRecord{
		ID: "pending-9999", Subject: s, Kind: in.Kind, Raiser: in.Raiser, Stops: in.Stops, Question: in.Question,
		Background: in.Background, Options: in.Options, Recommendation: in.Recommendation, RaisedAt: testNow, By: in.By,
	}
}

// applyMutation applies m to b with testEnv and fails the test when that
// changed b.
func applyMutation(t *testing.T, b *model.Book, m model.Mutation) (model.Writes, error) {
	t.Helper()
	before := deepCopy(b)
	w, err := m.Apply(b, testEnv())
	if !reflect.DeepEqual(b, before) {
		t.Errorf("Apply(%T) changed the Book", m)
	}
	return w, err
}

// isTextAt reports whether err is a text error at field with limit.
func isTextAt(err error, field string, limit int) bool {
	te, ok := errors.AsType[*ledger.TextError](err)
	return ok && te.Field == field && te.Limit == limit
}

// TestRaisePendingWrites checks that a pending item becomes one record with
// the given content, a new identifier, the clock's time and the input's By.
func TestRaisePendingWrites(t *testing.T) {
	tests := []struct {
		name    string
		in      ledger.PendingInput
		subject ledger.PendingSubject
	}{
		{"item subject", itemPending(), ledger.PendingSubject{Project: testProject, Item: "item-u"}},
		{"project subject", projectPending(), projectPending().Subject},
	}
	for _, tt := range tests {
		w, err := applyMutation(t, pendingBook().book, raisePending{tt.in})
		want := model.Writes{By: tt.in.By, Pendings: []ledger.PendingRecord{pendingRecord(tt.in, tt.subject)}}
		if err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("Apply(%s) = %+v, %v; want %+v", tt.name, w, err, want)
		}
	}
}

// TestPendingScope checks that each operation names what it reads: the
// subject's item and project of a new pending item, the pending item a call
// is about, and the cause's record.
func TestPendingScope(t *testing.T) {
	cause := ledger.Cause{Kind: ledger.CauseKindEvent, Event: "item-u/e1"}
	item := itemPending()
	item.By.Cause = cause
	named := item
	named.Subject.Project = testProject
	by := ledger.By{Registrant: testEngine, Cause: cause, Reason: "the engine saw it"}
	self := ledger.By{Registrant: testEngine, Cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-n"}}
	events, pendings := []ids.EventID{"item-u/e1"}, []ids.PendingID{"pending-n"}
	tests := []struct {
		name string
		m    model.Mutation
		want model.Scope
	}{
		{"raise on an item", raisePending{item}, model.Scope{Items: []ids.ItemID{"item-u"}, Events: events}},
		{
			"raise on an item with its project",
			raisePending{named},
			model.Scope{Items: []ids.ItemID{"item-u"}, Events: events, Projects: []ids.ProjectID{testProject}},
		},
		{"raise on a project", raisePending{projectPending()}, model.Scope{Projects: []ids.ProjectID{otherProject}}},
		{"note", notePending{ledger.PendingNoteInput{Pending: "pending-n", By: by}}, model.Scope{Events: events, Pendings: pendings}},
		{"answer", answerPending{ledger.PendingAnswerInput{Pending: "pending-n", By: by}}, model.Scope{Events: events, Pendings: pendings}},
		{"withdraw", withdrawPending{ledger.PendingWithdrawInput{Pending: "pending-n", By: by}}, model.Scope{Events: events, Pendings: pendings}},
		{"cause is the pending item", notePending{ledger.PendingNoteInput{Pending: "pending-n", By: self}}, model.Scope{Pendings: pendings}},
	}
	for _, tt := range tests {
		if got := tt.m.Scope(); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("Scope(%s) = %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// TestRaisePendingSubject checks the forms of a subject, that it exists, and
// that an item subject is stored with the item's project.
func TestRaisePendingSubject(t *testing.T) {
	b := pendingBook().book
	onItem := ledger.PendingSubject{Project: testProject, Item: "item-u"}
	tests := []struct {
		name    string
		subject ledger.PendingSubject
		want    ledger.PendingSubject // the stored subject when accepted
		form    string                // the field a form error names
		missing *ledger.NotFoundError
	}{
		{name: "item", subject: ledger.PendingSubject{Item: "item-u"}, want: onItem},
		{name: "item with its project", subject: onItem, want: onItem},
		{name: "item with a target branch", subject: ledger.PendingSubject{Item: "item-u", TargetBranch: "main"}, form: "PendingInput.Subject"},
		{name: "item with a credential", subject: ledger.PendingSubject{Item: "item-u", Credential: "build-key"}, form: "PendingInput.Subject"},
		{name: "item with a report", subject: ledger.PendingSubject{Item: "item-u", Report: "report-1"}, form: "PendingInput.Subject"},
		{name: "item of another project", subject: ledger.PendingSubject{Project: otherProject, Item: "item-u"}, form: "PendingInput.Subject.Project"},
		{name: "project", subject: ledger.PendingSubject{Project: otherProject}, want: ledger.PendingSubject{Project: otherProject}},
		{
			name: "project with a target branch", subject: ledger.PendingSubject{Project: otherProject, TargetBranch: "release"},
			want: ledger.PendingSubject{Project: otherProject, TargetBranch: "release"},
		},
		{
			name: "project with a report", subject: ledger.PendingSubject{Project: otherProject, Report: "report-1"},
			want: ledger.PendingSubject{Project: otherProject, Report: "report-1"},
		},
		{
			name: "project with two descriptions", form: "PendingInput.Subject",
			subject: ledger.PendingSubject{Project: otherProject, TargetBranch: "release", Credential: "build-key"},
		},
		{
			name: "project with three descriptions", form: "PendingInput.Subject",
			subject: ledger.PendingSubject{Project: otherProject, TargetBranch: "release", Credential: "build-key", Report: "report-1"},
		},
		{name: "neither item nor project", form: "PendingInput.Subject.Project"},
		{
			name: "unknown item", subject: ledger.PendingSubject{Item: "item-x", Report: "report-1"},
			missing: &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "item-x"},
		},
		{
			name: "unregistered project", subject: ledger.PendingSubject{Project: "project-x", TargetBranch: "release", Report: "report-1"},
			missing: &ledger.NotFoundError{Kind: ledger.RecordKindProject, ID: "project-x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := itemPending()
			in.Subject = tt.subject
			w, err := applyMutation(t, b, raisePending{in})
			switch {
			case tt.form != "":
				if !isForm(err, tt.form) {
					t.Fatalf("Apply() = %+v, %v; want ErrForm naming %s", w, err, tt.form)
				}
			case tt.missing != nil:
				if nf, _ := errors.AsType[*ledger.NotFoundError](err); !reflect.DeepEqual(nf, tt.missing) {
					t.Fatalf("Apply() = %#v, want %#v", err, tt.missing)
				}
			case err != nil || len(w.Pendings) != 1 || w.Pendings[0].Subject != tt.want:
				t.Fatalf("Apply() = %+v, %v; want one pending item with subject %+v", w, err, tt.want)
			}
		})
	}
}

// TestRaisePendingRequired checks the kind, the stops, the required content
// and By, and that form comes before the cause and the cause before texts.
func TestRaisePendingRequired(t *testing.T) {
	b := pendingBook().book
	tests := []struct {
		name   string
		change func(*ledger.PendingInput)
		field  string // the field the form error names; empty when accepted
	}{
		{"every field", func(*ledger.PendingInput) {}, ""},
		{"no recommendation", func(in *ledger.PendingInput) { in.Recommendation = "" }, ""},
		{"raised by the engine", func(in *ledger.PendingInput) { in.Raiser, in.By.Registrant = "", testEngine }, ""},
		{"no kind", func(in *ledger.PendingInput) { in.Kind = "" }, "PendingInput.Kind"},
		{"unknown kind", func(in *ledger.PendingInput) { in.Kind = "question" }, "PendingInput.Kind"},
		{"no stops", func(in *ledger.PendingInput) { in.Stops = "" }, "PendingInput.Stops"},
		{"unknown stops", func(in *ledger.PendingInput) { in.Stops = "unit" }, "PendingInput.Stops"},
		{"blank question", func(in *ledger.PendingInput) { in.Question = " " }, "PendingInput.Question"},
		{"blank background", func(in *ledger.PendingInput) { in.Background = "\n" }, "PendingInput.Background"},
		{"no options", func(in *ledger.PendingInput) { in.Options = nil }, "PendingInput.Options"},
		{"an empty option list", func(in *ledger.PendingInput) { in.Options = []string{} }, "PendingInput.Options"},
		{"blank option", func(in *ledger.PendingInput) { in.Options[1] = "\t" }, "PendingInput.Options[1]"},
		{"malformed registrant", func(in *ledger.PendingInput) { in.By.Registrant.Run = "" }, "By.Registrant.Run"},
		{"malformed cause", func(in *ledger.PendingInput) { in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent} }, "By.Cause.Event"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := itemPending()
			tt.change(&in)
			w, err := applyMutation(t, b, raisePending{in})
			if tt.field == "" {
				if err != nil || len(w.Pendings) != 1 {
					t.Fatalf("Apply() = %+v, %v; want one pending item", w, err)
				}
				return
			}
			if !isForm(err, tt.field) {
				t.Fatalf("Apply() = %+v, %v; want ErrForm naming %s", w, err, tt.field)
			}
		})
	}

	want := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-x"}
	in := itemPending()
	in.By.Cause = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-x"}
	in.Question = strings.Repeat("q", 201)
	if _, err := applyMutation(t, b, raisePending{in}); !reflect.DeepEqual(asTargetError(err), want) {
		t.Errorf("Apply(missing cause, bad text) = %#v, want %#v", err, want)
	}
	in.Background = ""
	if _, err := applyMutation(t, b, raisePending{in}); !isForm(err, "PendingInput.Background") {
		t.Errorf("Apply(missing cause, no background) = %v, want ErrForm naming PendingInput.Background", err)
	}
}

// asTargetError returns err's *ledger.TargetNotFoundError, nil when it has
// none.
func asTargetError(err error) *ledger.TargetNotFoundError {
	tn, _ := errors.AsType[*ledger.TargetNotFoundError](err)
	return tn
}

// TestRaisePendingTexts checks each text against its field's format, with the
// field's path, whoever raises the pending item.
func TestRaisePendingTexts(t *testing.T) {
	b := pendingBook().book
	tests := []struct {
		change func(*ledger.PendingInput)
		field  string
		limit  int
	}{
		{func(in *ledger.PendingInput) { in.Question = strings.Repeat("q", 201) }, "PendingInput.Question", 200},
		{func(in *ledger.PendingInput) { in.Background = paragraphs(375, 375, 375, 370) }, "PendingInput.Background", 1500},
		{func(in *ledger.PendingInput) { in.Options[1] = strings.Repeat("o", 121) }, "PendingInput.Options[1]", 120},
		{func(in *ledger.PendingInput) { in.Recommendation = paragraphs(300, 299) }, "PendingInput.Recommendation", 600},
		{func(in *ledger.PendingInput) { in.By.Reason = strings.Repeat("r", 201) }, "By.Reason", 200},
	}
	for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
		for _, tt := range tests {
			t.Run(string(r.Kind)+"/"+tt.field, func(t *testing.T) {
				in := itemPending()
				in.By.Registrant = r
				tt.change(&in)
				if _, err := applyMutation(t, b, raisePending{in}); !isTextAt(err, tt.field, tt.limit) {
					t.Fatalf("Apply() = %#v, want a text error at %s with limit %d", err, tt.field, tt.limit)
				}
			})
		}
	}
}

// TestNotePending checks that a note is appended each time, on any pending
// item, as written and whatever its length.
func TestNotePending(t *testing.T) {
	f := pendingBook()
	rec := f.book.Pendings["pending-n"]
	rec.Notes = []ledger.PendingNote{{At: testNow.Add(-time.Minute), Text: "retried"}}
	f.book.Pendings["pending-n"] = rec
	by := ledger.By{Registrant: testEngine, Reason: "the key is still missing"}
	long := "# Retried\n\n" + strings.Repeat("n", 4989)
	tests := []struct {
		name string
		id   ids.PendingID
		text string
	}{
		{"same text as an earlier note", "pending-n", "retried"},
		{"long note with a heading", "pending-n", long},
		{"answered item", "pending-d", "retried"},
		{"withdrawn item", "pending-w", "retried"},
	}
	for _, tt := range tests {
		w, err := applyMutation(t, f.book, notePending{ledger.PendingNoteInput{Pending: tt.id, Text: tt.text, By: by}})
		want := model.Writes{By: by, PendingNotes: []model.PendingNoteWrite{
			{Pending: tt.id, Note: ledger.PendingNote{At: testNow, Text: tt.text}},
		}}
		if err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("Apply(%s) = %+v, %v; want %+v", tt.name, w, err, want)
		}
	}
	if _, err := applyMutation(t, f.book, notePending{ledger.PendingNoteInput{Pending: "pending-n", Text: " ", By: by}}); !isForm(err, "PendingNoteInput.Text") {
		t.Errorf("Apply(blank note) = %v, want ErrForm naming PendingNoteInput.Text", err)
	}
}

// TestAnswerPendingFirst checks that the first answer is recorded with the
// clock's time and the registrant, also on a withdrawn pending item.
func TestAnswerPendingFirst(t *testing.T) {
	b := pendingBook().book
	by := ledger.By{Registrant: testControl, Reason: "the user answered"}
	for _, id := range []ids.PendingID{"pending-n", "pending-w"} {
		w, err := applyMutation(t, b, answerPending{ledger.PendingAnswerInput{Pending: id, Text: "the old branch", By: by}})
		want := model.Writes{By: by, PendingAnswers: []model.PendingAnswerWrite{
			{Pending: id, Answer: ledger.PendingAnswer{At: testNow, Text: "the old branch", By: testControl}},
		}}
		if err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("Apply(answer %s) = %+v, %v; want %+v", id, w, err, want)
		}
	}
	if _, err := applyMutation(t, b, answerPending{ledger.PendingAnswerInput{Pending: "pending-n", Text: "\n", By: by}}); !isForm(err, "PendingAnswerInput.Text") {
		t.Errorf("Apply(blank answer) = %v, want ErrForm naming PendingAnswerInput.Text", err)
	}
}

// TestAnswerConflictReturnsExisting checks that a different answer fails with
// the existing one, writes nothing, and comes after form and before texts.
func TestAnswerConflictReturnsExisting(t *testing.T) {
	b := pendingBook().book
	for _, by := range []ledger.By{
		{Registrant: testControl, Reason: "the user answered again"},
		{Registrant: testControl, Reason: strings.Repeat("r", 201)},
	} {
		w, err := applyMutation(t, b, answerPending{ledger.PendingAnswerInput{Pending: "pending-d", Text: "the old branch", By: by}})
		ae, ok := errors.AsType[*ledger.AnsweredError](err)
		if !ok || !reflect.DeepEqual(ae.Existing, earlierAnswer) || !ledger.IsRecoverable(err) || !reflect.DeepEqual(w, model.Writes{}) {
			t.Errorf("Apply(different answer, reason of %d) = %+v, %#v; want the existing answer", len(by.Reason), w, err)
		}
	}
	in := ledger.PendingAnswerInput{Pending: "pending-d", Text: "", By: ledger.By{Registrant: testControl}}
	if _, err := applyMutation(t, b, answerPending{in}); !isForm(err, "PendingAnswerInput.Text") {
		t.Errorf("Apply(blank answer to an answered item) = %v, want ErrForm naming PendingAnswerInput.Text", err)
	}
}

// TestAnswerPendingRepeat checks that the same answer again writes nothing,
// whoever gives it, unless its input is invalid.
func TestAnswerPendingRepeat(t *testing.T) {
	b := pendingBook().book
	for _, r := range []ledger.Registrant{testControl, testEngine} {
		in := ledger.PendingAnswerInput{Pending: "pending-d", Text: earlierAnswer.Text, By: ledger.By{Registrant: r}}
		if w, err := applyMutation(t, b, answerPending{in}); err != nil || !reflect.DeepEqual(w, model.Writes{}) {
			t.Errorf("Apply(same answer by %s) = %+v, %v; want nothing written", r.Kind, w, err)
		}
	}
	in := ledger.PendingAnswerInput{
		Pending: "pending-d", Text: earlierAnswer.Text, By: ledger.By{Registrant: testControl, Reason: strings.Repeat("r", 201)},
	}
	if _, err := applyMutation(t, b, answerPending{in}); !isTextAt(err, "By.Reason", 200) {
		t.Errorf("Apply(same answer, reason too long) = %#v, want a text error at By.Reason", err)
	}
}

// TestAnswerTextIsUserWords checks that an answer is kept as the user wrote
// it, whatever its length and markup.
func TestAnswerTextIsUserWords(t *testing.T) {
	head := "# My answer\n\n![a picture](https://example.com/a.png)\n\n<b>raw</b>\n\n"
	text := head + strings.Repeat("a", 5000-len(head))
	by := ledger.By{Registrant: testControl}
	w, err := applyMutation(t, pendingBook().book, answerPending{ledger.PendingAnswerInput{Pending: "pending-n", Text: text, By: by}})
	if err != nil || len(w.PendingAnswers) != 1 || w.PendingAnswers[0].Answer.Text != text {
		t.Errorf("Apply(answer of 5,000 characters with markup) = %+v, %v; want it kept", w, err)
	}
}

// TestWithdrawPending checks the first withdrawal, also of an answered item;
// that a repeat writes nothing and keeps the first reason; and that the
// reason is required and checked, also on a repeat.
func TestWithdrawPending(t *testing.T) {
	b := pendingBook().book
	by := ledger.By{Registrant: testEngine, Reason: "the unit was cancelled"}
	for _, id := range []ids.PendingID{"pending-n", "pending-d"} {
		w, err := applyMutation(t, b, withdrawPending{ledger.PendingWithdrawInput{Pending: id, By: by}})
		want := model.Writes{By: by, PendingWithdrawals: []model.PendingWithdrawal{
			{Pending: id, Removal: ledger.Removal{At: testNow, By: testEngine, Reason: by.Reason}},
		}}
		if err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("Apply(withdraw %s) = %+v, %v; want %+v", id, w, err, want)
		}
	}
	if w, err := applyMutation(t, b, withdrawPending{ledger.PendingWithdrawInput{Pending: "pending-w", By: by}}); err != nil ||
		!reflect.DeepEqual(w, model.Writes{}) {
		t.Errorf("Apply(withdraw again) = %+v, %v; want nothing written", w, err)
	}
	for _, id := range []ids.PendingID{"pending-n", "pending-w"} {
		for _, reason := range []string{"", " "} {
			in := ledger.PendingWithdrawInput{Pending: id, By: ledger.By{Registrant: testEngine, Reason: reason}}
			if _, err := applyMutation(t, b, withdrawPending{in}); !isForm(err, "By.Reason") {
				t.Errorf("Apply(withdraw %s with reason %q) = %v, want ErrForm naming By.Reason", id, reason, err)
			}
		}
		in := ledger.PendingWithdrawInput{Pending: id, By: ledger.By{Registrant: testEngine, Reason: strings.Repeat("r", 201)}}
		if _, err := applyMutation(t, b, withdrawPending{in}); !isTextAt(err, "By.Reason", 200) {
			t.Errorf("Apply(withdraw %s, reason too long) = %#v, want a text error at By.Reason", id, err)
		}
	}
}

// TestPendingNotFound checks that each call on a pending item fails with
// *ledger.NotFoundError when the item is unknown, before any form check.
func TestPendingNotFound(t *testing.T) {
	b := pendingBook().book
	by := ledger.By{Registrant: testEngine}
	want := &ledger.NotFoundError{Kind: ledger.RecordKindPending, ID: "pending-x"}
	for _, m := range []model.Mutation{
		notePending{ledger.PendingNoteInput{Pending: "pending-x", By: by}},
		answerPending{ledger.PendingAnswerInput{Pending: "pending-x", By: by}},
		withdrawPending{ledger.PendingWithdrawInput{Pending: "pending-x", By: by}},
	} {
		_, err := applyMutation(t, b, m)
		if nf, _ := errors.AsType[*ledger.NotFoundError](err); !reflect.DeepEqual(nf, want) {
			t.Errorf("Apply(%T) = %#v, want %#v", m, err, want)
		}
	}
}

// TestPendingCallsCheckBy checks By on the calls on an existing pending
// item: its form, then the cause, then the reason's text, whoever registers.
func TestPendingCallsCheckBy(t *testing.T) {
	b := pendingBook().book
	calls := []struct {
		name string
		call func(ledger.By) model.Mutation
	}{
		{"note", func(by ledger.By) model.Mutation {
			return notePending{ledger.PendingNoteInput{Pending: "pending-n", Text: "retried", By: by}}
		}},
		{"answer", func(by ledger.By) model.Mutation {
			return answerPending{ledger.PendingAnswerInput{Pending: "pending-n", Text: "yes", By: by}}
		}},
		{"withdraw", func(by ledger.By) model.Mutation {
			return withdrawPending{ledger.PendingWithdrawInput{Pending: "pending-n", By: by}}
		}},
	}
	missing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-x"}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			ok := ledger.By{
				Registrant: testRun, Cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-d"}, Reason: "the plan says so",
			}
			if _, err := applyMutation(t, b, c.call(ok)); err != nil {
				t.Errorf("Apply(cause pending-d) = %v, want success", err)
			}
			bad := ok
			bad.Registrant.Run = ""
			if _, err := applyMutation(t, b, c.call(bad)); !isForm(err, "By.Registrant.Run") {
				t.Errorf("Apply(malformed registrant) = %v, want ErrForm naming By.Registrant.Run", err)
			}
			gone := ok
			gone.Cause, gone.Reason = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-x"}, strings.Repeat("r", 201)
			if _, err := applyMutation(t, b, c.call(gone)); !reflect.DeepEqual(asTargetError(err), missing) {
				t.Errorf("Apply(missing cause, reason too long) = %#v, want %#v", err, missing)
			}
			for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
				long := ledger.By{Registrant: r, Reason: strings.Repeat("r", 201)}
				if _, err := applyMutation(t, b, c.call(long)); !isTextAt(err, "By.Reason", 200) {
					t.Errorf("Apply(reason too long by %s) = %#v, want a text error at By.Reason", r.Kind, err)
				}
			}
		})
	}
}
