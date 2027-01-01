package decisions

import (
	"cmp"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// The events of amendBook that the tests correct and delete.
const (
	unitStarted  ids.EventID = "item-u/e2"
	unitReturned ids.EventID = "item-u/e3"
	workStarted  ids.EventID = "item-w/e2"
	workDone     ids.EventID = "item-w/e3"
)

// fixBy is the By of a correction or a deletion the user asks for.
var fixBy = ledger.By{Registrant: testControl, Reason: "the user asked for it"}

// amendBook returns decisionBook's builder with, on item-u, a started event
// and a returned event with issues issue-1 and issue-2; work item item-w under
// item-u, started and completed; decision-s, the record of sessionDecision;
// and decision-u, a user's decision with only a question and a choice.
func amendBook() *bookBuilder {
	f := decisionBook()
	f.event("item-u", ledger.Started{})
	f.event("item-u", ledger.Returned{Submission: "submission-1", Issues: []ledger.ReviewIssue{
		{ID: "issue-1", Text: "The test is missing."}, {ID: "issue-2", Text: "The design is stale."},
	}})
	f.workItem("item-w", "item-u")
	f.event("item-w", ledger.Started{})
	f.event("item-w", ledger.Completed{})
	f.decision("decision-s", asRecord(sessionDecision()))
	f.decision("decision-u", ledger.DecisionRecord{
		Project: testProject, Source: ledger.DecisionSourceUser, Question: "Which base?", Choice: "origin/main",
		By: ledger.By{Registrant: testControl},
	})
	return f
}

// eventCorrection returns the correction of event e with f, by fixBy.
func eventCorrection(e ids.EventID, f ledger.EventFix) correct {
	return correct{ledger.CorrectionInput{Event: e, EventFix: &f, By: fixBy}}
}

// decisionCorrection returns the correction of decision d with f, by fixBy.
func decisionCorrection(d ids.DecisionID, f ledger.DecisionFix) correct {
	return correct{ledger.CorrectionInput{Decision: d, DecisionFix: &f, By: fixBy}}
}

// eventWrites returns the writes of a correction of event e by fixBy that
// replaces the values old with now.
func eventWrites(e ids.EventID, old, now ledger.EventFix) model.Writes {
	return model.Writes{By: fixBy, Corrections: []model.CorrectionWrite{{
		Event: e, Record: ledger.CorrectionRecord{At: testNow, By: testControl, Reason: fixBy.Reason, Event: &old}, NewEvent: &now,
	}}}
}

// decisionWrites returns the writes of a correction of decision d by fixBy
// that replaces the values old with now.
func decisionWrites(d ids.DecisionID, old, now ledger.DecisionFix) model.Writes {
	return model.Writes{By: fixBy, Corrections: []model.CorrectionWrite{{
		Decision: d, Record: ledger.CorrectionRecord{At: testNow, By: testControl, Reason: fixBy.Reason, Decision: &old},
		NewDecision: &now,
	}}}
}

// TestCorrectTargetForm checks that a correction names exactly one event or
// decision with its fix, and that the fix sets a field.
func TestCorrectTargetForm(t *testing.T) {
	b := amendBook().book
	ev, dec := &ledger.EventFix{Reason: new("seen")}, &ledger.DecisionFix{Undo: new("Revert it.")}
	tests := []struct {
		name  string
		in    ledger.CorrectionInput
		field string
	}{
		{"no target", ledger.CorrectionInput{EventFix: ev}, "CorrectionInput.Event"},
		{"both targets", ledger.CorrectionInput{Event: unitStarted, Decision: "decision-s", EventFix: ev, DecisionFix: dec}, "CorrectionInput.Event"},
		{"event without fix", ledger.CorrectionInput{Event: unitStarted}, "CorrectionInput.EventFix"},
		{"event with decision fix", ledger.CorrectionInput{Event: unitStarted, DecisionFix: dec}, "CorrectionInput.EventFix"},
		{"event with both fixes", ledger.CorrectionInput{Event: unitStarted, EventFix: ev, DecisionFix: dec}, "CorrectionInput.EventFix"},
		{"empty event fix", ledger.CorrectionInput{Event: unitStarted, EventFix: &ledger.EventFix{}}, "CorrectionInput.EventFix"},
		{"decision without fix", ledger.CorrectionInput{Decision: "decision-s"}, "CorrectionInput.DecisionFix"},
		{"decision with event fix", ledger.CorrectionInput{Decision: "decision-s", EventFix: ev}, "CorrectionInput.DecisionFix"},
		{"decision with both fixes", ledger.CorrectionInput{Decision: "decision-s", EventFix: ev, DecisionFix: dec}, "CorrectionInput.DecisionFix"},
		{"empty decision fix", ledger.CorrectionInput{Decision: "decision-s", DecisionFix: &ledger.DecisionFix{}}, "CorrectionInput.DecisionFix"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.By = fixBy
			if _, err := applyMutation(t, b, correct{tt.in}); !isForm(err, tt.field) {
				t.Errorf("Apply() = %v, want ErrForm naming %s", err, tt.field)
			}
		})
	}
}

// TestCorrectKeepsBefore checks that a correction records the values it
// replaces of exactly the fields it changes, also on a deleted event.
func TestCorrectKeepsBefore(t *testing.T) {
	b := amendBook().book
	cause := ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-s"}
	w, err := applyMutation(t, b, eventCorrection(unitReturned, ledger.EventFix{
		Reason: new("the reviewer returned it"), Cause: &cause,
		IssueTexts: map[string]string{"issue-1": "The test is missing.", "issue-2": "The design names the old base."},
	}))
	want := eventWrites(unitReturned,
		ledger.EventFix{Reason: new("the engine saw it"), Cause: &ledger.Cause{}, IssueTexts: map[string]string{"issue-2": "The design is stale."}},
		ledger.EventFix{Reason: new("the reviewer returned it"), Cause: &cause, IssueTexts: map[string]string{"issue-2": "The design names the old base."}})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(event) = %+v, %v; want %+v", w, err, want)
	}

	in := sessionDecision()
	w, err = applyMutation(t, b, decisionCorrection("decision-s", ledger.DecisionFix{
		Question: new("Which package holds the checks?"), Choice: new(in.Choice), Undo: new("Move the checks later."),
	}))
	want = decisionWrites("decision-s",
		ledger.DecisionFix{Question: new(in.Question), Undo: new(in.Undo)},
		ledger.DecisionFix{Question: new("Which package holds the checks?"), Undo: new("Move the checks later.")})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(decision) = %+v, %v; want %+v", w, err, want)
	}

	b.Events["item-w"][2].Deleted = &ledger.Deletion{At: testNow.Add(-time.Hour), By: testControl, Reason: "reported by mistake"}
	w, err = applyMutation(t, b, eventCorrection(workDone, ledger.EventFix{Reason: new("the work was done")}))
	want = eventWrites(workDone, ledger.EventFix{Reason: new("the engine saw it")}, ledger.EventFix{Reason: new("the work was done")})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(deleted event) = %+v, %v; want %+v", w, err, want)
	}
}

// TestCorrectEventCause checks that a new cause is well formed and exists
// unless opaque, and that a zero cause clears the event's cause.
func TestCorrectEventCause(t *testing.T) {
	b := amendBook().book
	for _, want := range []ledger.TargetNotFoundError{
		{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "item-u/e9"},
		{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-x"},
		{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindPending, ID: "pending-x"},
	} {
		c := map[ledger.RecordKind]ledger.Cause{
			ledger.RecordKindEvent:    {Kind: ledger.CauseKindEvent, Event: ids.EventID(want.ID)},
			ledger.RecordKindDecision: {Kind: ledger.CauseKindDecision, Decision: ids.DecisionID(want.ID)},
			ledger.RecordKindPending:  {Kind: ledger.CauseKindPending, Pending: ids.PendingID(want.ID)},
		}[want.Kind]
		_, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &c}))
		if got := asTargetError(err); got == nil || *got != want {
			t.Errorf("Apply(cause %+v) = %#v, want %#v", c, err, want)
		}
	}
	for _, c := range []ledger.Cause{
		{Kind: ledger.CauseKindEvent, Event: workDone},
		{Kind: ledger.CauseKindPending, Pending: "pending-n"},
		{Kind: ledger.CauseKindRun, Run: "run-z"},
	} {
		w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &c}))
		if want := eventWrites(unitStarted, ledger.EventFix{Cause: &ledger.Cause{}}, ledger.EventFix{Cause: &c}); err != nil ||
			!reflect.DeepEqual(w, want) {
			t.Errorf("Apply(cause %+v) = %+v, %v; want %+v", c, w, err, want)
		}
	}
	_, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &ledger.Cause{Kind: ledger.CauseKindEvent}}))
	if want := ledger.ErrForm.Error() + ": CorrectionInput.EventFix.Cause.Event: "; !errors.Is(err, ledger.ErrForm) ||
		!strings.HasPrefix(err.Error(), want) {
		t.Errorf("Apply(cause without its event) = %v, want ErrForm naming CorrectionInput.EventFix.Cause.Event", err)
	}

	old := ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q"}
	b.Events["item-u"][1].By.Cause = old
	w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &ledger.Cause{}}))
	if want := eventWrites(unitStarted, ledger.EventFix{Cause: &old}, ledger.EventFix{Cause: &ledger.Cause{}}); err != nil ||
		!reflect.DeepEqual(w, want) {
		t.Errorf("Apply(zero cause) = %+v, %v; want %+v", w, err, want)
	}
}

// TestCorrectRefusesCauseOnEventNotByEngine checks that a cause is given only
// to an event the engine registered: an event of a run or a control refuses a
// non-zero cause and nothing is written, an engine event takes it, and
// clearing a cause stays allowed for every registrant.
func TestCorrectRefusesCauseOnEventNotByEngine(t *testing.T) {
	cause := ledger.Cause{Kind: ledger.CauseKindEvent, Event: workDone}
	for _, r := range []ledger.Registrant{testRun, testControl} {
		t.Run(string(r.Kind)+" refused", func(t *testing.T) {
			b := amendBook().book
			b.Events["item-u"][1].By.Registrant = r
			w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &cause}))
			if want := ledger.ErrForm.Error() + ": CorrectionInput.EventFix.Cause: "; !errors.Is(err, ledger.ErrForm) ||
				!strings.HasPrefix(err.Error(), want) {
				t.Fatalf("Apply(cause on %s event) = %v, want ErrForm naming CorrectionInput.EventFix.Cause", r.Kind, err)
			}
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused correction wrote %+v", w)
			}
		})
		t.Run(string(r.Kind)+" cleared", func(t *testing.T) {
			b := amendBook().book
			old := ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q"}
			b.Events["item-u"][1].By.Registrant = r
			b.Events["item-u"][1].By.Cause = old
			w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &ledger.Cause{}}))
			if want := eventWrites(unitStarted, ledger.EventFix{Cause: &old}, ledger.EventFix{Cause: &ledger.Cause{}}); err != nil ||
				!reflect.DeepEqual(w, want) {
				t.Fatalf("Apply(clear cause of %s event) = %+v, %v; want %+v", r.Kind, w, err, want)
			}
		})
	}
	t.Run("engine accepted", func(t *testing.T) {
		b := amendBook().book
		w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Cause: &cause}))
		if want := eventWrites(unitStarted, ledger.EventFix{Cause: &ledger.Cause{}}, ledger.EventFix{Cause: &cause}); err != nil ||
			!reflect.DeepEqual(w, want) {
			t.Fatalf("Apply(cause on engine event) = %+v, %v; want %+v", w, err, want)
		}
	})
}

// TestCorrectIssueTexts checks that issue texts replace the texts of the
// return's issues they name, which must exist, in the order of their IDs.
func TestCorrectIssueTexts(t *testing.T) {
	b := amendBook().book
	w, err := applyMutation(t, b, eventCorrection(unitReturned, ledger.EventFix{IssueTexts: map[string]string{"issue-1": "Add the test."}}))
	want := eventWrites(unitReturned, ledger.EventFix{IssueTexts: map[string]string{"issue-1": "The test is missing."}},
		ledger.EventFix{IssueTexts: map[string]string{"issue-1": "Add the test."}})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(issue-1) = %+v, %v; want %+v", w, err, want)
	}
	tests := []struct {
		texts map[string]string
		field string
	}{
		{map[string]string{"issue-9": "Add the test."}, "CorrectionInput.EventFix.IssueTexts[issue-9]"},
		{map[string]string{"issue-2": "Fine.", "issue-9": "One.", "issue-8": "Two."}, "CorrectionInput.EventFix.IssueTexts[issue-8]"},
		{map[string]string{"issue-1": " "}, "CorrectionInput.EventFix.IssueTexts[issue-1]"},
	}
	for _, tt := range tests {
		if _, err := applyMutation(t, b, eventCorrection(unitReturned, ledger.EventFix{IssueTexts: tt.texts})); !isForm(err, tt.field) {
			t.Errorf("Apply(%v) = %v, want ErrForm naming %s", tt.texts, err, tt.field)
		}
	}
}

// TestCorrectIssueTextsNeedReturn checks that only a returned event has issue
// texts to correct.
func TestCorrectIssueTextsNeedReturn(t *testing.T) {
	b := amendBook().book
	for _, e := range []ids.EventID{unitStarted, workDone} {
		fix := ledger.EventFix{IssueTexts: map[string]string{"issue-1": "Add the test."}}
		if _, err := applyMutation(t, b, eventCorrection(e, fix)); !isForm(err, "CorrectionInput.EventFix.IssueTexts") {
			t.Errorf("Apply(%s) = %v, want ErrForm naming CorrectionInput.EventFix.IssueTexts", e, err)
		}
	}
}

// TestCorrectDecisionFields checks each field of a decision: the replaced
// value is recorded, options are replaced as a list, and the basis is
// replaced or cleared, its pending item existing.
func TestCorrectDecisionFields(t *testing.T) {
	b := amendBook().book
	in := sessionDecision()
	was := &ledger.Basis{Pending: "pending-n"}
	tests := []struct {
		name     string
		fix, old ledger.DecisionFix
	}{
		{"question", ledger.DecisionFix{Question: new("Where do the checks go?")}, ledger.DecisionFix{Question: new(in.Question)}},
		{"options", ledger.DecisionFix{Options: []string{"a shared kit", "its own package"}}, ledger.DecisionFix{Options: in.Options}},
		{"choice", ledger.DecisionFix{Choice: new("a shared kit")}, ledger.DecisionFix{Choice: new(in.Choice)}},
		{"rationale", ledger.DecisionFix{Rationale: new("It is simpler.")}, ledger.DecisionFix{Rationale: new(in.Rationale)}},
		{"undo", ledger.DecisionFix{Undo: new("Merge the kits.")}, ledger.DecisionFix{Undo: new(in.Undo)}},
		{"basis replaced", ledger.DecisionFix{Basis: &ledger.Basis{Grant: "grant-g"}}, ledger.DecisionFix{Basis: was}},
		{"basis cleared", ledger.DecisionFix{Basis: &ledger.Basis{}}, ledger.DecisionFix{Basis: was}},
	}
	for _, tt := range tests {
		w, err := applyMutation(t, b, decisionCorrection("decision-s", tt.fix))
		if want := decisionWrites("decision-s", tt.old, tt.fix); err != nil || !reflect.DeepEqual(w, want) {
			t.Errorf("Apply(%s) = %+v, %v; want %+v", tt.name, w, err, want)
		}
	}
	_, err := applyMutation(t, b, decisionCorrection("decision-s", ledger.DecisionFix{Basis: &ledger.Basis{Pending: "pending-x"}}))
	want := ledger.TargetNotFoundError{Role: ledger.TargetRoleBasis, Kind: ledger.RecordKindPending, ID: "pending-x"}
	if got := asTargetError(err); got == nil || *got != want {
		t.Errorf("Apply(basis pending-x) = %#v, want %#v", err, want)
	}
}

// TestCorrectSameValuesChangeNothing checks that a correction whose values
// all equal the current ones writes nothing; no value equals an empty one.
func TestCorrectSameValuesChangeNothing(t *testing.T) {
	b := amendBook().book
	in := sessionDecision()
	tests := []struct {
		name string
		m    correct
	}{
		{"event", eventCorrection(unitReturned, ledger.EventFix{
			Reason: new("the engine saw it"), Cause: &ledger.Cause{}, IssueTexts: map[string]string{"issue-2": "The design is stale."},
		})},
		{"no issue named", eventCorrection(unitStarted, ledger.EventFix{IssueTexts: map[string]string{}})},
		{"session decision", decisionCorrection("decision-s", ledger.DecisionFix{
			Question: new(in.Question), Options: slices.Clone(in.Options), Choice: new(in.Choice), Rationale: new(in.Rationale),
			Undo: new(in.Undo), Basis: &ledger.Basis{Pending: "pending-n"},
		})},
		{"empty values", decisionCorrection("decision-u", ledger.DecisionFix{Options: []string{}, Rationale: new(""), Basis: &ledger.Basis{}})},
	}
	for _, tt := range tests {
		if w, err := applyMutation(t, b, tt.m); err != nil || !reflect.DeepEqual(w, model.Writes{}) {
			t.Errorf("Apply(%s) = %+v, %v; want nothing written", tt.name, w, err)
		}
	}
	long := tests[0].m
	long.in.By.Reason = strings.Repeat("r", 301)
	if _, err := applyMutation(t, b, long); !isTextAt(err, "By.Reason", 300) {
		t.Errorf("Apply(same values, reason too long) = %#v, want a text error at By.Reason", err)
	}
}

// TestCorrectRecordsEmptyAsValue checks that a replaced value that was empty
// is recorded as the empty value, not as nil.
func TestCorrectRecordsEmptyAsValue(t *testing.T) {
	b := amendBook().book
	b.Events["item-u"][1].By.Reason = ""
	cause := ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-u"}
	w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Reason: new("the plan was active"), Cause: &cause}))
	want := eventWrites(unitStarted, ledger.EventFix{Reason: new(""), Cause: &ledger.Cause{}},
		ledger.EventFix{Reason: new("the plan was active"), Cause: &cause})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(event) = %+v, %v; want %+v", w, err, want)
	}
	fix := ledger.DecisionFix{
		Options: []string{"origin/main", "the old branch"}, Rationale: new("It has landed."), Undo: new("Rebase."),
		Basis: &ledger.Basis{Grant: "grant-g"},
	}
	w, err = applyMutation(t, b, decisionCorrection("decision-u", fix))
	want = decisionWrites("decision-u", ledger.DecisionFix{Options: []string{}, Rationale: new(""), Undo: new(""), Basis: &ledger.Basis{}}, fix)
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(decision) = %+v, %v; want %+v", w, err, want)
	}
}

// TestCorrectKeepsRequiredContent checks the required content of a decision
// on the corrected decision.
func TestCorrectKeepsRequiredContent(t *testing.T) {
	b := amendBook().book
	tests := []struct {
		fix   ledger.DecisionFix
		field string
	}{
		{ledger.DecisionFix{Question: new(" ")}, "CorrectionInput.DecisionFix.Question"},
		{ledger.DecisionFix{Options: []string{}}, "CorrectionInput.DecisionFix.Options"},
		{ledger.DecisionFix{Options: []string{"its own package", ""}}, "CorrectionInput.DecisionFix.Options[1]"},
		{ledger.DecisionFix{Choice: new("")}, "CorrectionInput.DecisionFix.Choice"},
		{ledger.DecisionFix{Rationale: new("")}, "CorrectionInput.DecisionFix.Rationale"},
		{ledger.DecisionFix{Undo: new("")}, "CorrectionInput.DecisionFix.Undo"},
		{ledger.DecisionFix{Basis: &ledger.Basis{Grant: "grant-g", Pending: "pending-n"}}, "CorrectionInput.DecisionFix.Basis"},
	}
	for _, tt := range tests {
		if _, err := applyMutation(t, b, decisionCorrection("decision-s", tt.fix)); !isForm(err, tt.field) {
			t.Errorf("Apply(%+v) = %v, want ErrForm naming %s", tt.fix, err, tt.field)
		}
	}
	user := b.Decisions["decision-u"]
	user.Rationale, user.Undo = "It has landed.", "Rebase."
	b.Decisions["decision-u"] = user
	w, err := applyMutation(t, b, decisionCorrection("decision-u", ledger.DecisionFix{Rationale: new(""), Undo: new("")}))
	want := decisionWrites("decision-u", ledger.DecisionFix{Rationale: new(user.Rationale), Undo: new(user.Undo)},
		ledger.DecisionFix{Rationale: new(""), Undo: new("")})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(user's decision without rationale) = %+v, %v; want %+v", w, err, want)
	}
}

// TestCorrectTexts checks each text of a correction against its field's
// format, with the field's path, whoever corrects; the choice of a user's
// decision is kept as written.
func TestCorrectTexts(t *testing.T) {
	b := amendBook().book
	long := func(n int) *string { return new(strings.Repeat("t", n)) }
	tests := []struct {
		name, reason string
		in           ledger.CorrectionInput
		field        string
		limit        int
	}{
		{"event reason", "", ledger.CorrectionInput{Event: unitStarted, EventFix: &ledger.EventFix{Reason: long(201)}}, "CorrectionInput.EventFix.Reason", 200},
		{"issue text", "", ledger.CorrectionInput{
			Event: unitReturned, EventFix: &ledger.EventFix{IssueTexts: map[string]string{"issue-2": paragraphs(401)}},
		}, "CorrectionInput.EventFix.IssueTexts[issue-2]", 400},
		{"question", "", ledger.CorrectionInput{Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Question: long(201)}}, "CorrectionInput.DecisionFix.Question", 200},
		{"option", "", ledger.CorrectionInput{
			Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Options: []string{"its own package", strings.Repeat("o", 121)}},
		}, "CorrectionInput.DecisionFix.Options[1]", 120},
		{"choice", "", ledger.CorrectionInput{
			Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Choice: new(paragraphs(333, 333, 331))},
		}, "CorrectionInput.DecisionFix.Choice", 1000},
		{"rationale", "", ledger.CorrectionInput{
			Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Rationale: new(paragraphs(300, 300, 300))},
		}, "CorrectionInput.DecisionFix.Rationale", 800},
		{"undo", "", ledger.CorrectionInput{Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Undo: long(201)}}, "CorrectionInput.DecisionFix.Undo", 200},
		{"event correction reason", strings.Repeat("r", 301), ledger.CorrectionInput{
			Event: unitStarted, EventFix: &ledger.EventFix{Reason: new("seen")},
		}, "By.Reason", 300},
		{"decision correction reason", strings.Repeat("r", 301), ledger.CorrectionInput{
			Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Undo: new("Revert it.")},
		}, "By.Reason", 300},
	}
	for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
		for _, tt := range tests {
			t.Run(string(r.Kind)+"/"+tt.name, func(t *testing.T) {
				in := tt.in
				in.By = ledger.By{Registrant: r, Reason: cmp.Or(tt.reason, fixBy.Reason)}
				if _, err := applyMutation(t, b, correct{in}); !isTextAt(err, tt.field, tt.limit) {
					t.Errorf("Apply() = %#v, want a text error at %s with limit %d", err, tt.field, tt.limit)
				}
			})
		}
	}
	choice := "# My answer\n\n" + strings.Repeat("c", 4987)
	in := ledger.CorrectionInput{
		Decision: "decision-u", DecisionFix: &ledger.DecisionFix{Choice: &choice},
		By: ledger.By{Registrant: testRun, Reason: strings.Repeat("r", 300)},
	}
	if w, err := applyMutation(t, b, correct{in}); err != nil || len(w.Corrections) != 1 || *w.Corrections[0].NewDecision.Choice != choice {
		t.Errorf("Apply(user's choice of 5,000 characters, reason of 300) = %+v, %v; want it kept", w, err)
	}
}

// TestCorrectReasonRequired checks that a correction gives its reason.
func TestCorrectReasonRequired(t *testing.T) {
	b := amendBook().book
	for _, reason := range []string{"", " "} {
		by := ledger.By{Registrant: testControl, Reason: reason}
		for _, in := range []ledger.CorrectionInput{
			{Event: unitStarted, EventFix: &ledger.EventFix{Reason: new("seen")}, By: by},
			{Decision: "decision-s", DecisionFix: &ledger.DecisionFix{Undo: new("Revert it.")}, By: by},
		} {
			if _, err := applyMutation(t, b, correct{in}); !isForm(err, "By.Reason") {
				t.Errorf("Apply(%+v) = %v, want ErrForm naming By.Reason", in, err)
			}
		}
	}
}

// TestCorrectKeepsRequiredReason checks that a correction cannot blank the
// reason of a rework, a reopening or a cancellation, which are registered
// only with a reason, and can blank the reason of another event.
func TestCorrectKeepsRequiredReason(t *testing.T) {
	f := amendBook()
	required := []ids.EventID{
		f.event("item-u", ledger.Reworked{Report: 1}),
		f.event("item-t", ledger.Reopened{}),
		f.event("item-o", ledger.Cancelled{}),
	}
	b := f.book
	for _, e := range required {
		for _, reason := range []string{"", " \n"} {
			_, err := applyMutation(t, b, eventCorrection(e, ledger.EventFix{Reason: &reason}))
			if !isForm(err, "CorrectionInput.EventFix.Reason") {
				t.Errorf("Apply(%s, reason %q) = %v, want ErrForm naming CorrectionInput.EventFix.Reason", e, reason, err)
			}
		}
	}
	w, err := applyMutation(t, b, eventCorrection(unitStarted, ledger.EventFix{Reason: new("")}))
	want := eventWrites(unitStarted, ledger.EventFix{Reason: new("the engine saw it")}, ledger.EventFix{Reason: new("")})
	if err != nil || !reflect.DeepEqual(w, want) {
		t.Errorf("Apply(started event, empty reason) = %+v, %v; want %+v", w, err, want)
	}
}

// asNotFound returns err's *ledger.NotFoundError, nil when it has none.
func asNotFound(err error) *ledger.NotFoundError {
	nf, _ := errors.AsType[*ledger.NotFoundError](err)
	return nf
}
