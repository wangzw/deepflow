package decisions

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

// decisionBook returns a builder holding task item-t with unit item-u in
// testProject, task item-o in otherProject, and pending item pending-n on
// item-u without an answer.
func decisionBook() *bookBuilder {
	f := newBook()
	f.unit("item-u", f.task("item-t"))
	f.item("item-o", ledger.ItemTask, otherProject, "")
	f.pending("pending-n", ledger.PendingRecord{Subject: ledger.PendingSubject{Project: testProject, Item: "item-u"}})
	return f
}

// sessionDecision returns a decision on item-u that run-r makes, with every
// field set.
func sessionDecision() ledger.DecisionInput {
	return ledger.DecisionInput{
		Project: testProject, Item: "item-u", Source: ledger.DecisionSourceSession,
		Question: "Which package holds the kit?", Options: []string{"its own package", "a shared kit"},
		Choice: "its own package", Rationale: "No unit waits for another.", Undo: "Extract the kit later.",
		Basis: &ledger.Basis{Pending: "pending-n"}, RejectedIssues: []string{"issue-2", "issue-1"},
		SessionRuns: []ids.RunID{"run-q", "run-r"}, By: ledger.By{Registrant: testRun, Reason: "the plan asks for one"},
	}
}

// asRecord returns the record of in, without identifier and time.
func asRecord(in ledger.DecisionInput) ledger.DecisionRecord {
	return ledger.DecisionRecord{
		Project: in.Project, Item: in.Item, Source: in.Source, Question: in.Question, Options: in.Options,
		Choice: in.Choice, Rationale: in.Rationale, Undo: in.Undo, Basis: in.Basis,
		RejectedIssues: in.RejectedIssues, By: in.By,
	}
}

// applyDecision applies RecordDecision for in to b and fails the test when
// that changed b.
func applyDecision(t *testing.T, b *model.Book, in ledger.DecisionInput) (model.Writes, error) {
	t.Helper()
	before := deepCopy(b)
	w, err := recordDecision{in}.Apply(b, testEnv())
	if !reflect.DeepEqual(b, before) {
		t.Error("RecordDecision changed the Book")
	}
	return w, err
}

// isForm reports whether err is a form error naming field.
func isForm(err error, field string) bool {
	return errors.Is(err, ledger.ErrForm) && strings.Contains(err.Error(), ": "+field+": ")
}

// isNew reports whether w registers one decision and no duplicate.
func isNew(w model.Writes) bool { return len(w.Decisions) == 1 && w.Duplicate == (ledger.RecordRef{}) }

// duplicateOf returns the writes of a repeat of decision id.
func duplicateOf(id ids.DecisionID) model.Writes {
	return model.Writes{Duplicate: ledger.RecordRef{Kind: ledger.RecordKindDecision, ID: string(id)}}
}

// paragraphs returns a block text of paragraphs of the given lengths.
func paragraphs(lengths ...int) string {
	var ps []string
	for _, n := range lengths {
		ps = append(ps, strings.Repeat("p", n))
	}
	return strings.Join(ps, "\n\n")
}

// TestRecordDecisionWrites checks that a decision becomes one record with the
// given content, a new identifier, the clock's time and the input's By.
func TestRecordDecisionWrites(t *testing.T) {
	user := ledger.DecisionInput{
		Project: otherProject, Source: ledger.DecisionSourceUser, Question: "Ship it?", Choice: "yes",
		By: ledger.By{Registrant: testControl},
	}
	for _, in := range []ledger.DecisionInput{sessionDecision(), user} {
		w, err := applyDecision(t, decisionBook().book, in)
		want := asRecord(in)
		want.ID, want.RegisteredAt = "decision-9999", testNow
		if err != nil || !reflect.DeepEqual(w, model.Writes{By: in.By, Decisions: []ledger.DecisionRecord{want}}) {
			t.Errorf("Apply(%s decision) = %+v, %v; want one record %+v", in.Source, w, err, want)
		}
	}
}

// TestRecordDecisionScope checks that the scope names the project, the item,
// the basis's pending item and the cause, and the runs of the session with
// the registrant's own run only when a run registers the decision; and no
// project when the decision names none.
func TestRecordDecisionScope(t *testing.T) {
	in := sessionDecision()
	in.By.Cause = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-c"}
	want := model.Scope{
		Items: []ids.ItemID{"item-u"}, Decisions: []ids.DecisionID{"decision-c"}, Pendings: []ids.PendingID{"pending-n"},
		Projects: []ids.ProjectID{testProject}, SessionRuns: []ids.RunID{"run-q", "run-r"},
	}
	if got := (recordDecision{in}).Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("Scope() = %+v, want %+v", got, want)
	}
	in.SessionRuns = []ids.RunID{"run-q"}
	if got := (recordDecision{in}).Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("Scope() without the registrant's run = %+v, want %+v", got, want)
	}
	engine := ledger.DecisionInput{
		Project: testProject, Basis: &ledger.Basis{Grant: "grant-g"}, SessionRuns: []ids.RunID{"run-q"},
		By: ledger.By{Registrant: testEngine},
	}
	want = model.Scope{Projects: []ids.ProjectID{testProject}}
	if got := (recordDecision{engine}).Scope(); !reflect.DeepEqual(got, want) {
		t.Errorf("Scope() of an engine decision = %+v, want %+v", got, want)
	}
	engine.Project = ""
	if got := (recordDecision{engine}).Scope(); !reflect.DeepEqual(got, model.Scope{}) {
		t.Errorf("Scope() of a decision without a project = %+v, projects %q; want no project", got, got.Projects)
	}
}

// TestRecordDecisionRequired checks the content each source requires, and
// that options and rejected issues, when given, are not blank.
func TestRecordDecisionRequired(t *testing.T) {
	b := decisionBook().book
	user := func(in *ledger.DecisionInput) {
		in.Source, in.Options, in.Rationale, in.Undo = ledger.DecisionSourceUser, nil, "", ""
	}
	tests := []struct {
		name   string
		change func(*ledger.DecisionInput)
		field  string // the field the form error names; empty when accepted
	}{
		{"session decision", func(*ledger.DecisionInput) {}, ""},
		{"user decision without options, rationale or undo", user, ""},
		{"no project", func(in *ledger.DecisionInput) { in.Project = "" }, "DecisionInput.Project"},
		{"no source", func(in *ledger.DecisionInput) { in.Source = "" }, "DecisionInput.Source"},
		{"unknown source", func(in *ledger.DecisionInput) { in.Source = "model" }, "DecisionInput.Source"},
		{"blank question", func(in *ledger.DecisionInput) { in.Question = " " }, "DecisionInput.Question"},
		{"session without options", func(in *ledger.DecisionInput) { in.Options = nil }, "DecisionInput.Options"},
		{"session with an empty option list", func(in *ledger.DecisionInput) { in.Options = []string{} }, "DecisionInput.Options"},
		{"blank option", func(in *ledger.DecisionInput) { in.Options[1] = "\t" }, "DecisionInput.Options[1]"},
		{"blank choice", func(in *ledger.DecisionInput) { in.Choice = "" }, "DecisionInput.Choice"},
		{"session without rationale", func(in *ledger.DecisionInput) { in.Rationale = "\n" }, "DecisionInput.Rationale"},
		{"session without undo", func(in *ledger.DecisionInput) { in.Undo = "" }, "DecisionInput.Undo"},
		{"user without question", func(in *ledger.DecisionInput) { user(in); in.Question = "" }, "DecisionInput.Question"},
		{"user without choice", func(in *ledger.DecisionInput) { user(in); in.Choice = "" }, "DecisionInput.Choice"},
		{"user with a blank option", func(in *ledger.DecisionInput) { user(in); in.Options = []string{""} }, "DecisionInput.Options[0]"},
		{"blank rejected issue", func(in *ledger.DecisionInput) { in.RejectedIssues[0] = "" }, "DecisionInput.RejectedIssues[0]"},
		{"malformed registrant", func(in *ledger.DecisionInput) { in.By.Registrant.Run = "" }, "By.Registrant.Run"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := sessionDecision()
			tt.change(&in)
			w, err := applyDecision(t, b, in)
			if tt.field == "" {
				if err != nil || !isNew(w) {
					t.Fatalf("Apply() = %+v, %v; want one new decision", w, err)
				}
				return
			}
			if !isForm(err, tt.field) {
				t.Fatalf("Apply() = %+v, %v; want ErrForm naming %s", w, err, tt.field)
			}
		})
	}
}

// TestRecordDecisionTargets checks the errors for a missing project, item,
// cause or basis, for an item of another project, and the order of the
// checks: the records the call is about, form, references, texts.
func TestRecordDecisionTargets(t *testing.T) {
	b := decisionBook().book
	tests := []struct {
		name     string
		change   func(*ledger.DecisionInput)
		notFound *ledger.NotFoundError
		target   *ledger.TargetNotFoundError
	}{
		{
			name:     "unknown project",
			change:   func(in *ledger.DecisionInput) { in.Project = "project-x" },
			notFound: &ledger.NotFoundError{Kind: ledger.RecordKindProject, ID: "project-x"},
		},
		{
			name:     "unknown item before malformed content",
			change:   func(in *ledger.DecisionInput) { in.Item, in.Question = "item-x", "" },
			notFound: &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "item-x"},
		},
		{
			name: "missing cause",
			change: func(in *ledger.DecisionInput) {
				in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "item-u/e9"}
			},
			target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "item-u/e9"},
		},
		{
			name:   "missing basis before a bad text",
			change: func(in *ledger.DecisionInput) { in.Basis.Pending, in.Question = "pending-x", strings.Repeat("q", 201) },
			target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleBasis, Kind: ledger.RecordKindPending, ID: "pending-x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := sessionDecision()
			tt.change(&in)
			_, err := applyDecision(t, b, in)
			nf, _ := errors.AsType[*ledger.NotFoundError](err)
			tn, _ := errors.AsType[*ledger.TargetNotFoundError](err)
			if !reflect.DeepEqual(nf, tt.notFound) || !reflect.DeepEqual(tn, tt.target) {
				t.Fatalf("Apply() = %#v, want %#v or %#v", err, tt.notFound, tt.target)
			}
		})
	}

	in := sessionDecision()
	in.Item = "item-o"
	if _, err := applyDecision(t, b, in); !isForm(err, "DecisionInput.Project") {
		t.Errorf("Apply(item of another project) = %v, want ErrForm naming DecisionInput.Project", err)
	}
	in = sessionDecision()
	in.Basis.Pending, in.Question = "pending-x", ""
	if _, err := applyDecision(t, b, in); !isForm(err, "DecisionInput.Question") {
		t.Errorf("Apply(missing basis, no question) = %v, want ErrForm naming DecisionInput.Question", err)
	}
}

// TestRecordDecisionBasis checks that a basis names exactly one of a grant and
// a pending item.
func TestRecordDecisionBasis(t *testing.T) {
	b := decisionBook().book
	tests := []struct {
		name  string
		basis *ledger.Basis
		ok    bool
	}{
		{"neither", &ledger.Basis{}, false},
		{"both", &ledger.Basis{Grant: "grant-g", Pending: "pending-n"}, false},
		{"grant", &ledger.Basis{Grant: "grant-g"}, true},
		{"pending item", &ledger.Basis{Pending: "pending-n"}, true},
		{"none", nil, true},
	}
	for _, tt := range tests {
		in := sessionDecision()
		in.Basis = tt.basis
		w, err := applyDecision(t, b, in)
		if tt.ok && (err != nil || !isNew(w) || !reflect.DeepEqual(w.Decisions[0].Basis, tt.basis)) {
			t.Errorf("Apply(basis %s) = %+v, %v; want a decision with that basis", tt.name, w, err)
		}
		if !tt.ok && !isForm(err, "DecisionInput.Basis") {
			t.Errorf("Apply(basis %s) = %v, want ErrForm naming DecisionInput.Basis", tt.name, err)
		}
	}
}

// TestRecordDecisionTexts checks each text against its field's format, with
// the field's path, whoever registers the decision.
func TestRecordDecisionTexts(t *testing.T) {
	b := decisionBook().book
	tests := []struct {
		change func(*ledger.DecisionInput)
		field  string
		limit  int
	}{
		{func(in *ledger.DecisionInput) { in.Question = strings.Repeat("q", 201) }, "DecisionInput.Question", 200},
		{func(in *ledger.DecisionInput) { in.Options[1] = strings.Repeat("o", 121) }, "DecisionInput.Options[1]", 120},
		{func(in *ledger.DecisionInput) { in.Choice = paragraphs(340, 340, 340) }, "DecisionInput.Choice", 1000},
		{func(in *ledger.DecisionInput) { in.Rationale = paragraphs(300, 300, 300) }, "DecisionInput.Rationale", 800},
		{func(in *ledger.DecisionInput) { in.Undo = strings.Repeat("u", 201) }, "DecisionInput.Undo", 200},
		{func(in *ledger.DecisionInput) { in.By.Reason = strings.Repeat("r", 201) }, "By.Reason", 200},
	}
	for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
		for _, tt := range tests {
			t.Run(string(r.Kind)+"/"+tt.field, func(t *testing.T) {
				in := sessionDecision()
				in.By.Registrant = r
				tt.change(&in)
				_, err := applyDecision(t, b, in)
				if te, ok := errors.AsType[*ledger.TextError](err); !ok || te.Field != tt.field || te.Limit != tt.limit {
					t.Fatalf("Apply() = %#v, want a text error at %s with limit %d", err, tt.field, tt.limit)
				}
			})
		}
	}
}

// TestRecordDecisionUserChoiceExempt checks that the choice of a decision the
// user made is kept as written, while a session's choice has its limit.
func TestRecordDecisionUserChoiceExempt(t *testing.T) {
	b := decisionBook().book
	in := sessionDecision()
	in.Source, in.Choice = ledger.DecisionSourceUser, "# My answer\n\n"+strings.Repeat("c", 4987)
	w, err := applyDecision(t, b, in)
	if err != nil || !isNew(w) || w.Decisions[0].Choice != in.Choice {
		t.Fatalf("Apply(user choice of 5,000 characters with a heading) = %+v, %v; want it kept", w, err)
	}
	in = sessionDecision()
	in.Choice = paragraphs(333, 333, 331)
	_, err = applyDecision(t, b, in)
	if te, ok := errors.AsType[*ledger.TextError](err); !ok || te.Field != "DecisionInput.Choice" || te.Got != 1001 || te.Limit != 1000 {
		t.Errorf("Apply(session choice of 1,001 characters) = %#v, want too long at DecisionInput.Choice", err)
	}
}

// TestDecisionDedupAcrossRuns checks that a run's decision repeating one that
// a run of the same session registered is a duplicate, and that nothing else
// is.
func TestDecisionDedupAcrossRuns(t *testing.T) {
	f := decisionBook()
	earlier := asRecord(sessionDecision())
	earlier.By.Registrant.Run = "run-q"
	f.decision("decision-a", earlier)
	tests := []struct {
		name string
		by   ledger.Registrant
		runs []ids.RunID
		dup  bool
	}{
		{"another run of the session", testRun, []ids.RunID{"run-q", "run-r"}, true},
		{"the registrant's own run left out", ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-q"}, []ids.RunID{"run-r"}, true},
		{"a run outside the session", testRun, []ids.RunID{"run-r", "run-s"}, false},
		{"engine", testEngine, []ids.RunID{"run-q"}, false},
		{"control", testControl, []ids.RunID{"run-q"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := sessionDecision()
			in.By.Registrant, in.SessionRuns = tt.by, tt.runs
			w, err := applyDecision(t, f.book, in)
			if err != nil || tt.dup && !reflect.DeepEqual(w, duplicateOf("decision-a")) || !tt.dup && !isNew(w) {
				t.Fatalf("Apply() = %+v, %v; want duplicate %v", w, err, tt.dup)
			}
		})
	}

	for _, by := range []ledger.By{
		{Registrant: testRun, Cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-x"}},
		{Registrant: testRun, Reason: strings.Repeat("r", 201)},
	} {
		in := sessionDecision()
		in.By = by
		if _, err := applyDecision(t, f.book, in); !ledger.IsRecoverable(err) {
			t.Errorf("Apply(repeat with By %+v) = %v, want its missing cause or text error", by, err)
		}
	}

	// decision-0 sorts before decision-a but was registered after it.
	f.decision("decision-0", earlier)
	if w, err := applyDecision(t, f.book, sessionDecision()); err != nil || !reflect.DeepEqual(w, duplicateOf("decision-a")) {
		t.Errorf("Apply(repeat of two) = %+v, %v; want the one registered first", w, err)
	}
}

// TestDecisionDedupUsesFirstContent checks that a corrected decision is
// compared by the content it was first registered with, a field that was
// empty then included.
func TestDecisionDedupUsesFirstContent(t *testing.T) {
	text := func(s string) *string { return &s }
	f := decisionBook()

	first := sessionDecision()
	now := sessionDecision()
	now.Question, now.Options, now.Choice = "Which kit?", []string{"one", "two"}, "two"
	now.Rationale, now.Undo, now.Basis = "Shared code.", "It cannot be undone.", &ledger.Basis{Grant: "grant-g"}
	middle := sessionDecision()
	middle.Question = "Which package?"
	corrected := asRecord(now)
	corrected.Corrections = []ledger.CorrectionRecord{
		{Decision: &ledger.DecisionFix{Question: text(first.Question), Options: first.Options, Basis: first.Basis}},
		{Decision: &ledger.DecisionFix{
			Question: text(middle.Question), Choice: text(first.Choice), Rationale: text(first.Rationale), Undo: text(first.Undo),
		}},
	}
	f.decision("decision-a", corrected)

	firstUser := ledger.DecisionInput{
		Project: testProject, Source: ledger.DecisionSourceUser, Question: "Ship it?", Choice: "yes",
		SessionRuns: []ids.RunID{"run-r"}, By: ledger.By{Registrant: testRun},
	}
	nowUser := firstUser
	nowUser.Options, nowUser.Undo, nowUser.Basis = []string{"yes", "no"}, "Revert it.", &ledger.Basis{Grant: "grant-g"}
	correctedUser := asRecord(nowUser)
	correctedUser.Corrections = []ledger.CorrectionRecord{
		{Decision: &ledger.DecisionFix{Options: []string{}, Undo: text(""), Basis: &ledger.Basis{}}},
	}
	f.decision("decision-b", correctedUser)

	tests := []struct {
		name string
		in   ledger.DecisionInput
		dup  ids.DecisionID
	}{
		{"first content", first, "decision-a"},
		{"current content", now, ""},
		{"content after the first correction", middle, ""},
		{"first content with empty fields", firstUser, "decision-b"},
		{"current content of fields that were empty", nowUser, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, err := applyDecision(t, f.book, tt.in)
			if err != nil || tt.dup != "" && !reflect.DeepEqual(w, duplicateOf(tt.dup)) || tt.dup == "" && !isNew(w) {
				t.Fatalf("Apply() = %+v, %v; want duplicate of %q", w, err, tt.dup)
			}
		})
	}
}

// TestDecisionDedupComparesEveryField checks that a decision differing from
// an earlier one of the session in any one content field is new.
func TestDecisionDedupComparesEveryField(t *testing.T) {
	base := func() ledger.DecisionInput {
		in := sessionDecision()
		in.Item = ""
		return in
	}
	f := decisionBook()
	f.decision("decision-a", asRecord(base()))
	tests := []struct {
		name   string
		change func(*ledger.DecisionInput)
	}{
		{"project", func(in *ledger.DecisionInput) { in.Project = otherProject }},
		{"item", func(in *ledger.DecisionInput) { in.Item = "item-u" }},
		{"source", func(in *ledger.DecisionInput) { in.Source = ledger.DecisionSourceUser }},
		{"question", func(in *ledger.DecisionInput) { in.Question += " Again?" }},
		{"options in another order", func(in *ledger.DecisionInput) { slices.Reverse(in.Options) }},
		{"one option fewer", func(in *ledger.DecisionInput) { in.Options = in.Options[:1] }},
		{"choice", func(in *ledger.DecisionInput) { in.Choice = "a shared kit" }},
		{"rationale", func(in *ledger.DecisionInput) { in.Rationale += " Really." }},
		{"undo", func(in *ledger.DecisionInput) { in.Undo = "It cannot be undone." }},
		{"another basis", func(in *ledger.DecisionInput) { in.Basis = &ledger.Basis{Grant: "grant-g"} }},
		{"no basis", func(in *ledger.DecisionInput) { in.Basis = nil }},
		{"rejected issues in another order", func(in *ledger.DecisionInput) { slices.Reverse(in.RejectedIssues) }},
		{"no rejected issues", func(in *ledger.DecisionInput) { in.RejectedIssues = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := base()
			tt.change(&in)
			if w, err := applyDecision(t, f.book, in); err != nil || !isNew(w) {
				t.Fatalf("Apply() = %+v, %v; want a new decision", w, err)
			}
		})
	}
	if w, err := applyDecision(t, f.book, base()); err != nil || !reflect.DeepEqual(w, duplicateOf("decision-a")) {
		t.Errorf("Apply(same content) = %+v, %v; want duplicate of decision-a", w, err)
	}
}

// TestDecisionIgnoresEndedItem checks that a decision on an ended item is
// registered.
func TestDecisionIgnoresEndedItem(t *testing.T) {
	f := decisionBook()
	f.event("item-u", ledger.Cancelled{})
	if w, err := applyDecision(t, f.book, sessionDecision()); err != nil || !isNew(w) {
		t.Errorf("Apply(decision on a cancelled unit) = %+v, %v; want a new decision", w, err)
	}
}
