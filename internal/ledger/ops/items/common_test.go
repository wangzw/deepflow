package items

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestCheckBy checks the form rules of By and the lookup of a cause that names
// a record on the ledger.
func TestCheckBy(t *testing.T) {
	f := newBook()
	unit := f.unit("unit-b", f.task("task-c"))
	cause := f.event(unit, ledger.Started{})
	f.book.Decisions["decision-z"] = ledger.DecisionRecord{ID: "decision-z", Project: testProject, Item: unit}
	f.book.Pendings["pending-y"] = ledger.PendingRecord{ID: "pending-y"}
	before := deepCopy(f.book)

	run := ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-r"}
	control := ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-k"}
	byEngine := func(c ledger.Cause) ledger.By { return ledger.By{Registrant: testEngine, Cause: c} }
	tests := []struct {
		name string
		by   ledger.By
		// field is the field an ErrForm names, empty when none is expected.
		field  string
		target *ledger.TargetNotFoundError
	}{
		{name: "engine without cause", by: byEngine(ledger.Cause{})},
		{name: "run", by: ledger.By{Registrant: run}},
		{name: "control with reason", by: ledger.By{Registrant: control, Reason: "asked by the user"}},
		{name: "unknown registrant kind", by: ledger.By{Registrant: ledger.Registrant{Kind: "robot"}}, field: "By.Registrant.Kind"},
		{name: "no registrant kind", by: ledger.By{}, field: "By.Registrant.Kind"},
		{name: "run without run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun}}, field: "By.Registrant.Run"},
		{name: "engine with run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine, Run: "run-r"}}, field: "By.Registrant.Run"},
		{name: "control without control", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl}}, field: "By.Registrant.Control"},
		{name: "run with control", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-r", Control: "control-k"}}, field: "By.Registrant.Control"},
		{name: "event cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindEvent, Event: cause})},
		{name: "decision cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-z"})},
		{name: "pending cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-y"})},
		{name: "run cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q"})},
		{name: "train report cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 12})},
		{name: "control cause", by: byEngine(ledger.Cause{Kind: ledger.CauseKindControl, Control: "control-k"})},
		{name: "unknown cause kind", by: byEngine(ledger.Cause{Kind: "rumour", Event: cause}), field: "By.Cause.Kind"},
		{name: "cause field without kind", by: byEngine(ledger.Cause{Event: cause}), field: "By.Cause.Kind"},
		{name: "event cause without event", by: byEngine(ledger.Cause{Kind: ledger.CauseKindEvent}), field: "By.Cause.Event"},
		{name: "event cause with decision", by: byEngine(ledger.Cause{Kind: ledger.CauseKindEvent, Event: cause, Decision: "decision-z"}), field: "By.Cause.Decision"},
		{name: "train report cause without number", by: byEngine(ledger.Cause{Kind: ledger.CauseKindTrainReport}), field: "By.Cause.Report"},
		{name: "run cause with control", by: byEngine(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q", Control: "control-k"}), field: "By.Cause.Control"},
		{
			name:   "missing event cause",
			by:     byEngine(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-gone"}),
			target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-gone"},
		},
		{
			name:   "missing decision cause",
			by:     byEngine(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-gone"}),
			target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-gone"},
		},
		{
			name:   "missing pending cause",
			by:     byEngine(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-gone"}),
			target: &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindPending, ID: "pending-gone"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkByForm(tt.by)
			if err == nil {
				err = checkCause(f.book, tt.by.Cause)
			}
			switch {
			case tt.field != "":
				if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), tt.field+":") || ledger.IsRecoverable(err) {
					t.Errorf("error = %v, want ErrForm naming %s", err, tt.field)
				}
			case tt.target != nil:
				got, ok := errors.AsType[*ledger.TargetNotFoundError](err)
				if !ok || *got != *tt.target || !ledger.IsRecoverable(err) {
					t.Errorf("error = %v, want recoverable %v", err, tt.target)
				}
			case err != nil:
				t.Errorf("error = %v, want nil", err)
			}
		})
	}
	for _, c := range []ledger.Cause{
		{Kind: ledger.CauseKindRun, Run: "run-q"},
		{Kind: ledger.CauseKindTrainReport, Report: 12},
		{Kind: ledger.CauseKindControl, Control: "control-k"},
	} {
		if err := checkCause(&model.Book{}, c); err != nil {
			t.Errorf("cause %s on an empty book: error = %v, want nil", c.Kind, err)
		}
	}
	if !reflect.DeepEqual(f.book, before) {
		t.Error("the checks changed the book")
	}
}

// TestCauseScope checks that a cause naming a record on the ledger puts that
// record in the scope, that other causes add nothing, and that the cause's
// scope merges into a mutation's.
func TestCauseScope(t *testing.T) {
	tests := []struct {
		name  string
		cause ledger.Cause
		want  model.Scope
	}{
		{name: "none", cause: ledger.Cause{}, want: model.Scope{}},
		{name: "event", cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-e"}, want: model.Scope{Events: []ids.EventID{"event-e"}}},
		{name: "decision", cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-z"}, want: model.Scope{Decisions: []ids.DecisionID{"decision-z"}}},
		{name: "pending", cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-y"}, want: model.Scope{Pendings: []ids.PendingID{"pending-y"}}},
		{name: "run", cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-r"}, want: model.Scope{}},
		{name: "train report", cause: ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 3}, want: model.Scope{}},
		{name: "control", cause: ledger.Cause{Kind: ledger.CauseKindControl, Control: "control-k"}, want: model.Scope{}},
		{name: "event kind without event", cause: ledger.Cause{Kind: ledger.CauseKindEvent}, want: model.Scope{}},
	}
	for _, tt := range tests {
		if got := causeScope(tt.cause); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: causeScope = %+v, want %+v", tt.name, got, tt.want)
		}
	}
	got := unionScope(
		model.Scope{Items: []ids.ItemID{"unit-b"}, Closure: true},
		causeScope(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-y"}),
	)
	want := model.Scope{Items: []ids.ItemID{"unit-b"}, Closure: true, Pendings: []ids.PendingID{"pending-y"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("merged scope = %+v, want %+v", got, want)
	}
}

// TestTextCheck checks that a text breaking its field's format is a
// recoverable *ledger.TextError naming the input field, and that blank and
// valid texts pass.
func TestTextCheck(t *testing.T) {
	tests := []struct {
		name  string
		spec  ledgertext.Spec
		field string
		text  string
		// problem is empty when the text passes.
		problem ledger.TextProblem
	}{
		{name: "title", spec: ledgertext.Title, field: "CreateInput.Units[1].Title", text: "Register plan versions"},
		{name: "blank title", spec: ledgertext.Title, field: "CreateInput.Units[1].Title", text: " \t "},
		{name: "long title", spec: ledgertext.Title, field: "CreateInput.Units[1].Title", text: strings.Repeat("x", 81), problem: ledger.TextProblemTooLong},
		{name: "reason", spec: ledgertext.Reason, field: "By.Reason", text: "the plan names `items` as the package"},
		{name: "reason on two lines", spec: ledgertext.Reason, field: "By.Reason", text: "first line\nsecond line", problem: ledger.TextProblemNotOneLine},
		{name: "reason read as a list", spec: ledgertext.Reason, field: "By.Reason", text: "- not a sentence", problem: ledger.TextProblemReadAsMarkup},
		{name: "issue", spec: ledgertext.ReturnIssue, field: "EventInput.Payload.Issues[0].Text", text: "The removal has no test.\n\n- add one\n- run it"},
		{name: "issue with heading", spec: ledgertext.ReturnIssue, field: "EventInput.Payload.Issues[0].Text", text: "# Tests\n\nThe removal has no test.", problem: ledger.TextProblemNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkText(tt.spec, tt.field, tt.text)
			if tt.problem == "" {
				if err != nil {
					t.Errorf("error = %v, want nil", err)
				}
				return
			}
			te, ok := errors.AsType[*ledger.TextError](err)
			if !ok || te.Field != tt.field || te.Problem != tt.problem || te.Message == "" || !ledger.IsRecoverable(err) {
				t.Errorf("error = %#v, want a recoverable *ledger.TextError for %s with problem %s", err, tt.field, tt.problem)
			}
		})
	}
	err := checkText(ledgertext.Title, "CreateInput.Tasks[0].Title", strings.Repeat("y", 90))
	if te, ok := errors.AsType[*ledger.TextError](err); !ok || te.Got != 90 || te.Limit != 80 {
		t.Errorf("long title: error = %#v, want Got 90 and Limit 80", err)
	}
}

// TestTextProblemMapping checks that every problem of ledgertext maps to the
// TextProblem of the same name with every field of the error carried over.
func TestTextProblemMapping(t *testing.T) {
	n := 0
	for p := ledgertext.Problem(1); !strings.HasPrefix(p.String(), "Problem("); p++ {
		n++
		in := &ledgertext.Error{
			Field: "By.Reason", Line: 3, Part: "paragraph 2", Problem: p,
			Got: 420, Limit: 400, Element: "heading", Escaped: `\# x`,
		}
		got := textError(in)
		want := &ledger.TextError{
			Field: "By.Reason", Line: 3, Part: "paragraph 2", Problem: ledger.TextProblem(kebab(p.String())),
			Got: 420, Limit: 400, Element: "heading", Escaped: `\# x`, Message: in.Error(),
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: textError = %#v, want %#v", p, got, want)
		}
		if !got.Problem.Valid() || !ledger.IsRecoverable(got) {
			t.Errorf("%s: problem %q valid = %v, recoverable = %v", p, got.Problem, got.Problem.Valid(), ledger.IsRecoverable(got))
		}
	}
	if n != len(ledger.TextProblem("").Values()) {
		t.Errorf("ledgertext has %d problems, ledger %d", n, len(ledger.TextProblem("").Values()))
	}
}

func kebab(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('-')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// TestErrorTexts checks the form, required-text and not-found errors and the
// identifier texts of records that have no identifier.
func TestErrorTexts(t *testing.T) {
	err := formError("CreateInput.Units[2].Priority", "%q is not a priority", "urgent")
	if !errors.Is(err, ledger.ErrForm) || ledger.IsRecoverable(err) ||
		!strings.Contains(err.Error(), `CreateInput.Units[2].Priority: "urgent" is not a priority`) {
		t.Errorf("formError = %v, want ErrForm naming the field and the problem", err)
	}

	for _, text := range []string{"", "  ", "\t\n"} {
		err = requireText("CreateInput.Tasks[0].Title", text)
		if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), "CreateInput.Tasks[0].Title:") {
			t.Errorf("requireText(%q) = %v, want ErrForm naming the field", text, err)
		}
	}
	if err = requireText("CreateInput.Tasks[0].Title", " x "); err != nil {
		t.Errorf("requireText of a written text = %v, want nil", err)
	}

	err = notFound(ledger.RecordKindItem, ids.ItemID("unit-b"))
	if nf, ok := errors.AsType[*ledger.NotFoundError](err); !ok || *nf != (ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-b"}) ||
		!errors.Is(err, ledger.ErrNotFound) || ledger.IsRecoverable(err) {
		t.Errorf("notFound = %#v, want a *ledger.NotFoundError for item unit-b", err)
	}

	err = targetNotFound(ledger.TargetRoleCounterpart, ledger.RecordKindItem, ids.ItemID("unit-a"))
	want := ledger.TargetNotFoundError{Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: "unit-a"}
	if tnf, ok := errors.AsType[*ledger.TargetNotFoundError](err); !ok || *tnf != want || !ledger.IsRecoverable(err) {
		t.Errorf("targetNotFound = %#v, want recoverable %v", err, want)
	}

	key := ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: "unit-b", Counterpart: "unit-a",
		Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
	}
	if got := dependencyID(key); got != "unit-b/unit-a/landed/start" {
		t.Errorf("dependencyID = %q, want unit-b/unit-a/landed/start", got)
	}
	if got := planVersionID("unit-b", 12); got != "unit-b/12" {
		t.Errorf("planVersionID = %q, want unit-b/12", got)
	}
}

// TestNextSeq checks that an item's next event follows its highest Seq,
// deleted events included, and takes its identifier and time from the Env.
func TestNextSeq(t *testing.T) {
	f := newBook()
	task := f.task("task-c")
	unit := f.unit("unit-b", task)
	work := f.workItem("work-a", unit)
	f.event(unit, ledger.Started{})
	f.deleteEvent(unit, f.event(unit, ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-49"}}))
	before := deepCopy(f.book)

	for _, tt := range []struct {
		item ids.ItemID
		want int
	}{{task, 2}, {unit, 4}, {work, 2}, {"unit-new", 1}} {
		if got := nextSeq(f.book, tt.item); got != tt.want {
			t.Errorf("nextSeq(%s) = %d, want %d", tt.item, got, tt.want)
		}
	}

	env := testEnv()
	by := ledger.By{Registrant: testEngine, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-r"}, Reason: "the review passed"}
	got := newEvent(f.book, env, unit, ledger.Reworked{Report: 2}, by)
	want := ledger.EventRecord{
		ID: "event-8", Item: unit, Seq: 4, Kind: ledger.EventReworked,
		Payload: ledger.Reworked{Report: 2}, By: by, At: testNow,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("newEvent = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(f.book, before) {
		t.Error("nextSeq or newEvent changed the book")
	}
}

// TestScopeUnion checks that the union of two scopes names everything either
// names, each once and in a fixed order, and shares no slice with them.
func TestScopeUnion(t *testing.T) {
	a := model.Scope{
		Items:       []ids.ItemID{"unit-b", "task-c", "unit-b"},
		Closure:     true,
		Events:      []ids.EventID{"event-9"},
		Submissions: []ids.SubmissionID{"submission-2"},
		Projects:    []ids.ProjectID{testProject},
	}
	b := model.Scope{
		Items:       []ids.ItemID{"unit-a", "unit-b"},
		OpenGraph:   true,
		Events:      []ids.EventID{"event-10", "event-9"},
		Holds:       []ids.HoldID{"hold-1"},
		Decisions:   []ids.DecisionID{"decision-z"},
		Pendings:    []ids.PendingID{"pending-y"},
		Projects:    []ids.ProjectID{"project-o", testProject},
		SessionRuns: []ids.RunID{"run-r"},
	}
	aBefore, bBefore := deepCopy(a), deepCopy(b)
	want := model.Scope{
		Items:       []ids.ItemID{"unit-b", "task-c", "unit-a"},
		Closure:     true,
		OpenGraph:   true,
		Events:      []ids.EventID{"event-9", "event-10"},
		Holds:       []ids.HoldID{"hold-1"},
		Submissions: []ids.SubmissionID{"submission-2"},
		Decisions:   []ids.DecisionID{"decision-z"},
		Pendings:    []ids.PendingID{"pending-y"},
		Projects:    []ids.ProjectID{testProject, "project-o"},
		SessionRuns: []ids.RunID{"run-r"},
	}
	got := unionScope(a, b)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("unionScope = %+v, want %+v", got, want)
	}
	if again := unionScope(a, b); !reflect.DeepEqual(again, got) {
		t.Errorf("unionScope again = %+v, want %+v", again, got)
	}
	got.Items[0] = "unit-x"
	if !reflect.DeepEqual(a, aBefore) || !reflect.DeepEqual(b, bBefore) {
		t.Error("unionScope shares or changed a slice of its arguments")
	}
	if got := unionScope(model.Scope{}, model.Scope{}); !reflect.DeepEqual(got, model.Scope{}) {
		t.Errorf("union of empty scopes = %+v, want the zero Scope", got)
	}
}
