package decisions

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestCountingIDsReverseTextOrder checks that the test identifiers sort in the
// reverse of the order they are handed out in, so that no test passes by
// relying on creation order matching text order.
func TestCountingIDsReverseTextOrder(t *testing.T) {
	env := testEnv()
	var got []ids.DecisionID
	for range 12 {
		got = append(got, env.IDs.DecisionID())
	}
	if !slices.IsSortedFunc(got, func(a, b ids.DecisionID) int { return strings.Compare(string(b), string(a)) }) {
		t.Errorf("identifiers %q are not in descending text order", got)
	}
}

// TestRegistrantAndCauseForm checks which shapes of By are well formed: a
// known registrant kind with exactly the field of its kind, and a cause that
// is zero or has exactly the field of its kind; and that the field a form
// error names is under the given path.
func TestRegistrantAndCauseForm(t *testing.T) {
	engineWith := func(c ledger.Cause) ledger.By { return ledger.By{Registrant: testEngine, Cause: c} }
	tests := []struct {
		name  string
		by    ledger.By
		field string // the field the form error names; empty when well formed
	}{
		{name: "engine without cause", by: ledger.By{Registrant: testEngine}},
		{name: "run", by: ledger.By{Registrant: testRun}},
		{name: "control", by: ledger.By{Registrant: testControl}},
		{name: "run with a cause", by: ledger.By{Registrant: testRun, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q"}}},
		{name: "event cause", by: engineWith(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-e"})},
		{name: "decision cause", by: engineWith(ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-d"})},
		{name: "pending cause", by: engineWith(ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-n"})},
		{name: "train report cause", by: engineWith(ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 7})},
		{name: "control cause", by: engineWith(ledger.Cause{Kind: ledger.CauseKindControl, Control: "control-k"})},
		{name: "no registrant kind", by: ledger.By{}, field: "By.Registrant.Kind"},
		{name: "unknown registrant kind", by: ledger.By{Registrant: ledger.Registrant{Kind: "robot"}}, field: "By.Registrant.Kind"},
		{name: "run without run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun}}, field: "By.Registrant.Run"},
		{name: "engine with run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine, Run: "run-r"}}, field: "By.Registrant.Run"},
		{name: "control with run", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl, Run: "run-r", Control: "control-k"}}, field: "By.Registrant.Run"},
		{name: "control without control", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl}}, field: "By.Registrant.Control"},
		{name: "engine with control", by: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine, Control: "control-k"}}, field: "By.Registrant.Control"},
		{name: "cause without kind", by: engineWith(ledger.Cause{Event: "event-e"}), field: "By.Cause.Kind"},
		{name: "unknown cause kind", by: engineWith(ledger.Cause{Kind: "rumour", Event: "event-e"}), field: "By.Cause.Kind"},
		{name: "event cause without event", by: engineWith(ledger.Cause{Kind: ledger.CauseKindEvent}), field: "By.Cause.Event"},
		{name: "event cause with a decision", by: engineWith(ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-e", Decision: "decision-d"}), field: "By.Cause.Decision"},
		{name: "decision cause without decision", by: engineWith(ledger.Cause{Kind: ledger.CauseKindDecision}), field: "By.Cause.Decision"},
		{name: "pending cause without pending", by: engineWith(ledger.Cause{Kind: ledger.CauseKindPending}), field: "By.Cause.Pending"},
		{name: "run cause without run", by: engineWith(ledger.Cause{Kind: ledger.CauseKindRun}), field: "By.Cause.Run"},
		{name: "run cause with a pending item", by: engineWith(ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q", Pending: "pending-n"}), field: "By.Cause.Pending"},
		{name: "train report cause without number", by: engineWith(ledger.Cause{Kind: ledger.CauseKindTrainReport}), field: "By.Cause.Report"},
		{name: "control cause with a report", by: engineWith(ledger.Cause{Kind: ledger.CauseKindControl, Control: "control-k", Report: 7}), field: "By.Cause.Report"},
		{name: "control cause without control", by: engineWith(ledger.Cause{Kind: ledger.CauseKindControl}), field: "By.Cause.Control"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkBy("By", tt.by)
			if tt.field == "" {
				if err != nil {
					t.Fatalf("checkBy() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), tt.field+":") {
				t.Fatalf("checkBy() = %v, want ErrForm naming %s", err, tt.field)
			}
		})
	}
	for _, tt := range []struct {
		by    ledger.By
		field string
	}{
		{ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun}}, "CorrectionInput.EventFix.Registrant.Run"},
		{engineWith(ledger.Cause{Kind: ledger.CauseKindRun}), "CorrectionInput.EventFix.Cause.Run"},
	} {
		err := checkBy("CorrectionInput.EventFix", tt.by)
		if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), ": "+tt.field+": ") {
			t.Errorf("checkBy(CorrectionInput.EventFix, %+v) = %v, want ErrForm naming %s", tt.by, err, tt.field)
		}
	}
}

// TestCauseTargetsMustExist checks that a cause naming an event, decision or
// pending item must be in the Book, and that the opaque causes are never
// looked up.
func TestCauseTargetsMustExist(t *testing.T) {
	f := newBook()
	unit := f.unit("item-u", f.task("item-t"))
	event := f.event(unit, ledger.Started{})
	decision := f.decision("decision-d", ledger.DecisionRecord{Project: testProject, Question: "which?"})
	pending := f.pending("pending-n", ledger.PendingRecord{Subject: ledger.PendingSubject{Project: testProject}})
	book := f.book
	before := deepCopy(book)

	tests := []struct {
		name  string
		cause ledger.Cause
		want  *ledger.TargetNotFoundError
	}{
		{name: "event", cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: event}},
		{name: "decision", cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: decision}},
		{name: "pending item", cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: pending}},
		{name: "no cause", cause: ledger.Cause{}},
		{
			name:  "missing event",
			cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: "item-u/e9"},
			want:  &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "item-u/e9"},
		},
		{
			name:  "missing decision",
			cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-x"},
			want:  &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindDecision, ID: "decision-x"},
		},
		{
			name:  "missing pending item",
			cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-x"},
			want:  &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindPending, ID: "pending-x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkCause(book, tt.cause)
			got, _ := errors.AsType[*ledger.TargetNotFoundError](err)
			if (err == nil) != (tt.want == nil) || tt.want != nil && (got == nil || *got != *tt.want) {
				t.Fatalf("checkCause() = %#v, want %#v", err, tt.want)
			}
		})
	}
	if !reflect.DeepEqual(book, before) {
		t.Error("checkCause changed the Book")
	}

	for _, c := range []ledger.Cause{
		{Kind: ledger.CauseKindRun, Run: "run-q"},
		{Kind: ledger.CauseKindTrainReport, Report: 7},
		{Kind: ledger.CauseKindControl, Control: "control-k"},
	} {
		// A nil Book panics on any lookup.
		if err := checkCause(nil, c); err != nil {
			t.Errorf("checkCause(nil, %s cause) = %v, want nil", c.Kind, err)
		}
	}
}

// TestCauseScopeNamesRecords checks that the scope of a cause names the event,
// decision or pending item it refers to, once, and nothing for an opaque
// cause.
func TestCauseScopeNamesRecords(t *testing.T) {
	base := model.Scope{Items: []ids.ItemID{"item-u"}, Pendings: []ids.PendingID{"pending-n"}}
	tests := []struct {
		name  string
		cause ledger.Cause
		want  model.Scope
	}{
		{
			name:  "event",
			cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-e"},
			want:  model.Scope{Items: []ids.ItemID{"item-u"}, Events: []ids.EventID{"event-e"}, Pendings: []ids.PendingID{"pending-n"}},
		},
		{
			name:  "decision",
			cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-d"},
			want:  model.Scope{Items: []ids.ItemID{"item-u"}, Decisions: []ids.DecisionID{"decision-d"}, Pendings: []ids.PendingID{"pending-n"}},
		},
		{
			name:  "another pending item",
			cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-c"},
			want:  model.Scope{Items: []ids.ItemID{"item-u"}, Pendings: []ids.PendingID{"pending-n", "pending-c"}},
		},
		{
			name:  "pending item already named",
			cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-n"},
			want:  base,
		},
		{name: "run", cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-q"}, want: base},
		{name: "train report", cause: ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 7}, want: base},
		{name: "control", cause: ledger.Cause{Kind: ledger.CauseKindControl, Control: "control-k"}, want: base},
		{name: "no cause", cause: ledger.Cause{}, want: base},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := model.Scope{Items: slices.Clone(base.Items), Pendings: slices.Grow(slices.Clone(base.Pendings), 4)}
			got := withCause(s, tt.cause)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("withCause() = %+v, want %+v", got, tt.want)
			}
			if !reflect.DeepEqual(s.Pendings[:cap(s.Pendings)][1:2], []ids.PendingID{""}) {
				t.Errorf("withCause wrote into the backing array of the given scope: %q", s.Pendings[:cap(s.Pendings)])
			}
		})
	}
}

// TestTextErrorMapping checks that every problem of the text check becomes the
// ledger's text problem of the same name, with every field of the check's
// error kept and its message as Message.
func TestTextErrorMapping(t *testing.T) {
	seen := 0
	for p := ledgertext.Problem(1); !strings.HasPrefix(p.String(), "Problem("); p++ {
		e := &ledgertext.Error{
			Field: "DecisionInput.Options[1]", Line: 3, Part: "paragraph 2", Problem: p,
			Got: 401, Limit: 400, Element: "heading", Escaped: `\# heading`,
		}
		want := &ledger.TextError{
			Field: e.Field, Line: e.Line, Part: e.Part, Problem: ledger.TextProblem(kebab(p.String())),
			Got: e.Got, Limit: e.Limit, Element: e.Element, Escaped: e.Escaped, Message: e.Error(),
		}
		got := textError(e)
		if !reflect.DeepEqual(got, want) || !got.Problem.Valid() {
			t.Errorf("textError(%s) = %#v, want %#v with a valid problem", p, got, want)
		}
		seen++
	}
	if n := len(ledger.TextProblem("").Values()); seen != n {
		t.Errorf("the text check has %d problems, the ledger %d", seen, n)
	}

	err := checkText(ledgertext.Option, "DecisionInput.Options[1]", strings.Repeat("o", 121))
	want := &ledger.TextError{
		Field: "DecisionInput.Options[1]", Problem: ledger.TextProblemTooLong, Got: 121, Limit: 120,
		Message: "DecisionInput.Options[1]: 121 characters, at most 120",
	}
	if !reflect.DeepEqual(err, want) {
		t.Errorf("checkText(121 characters) = %#v, want %#v", err, want)
	}
	for _, text := range []string{"", " \t\n", "keep `kit.go` as **one** file"} {
		if err := checkText(ledgertext.Option, "DecisionInput.Options[1]", text); err != nil {
			t.Errorf("checkText(%q) = %v, want nil", text, err)
		}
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

// TestTextCheckedWhateverRegistrant checks that a reason is checked against
// its field's limit whoever registers it, the engine included.
func TestTextCheckedWhateverRegistrant(t *testing.T) {
	for _, r := range []ledger.Registrant{testEngine, testRun, testControl} {
		t.Run(string(r.Kind), func(t *testing.T) {
			long := ledger.By{Registrant: r, Reason: strings.Repeat("r", 201)}
			err := checkReason(ledgertext.Reason, long)
			var te *ledger.TextError
			if !errors.As(err, &te) || te.Field != "By.Reason" || te.Problem != ledger.TextProblemTooLong || te.Limit != 200 {
				t.Fatalf("checkReason(Reason, 201 characters) = %#v, want too-long at By.Reason, limit 200", err)
			}
			if err := checkReason(ledgertext.CorrectionReason, long); err != nil {
				t.Errorf("checkReason(CorrectionReason, 201 characters) = %v, want nil", err)
			}
			twoLines := ledger.By{Registrant: r, Reason: "first line\nsecond line"}
			if err := checkReason(ledgertext.CorrectionReason, twoLines); !errors.As(err, &te) || te.Problem != ledger.TextProblemNotOneLine {
				t.Errorf("checkReason(CorrectionReason, two lines) = %#v, want not-one-line", err)
			}
		})
	}
}

// TestRequireText checks that a blank required text is a form error naming
// its field.
func TestRequireText(t *testing.T) {
	for _, text := range []string{"", " ", "\t\n"} {
		err := requireText("Question", text)
		if !errors.Is(err, ledger.ErrForm) || !strings.Contains(err.Error(), "Question:") {
			t.Errorf("requireText(%q) = %v, want ErrForm naming Question", text, err)
		}
	}
	if err := requireText("Question", "which?"); err != nil {
		t.Errorf("requireText(which?) = %v, want nil", err)
	}
}

// TestLookupsReportNotFound checks that the lookups find the records of a Book
// and report a missing one as not found, naming its kind and identifier.
func TestLookupsReportNotFound(t *testing.T) {
	f := newBook()
	task := f.task("item-t")
	work := f.workItem("item-w", f.unit("item-u", task))
	event := f.event(work, ledger.Completed{})
	decision := f.decision("decision-d", ledger.DecisionRecord{Project: testProject, Item: work})
	pending := f.pending("pending-n", ledger.PendingRecord{Subject: ledger.PendingSubject{Project: testProject, Item: work}})
	b := f.book

	if got, err := lookupItem(b, work); err != nil || got.ID != work {
		t.Errorf("lookupItem(%s) = %v, %v", work, got.ID, err)
	}
	if got, err := lookupEvent(b, event); err != nil || got.ID != event || got.Item != work {
		t.Errorf("lookupEvent(%s) = %+v, %v", event, got, err)
	}
	if got, err := lookupDecision(b, decision); err != nil || got.ID != decision {
		t.Errorf("lookupDecision(%s) = %v, %v", decision, got.ID, err)
	}
	if got, err := lookupPending(b, pending); err != nil || got.ID != pending {
		t.Errorf("lookupPending(%s) = %v, %v", pending, got.ID, err)
	}
	if err := checkProject(b, otherProject); err != nil {
		t.Errorf("checkProject(%s) = %v", otherProject, err)
	}

	missing := []struct {
		name string
		err  error
		want *ledger.NotFoundError
	}{
		{"item", second(lookupItem(b, "item-x")), &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "item-x"}},
		{"event", second(lookupEvent(b, "item-w/e9")), &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "item-w/e9"}},
		{"decision", second(lookupDecision(b, "decision-x")), &ledger.NotFoundError{Kind: ledger.RecordKindDecision, ID: "decision-x"}},
		{"pending item", second(lookupPending(b, "pending-x")), &ledger.NotFoundError{Kind: ledger.RecordKindPending, ID: "pending-x"}},
		{"project", checkProject(b, "project-x"), &ledger.NotFoundError{Kind: ledger.RecordKindProject, ID: "project-x"}},
	}
	for _, m := range missing {
		if !reflect.DeepEqual(m.err, m.want) || !errors.Is(m.err, ledger.ErrNotFound) {
			t.Errorf("missing %s: %#v, want %#v", m.name, m.err, m.want)
		}
	}
	b.Projects[otherProject] = false
	if err := checkProject(b, otherProject); !errors.Is(err, ledger.ErrNotFound) {
		t.Errorf("checkProject(unregistered %s) = %v, want not found", otherProject, err)
	}
}

func second[T any](_ T, err error) error { return err }
