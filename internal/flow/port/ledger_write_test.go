package port

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
)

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

// TestLedgerWriteOps checks that each write operation type returns its own
// WriteOp and that together they cover every value; IF-0187-2 names one
// value per operation and leaves the texts to the port.
func TestLedgerWriteOps(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("WriteOp", ParseWriteOp, "create-items", "record-event", "update-item", "start-wait",
		"cancel-wait", "place-hold", "update-hold", "release-hold", "register-plan-version",
		"register-submission", "repoint-submission", "record-size", "record-decision", "raise-pending",
		"note-pending", "answer-pending", "withdraw-pending", "correct", "delete-event"))

	writes := []LedgerWrite{
		CreateItems{},
		RecordEvent{},
		UpdateItem{},
		StartWait{},
		CancelWait{},
		PlaceHold{},
		UpdateHold{},
		ReleaseHold{},
		RegisterPlanVersion{},
		RegisterSubmission{},
		RepointSubmission{},
		RecordSize{},
		RecordDecision{},
		RaisePending{},
		NotePending{},
		AnswerPending{},
		WithdrawPending{},
		Correct{},
		DeleteEvent{},
	}
	owner := map[WriteOp]string{}
	for _, w := range writes {
		name := reflect.TypeOf(w).Name()
		op := w.Op()
		if string(op) != kebab(name) {
			t.Errorf("%s.Op() = %q, want %q", name, op, kebab(name))
		}
		if prev, ok := owner[op]; ok {
			t.Errorf("%s and %s share WriteOp %q", prev, name, op)
		}
		owner[op] = name
	}
	for _, op := range WriteOp("").Values() {
		if _, ok := owner[op]; !ok {
			t.Errorf("WriteOp %q has no operation type", op)
		}
	}
}

// TestEventPayloadKinds checks that PayloadFor gives the zero payload of
// every kind RecordEvent carries and nil for the other kinds (IF-0187-2).
func TestEventPayloadKinds(t *testing.T) {
	t.Parallel()
	notCarried := []EventKind{EventCreated, EventPlanRegistered, EventSubmitted, "", "no-such-kind"}
	carried := 0
	for _, k := range append(EventKind("").Values(), "", "no-such-kind") {
		p := PayloadFor(k)
		if slices.Contains(notCarried, k) {
			if p != nil {
				t.Errorf("PayloadFor(%q) = %#v, want nil", k, p)
			}
			continue
		}
		carried++
		if p == nil {
			t.Errorf("PayloadFor(%q) = nil", k)
			continue
		}
		if p.Kind() != k {
			t.Errorf("PayloadFor(%q).Kind() = %q", k, p.Kind())
		}
		if !reflect.ValueOf(p).IsZero() {
			t.Errorf("PayloadFor(%q) = %#v, want the zero value", k, p)
		}
	}
	if carried != 19 {
		t.Errorf("PayloadFor carries %d kinds, want 19", carried)
	}

	types := []EventPayload{
		IssueLinked{},
		PlanActivated{},
		PlanFailed{},
		PlanInvalidated{},
		DependencyArranged{},
		Started{},
		Returned{},
		Approved{},
		Reworked{},
		Boarded{},
		Voided{},
		Unboarded{},
		Landed{},
		Completed{},
		Cancelled{},
		Reopened{},
		NoMoreUnits{},
		VerificationPassed{},
		VerificationFailed{},
	}
	for _, p := range types {
		if got := PayloadFor(p.Kind()); reflect.TypeOf(got) != reflect.TypeOf(p) {
			t.Errorf("%T.Kind() = %q, but PayloadFor(%q) is %T", p, p.Kind(), p.Kind(), got)
		}
	}
}

// TestLedgerErrorClasses checks which ledger errors are recoverable and
// which are not valid, also when wrapped, and what their texts name
// (IF-0187-2).
func TestLedgerErrorClasses(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("TargetRole", ParseTargetRole, "counterpart", "introduced-by", "cause", "basis"))
	checkEnum(t, enumOf("TextProblem", ParseTextProblem, "too-long", "too-many-items", "not-one-line",
		"not-one-paragraph", "not-allowed", "web-link-only", "read-as-markup"))
	checkEnum(t, enumOf("DeleteRefusal", ParseDeleteRefusal, "creation", "unit-start", "landing"))

	notFound := &NotFoundError{Kind: RecordKindHold, ID: "hold-9"}
	text := &TextError{
		Field: "By.Reason", Line: 1, Part: "reason", Problem: TextProblemTooLong, Got: 250, Limit: 200,
		Message: "By.Reason: 250 characters, at most 200",
	}
	sentinels := map[string]error{"ErrNotFound": ErrNotFound, "ErrEnded": ErrEnded, "ErrForm": ErrForm}
	cases := []struct {
		err         error
		recoverable bool
		sentinel    string
		names       []string
	}{
		{
			&TargetNotFoundError{Role: TargetRoleCounterpart, Kind: RecordKindItem, ID: "item-7"}, true, "",
			[]string{"counterpart", "item", "item-7"},
		},
		{&CycleError{Items: []ids.ItemID{"item-1", "item-2"}}, true, "", []string{"item-1", "item-2"}},
		{text, true, "", nil},
		{&AnsweredError{Existing: "go ahead"}, true, "", []string{"go ahead"}},
		{&DeleteRefusedError{Refusal: DeleteRefusalUnitStart}, true, "", []string{"unit-start"}},
		{notFound, false, "ErrNotFound", []string{"hold", "hold-9"}},
		{ErrNotFound, false, "ErrNotFound", nil},
		{ErrEnded, false, "ErrEnded", nil},
		{fmt.Errorf("%w: plan version 2 is no longer valid", ErrForm), false, "ErrForm", nil},
		{ErrInvalid, false, "", nil},
		{errors.New("database is locked"), false, "", nil},
	}
	for _, c := range cases {
		for _, err := range []error{c.err, fmt.Errorf("apply plan: %w", c.err)} {
			if got := IsRecoverable(err); got != c.recoverable {
				t.Errorf("IsRecoverable(%v) = %v, want %v", err, got, c.recoverable)
			}
			for name, s := range sentinels {
				if got, want := errors.Is(err, s), name == c.sentinel; got != want {
					t.Errorf("errors.Is(%v, %s) = %v, want %v", err, name, got, want)
				}
			}
		}
		for _, name := range c.names {
			if !strings.Contains(c.err.Error(), name) {
				t.Errorf("%q does not name %q", c.err.Error(), name)
			}
		}
	}
	if IsRecoverable(nil) {
		t.Error("IsRecoverable(nil) = true")
	}
	if text.Error() != text.Message {
		t.Errorf("TextError.Error() = %q, want Message %q", text.Error(), text.Message)
	}

	var nf *NotFoundError
	if !errors.As(fmt.Errorf("load: %w", notFound), &nf) || nf.Kind != RecordKindHold || nf.ID != "hold-9" {
		t.Errorf("errors.As gave %#v, want %#v", nf, notFound)
	}
	var tnf *TargetNotFoundError
	if !errors.As(fmt.Errorf("write: %w", cases[0].err), &tnf) || tnf.Role != TargetRoleCounterpart {
		t.Errorf("errors.As gave %#v, want %#v", tnf, cases[0].err)
	}
}
