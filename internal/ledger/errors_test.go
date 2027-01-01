package ledger

import (
	"errors"
	"fmt"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestErrorClasses checks that IsRecoverable accepts exactly the five
// recoverable errors, directly and wrapped, and that *NotFoundError matches
// ErrNotFound.
func TestErrorClasses(t *testing.T) {
	recoverable := []error{
		&TargetNotFoundError{Role: TargetRoleCounterpart, Kind: RecordKindItem, ID: "item-7"},
		&CycleError{Items: []ids.ItemID{"item-1", "item-2"}},
		&TextError{Field: "By.Reason", Problem: TextProblemNotOneLine},
		&AnsweredError{Existing: PendingAnswer{Text: "go ahead"}},
		&DeleteRefusedError{Refusal: DeleteRefusalLanding},
	}
	for _, err := range recoverable {
		t.Run(fmt.Sprintf("%T", err), func(t *testing.T) {
			if !IsRecoverable(err) {
				t.Errorf("IsRecoverable(%v) = false, want true", err)
			}
			if wrapped := fmt.Errorf("register: %w", err); !IsRecoverable(wrapped) {
				t.Errorf("IsRecoverable(%v) = false, want true", wrapped)
			}
		})
	}

	notFound := &NotFoundError{Kind: RecordKindDecision, ID: "decision-3"}
	notRecoverable := []struct {
		name string
		err  error
	}{
		{"ErrNotFound", ErrNotFound},
		{"NotFoundError", notFound},
		{"ErrEnded", ErrEnded},
		{"ErrForm", ErrForm},
		{"wrapped ErrForm", fmt.Errorf("%w: wrong level", ErrForm)},
		{"ErrInvalidQuery", ErrInvalidQuery},
		{"unrelated", errors.New("disk full")},
		{"nil", nil},
	}
	for _, c := range notRecoverable {
		if IsRecoverable(c.err) {
			t.Errorf("IsRecoverable(%s) = true, want false", c.name)
		}
	}

	if !errors.Is(notFound, ErrNotFound) {
		t.Errorf("errors.Is(%v, ErrNotFound) = false, want true", notFound)
	}
	wrapped := fmt.Errorf("items: %w", notFound)
	if !errors.Is(wrapped, ErrNotFound) {
		t.Errorf("errors.Is(%v, ErrNotFound) = false, want true", wrapped)
	}
	if got, ok := errors.AsType[*NotFoundError](wrapped); !ok || got != notFound {
		t.Errorf("errors.AsType[*NotFoundError](%v) = %v, %t, want %v, true", wrapped, got, ok, notFound)
	}
}

// TestErrorMessages checks that each error's message names what it is about.
func TestErrorMessages(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			"NotFoundError",
			&NotFoundError{Kind: RecordKindProject, ID: "proj-a"},
			`ledger: project "proj-a" not found`,
		},
		{
			"TargetNotFoundError",
			&TargetNotFoundError{Role: TargetRoleIntroducedBy, Kind: RecordKindItem, ID: "item-7"},
			`ledger: introduced-by item "item-7" not found`,
		},
		{
			"CycleError",
			&CycleError{Items: []ids.ItemID{"item-1", "item-2", "item-3"}},
			"ledger: cycle through item-1, item-2, item-3",
		},
		{
			"TextError with message",
			&TextError{
				Field: "DecisionInput.Options[1]", Problem: TextProblemTooLong, Got: 250, Limit: 200,
				Message: "DecisionInput.Options[1]: 250 characters, at most 200",
			},
			"DecisionInput.Options[1]: 250 characters, at most 200",
		},
		{
			"TextError without message",
			&TextError{Field: "By.Reason", Problem: TextProblemNotOneLine},
			"By.Reason: not-one-line",
		},
		{
			"AnsweredError",
			&AnsweredError{Existing: PendingAnswer{Text: "go ahead"}},
			`ledger: pending item already answered: "go ahead"`,
		},
		{
			"DeleteRefusedError",
			&DeleteRefusedError{Refusal: DeleteRefusalUnitStart},
			"ledger: event may not be deleted: unit-start",
		},
	}
	for _, c := range cases {
		if got := c.err.Error(); got != c.want {
			t.Errorf("%s: Error() = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestErrorEnumValues checks that the enumerations of the errors list exactly
// the contract's texts in order and reject the zero value and an unknown text.
func TestErrorEnumValues(t *testing.T) {
	t.Run("TargetRole", func(t *testing.T) {
		checkEnum[TargetRole](t, "counterpart", "introduced-by", "cause", "basis")
	})
	t.Run("TextProblem", func(t *testing.T) {
		checkEnum[TextProblem](t, "too-long", "too-many-items", "not-one-line",
			"not-one-paragraph", "not-allowed", "web-link-only", "read-as-markup")
	})
	t.Run("DeleteRefusal", func(t *testing.T) {
		checkEnum[DeleteRefusal](t, "creation", "unit-start", "landing")
	})
}
