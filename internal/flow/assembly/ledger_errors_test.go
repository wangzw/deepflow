package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// asPort returns the port error of type E that err is or wraps.
func asPort[E error](t *testing.T, err error) E {
	t.Helper()
	got, ok := errors.AsType[E](err)
	if !ok {
		var zero E
		t.Fatalf("error %v (%T) is not a %T", err, err, zero)
	}
	return got
}

// keepsLedgerError reports got unless its text is that of the port error pe
// it carries and it unwraps to the ledger's error cause as well.
func keepsLedgerError(t *testing.T, got, pe, cause error) {
	t.Helper()
	if got.Error() != pe.Error() {
		t.Errorf("error text %q, want the port error's %q", got, pe)
	}
	if !errors.Is(got, cause) {
		t.Errorf("error %v does not unwrap to the ledger's error %v", got, cause)
	}
}

// TestLedgerErrorsMap checks that each ledger error comes back as the port's
// error of the same class with a text of the adapter's own, unwrapping to
// both the port's error and the ledger's, that only the ledger's recoverable
// refusals are recoverable on the port, and that an unclassified error keeps
// its cause without its text.
func TestLedgerErrorsMap(t *testing.T) {
	t.Parallel()
	t.Run("nil", func(t *testing.T) {
		t.Parallel()
		if err := portError("read items", nil); err != nil {
			t.Errorf("portError(nil) = %v", err)
		}
	})
	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		for _, err := range []error{
			&ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "e-7"},
			fmt.Errorf("read: %w", &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "e-7"}),
		} {
			got := portError("read event", err)
			nf := asPort[*port.NotFoundError](t, got)
			if *nf != (port.NotFoundError{Kind: port.RecordKindEvent, ID: "e-7"}) || !errors.Is(got, port.ErrNotFound) || port.IsRecoverable(got) {
				t.Errorf("portError(%v) = %#v", err, nf)
			}
			keepsLedgerError(t, got, nf, err)
		}
		cause := fmt.Errorf("x: %w", ledger.ErrNotFound)
		if got := portError("read event", cause); !errors.Is(got, port.ErrNotFound) || !errors.Is(got, cause) {
			t.Errorf("portError(ErrNotFound) = %v, want port.ErrNotFound and the ledger's error", got)
		}
	})
	t.Run("target not found", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.TargetNotFoundError{Role: ledger.TargetRoleBasis, Kind: ledger.RecordKindPending, ID: "p-1"}
		got := portError("write", cause)
		target := asPort[*port.TargetNotFoundError](t, got)
		want := port.TargetNotFoundError{Role: port.TargetRoleBasis, Kind: port.RecordKindPending, ID: "p-1"}
		if *target != want || !port.IsRecoverable(got) {
			t.Errorf("portError(target) = %#v, recoverable %v", target, port.IsRecoverable(got))
		}
		keepsLedgerError(t, got, target, cause)
	})
	t.Run("cycle", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.CycleError{Items: []ids.ItemID{"u-1", "u-2", "u-1"}}
		got := portError("write", cause)
		cycle := asPort[*port.CycleError](t, got)
		if !reflect.DeepEqual(cycle.Items, []ids.ItemID{"u-1", "u-2", "u-1"}) || !port.IsRecoverable(got) {
			t.Errorf("portError(cycle) = %#v", cycle)
		}
		keepsLedgerError(t, got, cycle, cause)
	})
	t.Run("text", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.TextError{
			Field: "DecisionInput.Options[1]", Line: 2, Part: "item 3 of list 1", Problem: ledger.TextProblemTooLong,
			Got: 301, Limit: 300, Element: "list item", Escaped: "secret words",
			Message: "DecisionInput.Options[1]: secret words",
		}
		got := portError("write", cause)
		text := asPort[*port.TextError](t, got)
		keepsLedgerError(t, got, text, cause)
		if text.Field != "DecisionInput.Options[1]" || text.Line != 2 || text.Part != "item 3 of list 1" ||
			text.Problem != port.TextProblemTooLong || text.Got != 301 || text.Limit != 300 || !port.IsRecoverable(got) {
			t.Errorf("portError(text) = %#v", text)
		}
		for _, want := range []string{"DecisionInput.Options[1]", "item 3 of list 1", "line 2", "too-long", "301", "300"} {
			if !strings.Contains(text.Message, want) {
				t.Errorf("TextError.Message %q does not name %q", text.Message, want)
			}
		}
		if strings.Contains(got.Error(), "secret") {
			t.Errorf("error %q carries the request's text", got)
		}
	})
	t.Run("answered", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.AnsweredError{Existing: ledger.PendingAnswer{Text: "go ahead"}}
		got := portError("write", cause)
		answered := asPort[*port.AnsweredError](t, got)
		if answered.Existing != "go ahead" || !port.IsRecoverable(got) {
			t.Errorf("portError(answered) = %#v", answered)
		}
		keepsLedgerError(t, got, answered, cause)
	})
	t.Run("delete refused", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.DeleteRefusedError{Refusal: ledger.DeleteRefusalLanding}
		got := portError("write", cause)
		refused := asPort[*port.DeleteRefusedError](t, got)
		if refused.Refusal != port.DeleteRefusalLanding || !port.IsRecoverable(got) {
			t.Errorf("portError(refused) = %#v", refused)
		}
		keepsLedgerError(t, got, refused, cause)
	})
	t.Run("sentinels", func(t *testing.T) {
		t.Parallel()
		for _, c := range []struct {
			ledger, port error
		}{
			{ledger.ErrEnded, port.ErrEnded},
			{ledger.ErrForm, port.ErrForm},
			{ledger.ErrInvalidQuery, port.ErrInvalid},
		} {
			cause := fmt.Errorf("%w: By.Reason: secret words", c.ledger)
			got := portError("write", cause)
			if !errors.Is(got, c.port) || port.IsRecoverable(got) || strings.Contains(got.Error(), "secret") {
				t.Errorf("portError(%v) = %v, want %v, not recoverable, without the ledger's text", c.ledger, got, c.port)
			}
			if !errors.Is(got, cause) || !errors.Is(got, c.ledger) {
				t.Errorf("portError(%v) = %v, want it to unwrap to the ledger's error", c.ledger, got)
			}
		}
	})
	t.Run("unclassified", func(t *testing.T) {
		t.Parallel()
		for _, cause := range []error{errors.New("disk failed at /srv/secret/ledger.db"), context.Canceled} {
			got := portError("read items", cause)
			if !errors.Is(got, cause) || port.IsRecoverable(got) || errors.Is(got, port.ErrNotFound) ||
				strings.Contains(got.Error(), "/srv/secret") || !strings.Contains(got.Error(), "read items") {
				t.Errorf("portError(%v) = %v, want it wrapped without its text", cause, got)
			}
		}
	})
	t.Run("kind without a port value", func(t *testing.T) {
		t.Parallel()
		cause := &ledger.NotFoundError{Kind: "no-such-kind", ID: "x-1"}
		got := portError("read items", cause)
		if !errors.Is(got, cause) || errors.Is(got, port.ErrNotFound) || !strings.Contains(got.Error(), "no-such-kind") {
			t.Errorf("portError(%v) = %v, want the missing kind named and the cause kept", cause, got)
		}
		refusal := &ledger.DeleteRefusedError{Refusal: "no-such-refusal"}
		if got := portError("write", refusal); !errors.Is(got, refusal) || port.IsRecoverable(got) {
			t.Errorf("portError(%v) = %v, want the cause kept and not recoverable", refusal, got)
		}
	})
}
