package assembly

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerSentinels pairs the ledger's unstructured errors with the port's.
var ledgerSentinels = []struct{ ledger, port error }{
	{ledger.ErrNotFound, port.ErrNotFound},
	{ledger.ErrEnded, port.ErrEnded},
	{ledger.ErrForm, port.ErrForm},
	{ledger.ErrInvalidQuery, port.ErrInvalid},
}

// portError returns a *ledgerFailure for err, which the ledger's operation op
// returned, with the port's error of the same class: the ledger's five
// recoverable refusals have the port's recoverable types, and its not-found,
// ended, form and invalid-query errors the port's. Any other error, or one
// carrying a kind the tables lack, has no port error. It returns nil for nil.
func portError(op string, err error) error {
	if err == nil {
		return nil
	}
	if mapped := classify(op, err); mapped != nil {
		return mapped
	}
	return &ledgerFailure{text: "ledger " + op + ": " + errclass.Of(err), errs: []error{err}}
}

// classify returns the error for a ledger error whose class it knows, and
// nil for any other.
func classify(op string, err error) error {
	unmapped := func(conv error) error {
		return &ledgerFailure{text: "ledger " + op + ": " + conv.Error(), errs: []error{err}}
	}
	mapped := func(pe error) error {
		return &ledgerFailure{text: pe.Error(), errs: []error{pe, err}}
	}
	if e, ok := errors.AsType[*ledger.TargetNotFoundError](err); ok {
		role, conv := targetRoleTable.portOf(e.Role)
		if conv != nil {
			return unmapped(conv)
		}
		kind, conv := recordKindTable.portOf(e.Kind)
		if conv != nil {
			return unmapped(conv)
		}
		return mapped(&port.TargetNotFoundError{Role: role, Kind: kind, ID: e.ID})
	}
	if e, ok := errors.AsType[*ledger.CycleError](err); ok {
		return mapped(&port.CycleError{Items: slices.Clone(e.Items)})
	}
	if e, ok := errors.AsType[*ledger.TextError](err); ok {
		problem, conv := textProblemTable.portOf(e.Problem)
		if conv != nil {
			return unmapped(conv)
		}
		return mapped(&port.TextError{
			Field: e.Field, Line: e.Line, Part: e.Part, Problem: problem, Got: e.Got, Limit: e.Limit,
			Message: textMessage(e, problem),
		})
	}
	if e, ok := errors.AsType[*ledger.AnsweredError](err); ok {
		return mapped(&port.AnsweredError{Existing: e.Existing.Text})
	}
	if e, ok := errors.AsType[*ledger.DeleteRefusedError](err); ok {
		refusal, conv := deleteRefusalTable.portOf(e.Refusal)
		if conv != nil {
			return unmapped(conv)
		}
		return mapped(&port.DeleteRefusedError{Refusal: refusal})
	}
	if e, ok := errors.AsType[*ledger.NotFoundError](err); ok {
		kind, conv := recordKindTable.portOf(e.Kind)
		if conv != nil {
			return unmapped(conv)
		}
		return mapped(&port.NotFoundError{Kind: kind, ID: e.ID})
	}
	for _, s := range ledgerSentinels {
		if errors.Is(err, s.ledger) {
			return &ledgerFailure{text: s.port.Error() + " (ledger " + op + ")", errs: []error{s.port, err}}
		}
	}
	return nil
}

// textMessage describes a text error by its place and problem; the ledger's
// own message is not used because it may quote the rejected text.
func textMessage(e *ledger.TextError, problem port.TextProblem) string {
	var b strings.Builder
	b.WriteString("ledger text " + e.Field)
	if e.Part != "" {
		b.WriteString(", " + e.Part)
	}
	if e.Line > 0 {
		fmt.Fprintf(&b, ", line %d", e.Line)
	}
	b.WriteString(": " + string(problem))
	if e.Limit > 0 {
		fmt.Fprintf(&b, " (%d, at most %d)", e.Got, e.Limit)
	}
	return b.String()
}

// ledgerFailure is the adapter's error for a ledger error. Its text is the
// port error's, or names the operation and the error's class, never the
// ledger's text, which may carry the caller's values or storage details; it
// unwraps to the port's error, when the port has a class for it, and to the
// ledger's error.
type ledgerFailure struct {
	text string
	errs []error
}

func (e *ledgerFailure) Error() string { return e.text }

func (e *ledgerFailure) Unwrap() []error { return e.errs }
