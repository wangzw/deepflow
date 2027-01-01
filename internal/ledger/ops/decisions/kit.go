package decisions

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// checkBy returns a form error unless by has a known registrant kind with
// exactly the field of that kind set, and a cause that is zero or has a known
// kind with exactly the field of that kind set. The field a form error names
// is under prefix, the path of by: By for an input's By.
func checkBy(prefix string, by ledger.By) error {
	r := by.Registrant
	if !r.Kind.Valid() {
		return formError(prefix+".Registrant.Kind", "%q is not a registrant kind", r.Kind)
	}
	if (r.Run != "") != (r.Kind == ledger.RegistrantKindRun) {
		return formError(prefix+".Registrant.Run", "is set exactly when the registrant kind is run")
	}
	if (r.Control != "") != (r.Kind == ledger.RegistrantKindControl) {
		return formError(prefix+".Registrant.Control", "is set exactly when the registrant kind is control")
	}
	c := by.Cause
	if c == (ledger.Cause{}) {
		return nil
	}
	if !c.Kind.Valid() {
		return formError(prefix+".Cause.Kind", "%q is not a cause kind", c.Kind)
	}
	fields := []struct {
		name string
		kind ledger.CauseKind
		set  bool
	}{
		{"Event", ledger.CauseKindEvent, c.Event != ""},
		{"Decision", ledger.CauseKindDecision, c.Decision != ""},
		{"Pending", ledger.CauseKindPending, c.Pending != ""},
		{"Run", ledger.CauseKindRun, c.Run != ""},
		{"Report", ledger.CauseKindTrainReport, c.Report != 0},
		{"Control", ledger.CauseKindControl, c.Control != ""},
	}
	for _, f := range fields {
		if f.set != (c.Kind == f.kind) {
			return formError(prefix+".Cause."+f.name, "is set exactly when the cause kind is %s", f.kind)
		}
	}
	return nil
}

// checkCause returns a *ledger.TargetNotFoundError in the role cause when c
// names an event, decision or pending item that b does not hold. A run, a
// train report or a control is opaque and not looked up.
func checkCause(b *model.Book, c ledger.Cause) error {
	var err error
	switch c.Kind {
	case ledger.CauseKindEvent:
		_, err = lookupEvent(b, c.Event)
	case ledger.CauseKindDecision:
		_, err = lookupDecision(b, c.Decision)
	case ledger.CauseKindPending:
		_, err = lookupPending(b, c.Pending)
	}
	return asTarget(err, ledger.TargetRoleCause)
}

// withCause returns s also naming the event, decision or pending item c
// refers to, once. It never writes into the arrays behind s's slices.
func withCause(s model.Scope, c ledger.Cause) model.Scope {
	switch c.Kind {
	case ledger.CauseKindEvent:
		s.Events = addOnce(s.Events, c.Event)
	case ledger.CauseKindDecision:
		s.Decisions = addOnce(s.Decisions, c.Decision)
	case ledger.CauseKindPending:
		s.Pendings = addOnce(s.Pendings, c.Pending)
	}
	return s
}

func addOnce[T comparable](list []T, v T) []T {
	if slices.Contains(list, v) {
		return list
	}
	return append(slices.Clip(list), v)
}

// checkText checks text, the value of the input field at path field, against
// spec, whoever registers it. A blank or valid text passes; otherwise the
// result is a *ledger.TextError.
func checkText(spec ledgertext.Spec, field, text string) error {
	err := spec.Check(field, text)
	if e, ok := errors.AsType[*ledgertext.Error](err); ok {
		return textError(e)
	}
	return err
}

// checkReason checks by.Reason against spec with checkText.
func checkReason(spec ledgertext.Spec, by ledger.By) error {
	return checkText(spec, "By.Reason", by.Reason)
}

var textProblems = map[ledgertext.Problem]ledger.TextProblem{
	ledgertext.TooLong:         ledger.TextProblemTooLong,
	ledgertext.TooManyItems:    ledger.TextProblemTooManyItems,
	ledgertext.NotOneLine:      ledger.TextProblemNotOneLine,
	ledgertext.NotOneParagraph: ledger.TextProblemNotOneParagraph,
	ledgertext.NotAllowed:      ledger.TextProblemNotAllowed,
	ledgertext.WebLinkOnly:     ledger.TextProblemWebLinkOnly,
	ledgertext.ReadAsMarkup:    ledger.TextProblemReadAsMarkup,
}

// textError returns the ledger's form of the text check's error e.
func textError(e *ledgertext.Error) *ledger.TextError {
	return &ledger.TextError{
		Field: e.Field, Line: e.Line, Part: e.Part, Problem: textProblems[e.Problem],
		Got: e.Got, Limit: e.Limit, Element: e.Element, Escaped: e.Escaped, Message: e.Error(),
	}
}

// formError returns ledger.ErrForm wrapped with the field and the problem.
func formError(field, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ledger.ErrForm, field, fmt.Sprintf(format, args...))
}

// requireText returns a form error naming field when text is blank.
func requireText(field, text string) error {
	if strings.TrimSpace(text) == "" {
		return formError(field, "is required")
	}
	return nil
}

// The lookups return the record of b by value, sharing its slices, maps and
// pointers with b, or a *ledger.NotFoundError.

func lookupItem(b *model.Book, id ids.ItemID) (ledger.ItemRecord, error) {
	if r, ok := b.Items[id]; ok {
		return r, nil
	}
	return ledger.ItemRecord{}, notFound(ledger.RecordKindItem, id)
}

func lookupEvent(b *model.Book, id ids.EventID) (ledger.EventRecord, error) {
	for _, events := range b.Events {
		for _, e := range events {
			if e.ID == id {
				return e, nil
			}
		}
	}
	return ledger.EventRecord{}, notFound(ledger.RecordKindEvent, id)
}

func lookupDecision(b *model.Book, id ids.DecisionID) (ledger.DecisionRecord, error) {
	if r, ok := b.Decisions[id]; ok {
		return r, nil
	}
	return ledger.DecisionRecord{}, notFound(ledger.RecordKindDecision, id)
}

func lookupPending(b *model.Book, id ids.PendingID) (ledger.PendingRecord, error) {
	if r, ok := b.Pendings[id]; ok {
		return r, nil
	}
	return ledger.PendingRecord{}, notFound(ledger.RecordKindPending, id)
}

// checkProject returns a *ledger.NotFoundError unless b says the project was
// registered.
func checkProject(b *model.Book, p ids.ProjectID) error {
	if !b.Projects[p] {
		return notFound(ledger.RecordKindProject, p)
	}
	return nil
}

func notFound[T ~string](kind ledger.RecordKind, id T) error {
	return &ledger.NotFoundError{Kind: kind, ID: string(id)}
}

// asTarget turns a *ledger.NotFoundError into the *ledger.TargetNotFoundError
// of the same record in role; any other error, nil included, is returned as
// it is.
func asTarget(err error, role ledger.TargetRole) error {
	if nf, ok := errors.AsType[*ledger.NotFoundError](err); ok {
		return &ledger.TargetNotFoundError{Role: role, Kind: nf.Kind, ID: nf.ID}
	}
	return err
}
