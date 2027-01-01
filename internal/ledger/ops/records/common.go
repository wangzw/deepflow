package records

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Derivation is what the rules read of the state the ledger derives from
// events. Each method reads only the Book and returns the derivation's error
// when the Book lacks a record it needs.
type Derivation interface {
	// Ended reports whether the item's current status is an ended one.
	Ended(b *model.Book, item ids.ItemID) (bool, error)
	// PlanVersionState returns the state of the item's plan version, false
	// when the item has no such version or its plan-registered event is
	// deleted.
	PlanVersionState(b *model.Book, item ids.ItemID, version int) (ledger.PlanVersionState, bool, error)
}

// Cycles is the cycle check of a write.
type Cycles interface {
	// CheckCycle returns nil when no cycle passes through what the write
	// brings, the new items and the added constraints, with the removed
	// constraints taking no part; otherwise a *ledger.CycleError naming the
	// items of one cycle. Any other error is a defect of the caller or the
	// Book.
	CheckCycle(b *model.Book, items []ledger.ItemRecord, added, removed []ledger.ConstraintKey) error
}

// checkByForm returns ErrForm naming the field unless by has a registrant of
// a known kind with exactly the field of its kind set, and a cause that is
// zero or of a known kind with exactly the field of its kind set.
func checkByForm(by ledger.By) error {
	r := by.Registrant
	if !r.Kind.Valid() {
		return formError("By.Registrant.Kind", "%q is not a registrant kind", r.Kind)
	}
	if (r.Run != "") != (r.Kind == ledger.RegistrantKindRun) {
		return formError("By.Registrant.Run", "is set exactly for registrant kind %s", ledger.RegistrantKindRun)
	}
	if (r.Control != "") != (r.Kind == ledger.RegistrantKindControl) {
		return formError("By.Registrant.Control", "is set exactly for registrant kind %s", ledger.RegistrantKindControl)
	}
	c := by.Cause
	if c == (ledger.Cause{}) {
		return nil
	}
	if !c.Kind.Valid() {
		return formError("By.Cause.Kind", "%q is not a cause kind", c.Kind)
	}
	for _, f := range []struct {
		kind ledger.CauseKind
		name string
		set  bool
	}{
		{ledger.CauseKindEvent, "Event", c.Event != ""},
		{ledger.CauseKindDecision, "Decision", c.Decision != ""},
		{ledger.CauseKindPending, "Pending", c.Pending != ""},
		{ledger.CauseKindRun, "Run", c.Run != ""},
		{ledger.CauseKindTrainReport, "Report", c.Report != 0},
		{ledger.CauseKindControl, "Control", c.Control != ""},
	} {
		if f.set != (f.kind == c.Kind) {
			return formError("By.Cause."+f.name, "is set exactly for cause kind %s", f.kind)
		}
	}
	return nil
}

// checkCause returns a *ledger.TargetNotFoundError of role cause when c names
// an event, decision or pending item that b does not hold. A run, a train
// report or a control is not looked up.
func checkCause(b *model.Book, c ledger.Cause) error {
	var found bool
	var kind ledger.RecordKind
	var id string
	switch c.Kind {
	case ledger.CauseKindEvent:
		_, found = eventByID(b, c.Event)
		kind, id = ledger.RecordKindEvent, string(c.Event)
	case ledger.CauseKindDecision:
		_, found = b.Decisions[c.Decision]
		kind, id = ledger.RecordKindDecision, string(c.Decision)
	case ledger.CauseKindPending:
		_, found = b.Pendings[c.Pending]
		kind, id = ledger.RecordKindPending, string(c.Pending)
	default:
		return nil
	}
	if found {
		return nil
	}
	return &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: kind, ID: id}
}

// withCause returns s naming also the record checkCause looks up for c.
func withCause(s model.Scope, c ledger.Cause) model.Scope {
	switch {
	case c.Kind == ledger.CauseKindEvent && c.Event != "":
		s.Events = append(s.Events, c.Event)
	case c.Kind == ledger.CauseKindDecision && c.Decision != "":
		s.Decisions = append(s.Decisions, c.Decision)
	case c.Kind == ledger.CauseKindPending && c.Pending != "":
		s.Pendings = append(s.Pendings, c.Pending)
	}
	return s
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

// checkText checks text, the value of the input field at path field, against
// spec, whoever registers it. Blank and valid texts pass; a defect is a
// *ledger.TextError carrying what the text check reported.
func checkText(spec ledgertext.Spec, field, text string) error {
	err := spec.Check(field, text)
	e, ok := errors.AsType[*ledgertext.Error](err)
	if !ok {
		return err
	}
	return &ledger.TextError{
		Field: e.Field, Line: e.Line, Part: e.Part, Problem: textProblems[e.Problem],
		Got: e.Got, Limit: e.Limit, Element: e.Element, Escaped: e.Escaped, Message: e.Error(),
	}
}

// formError returns ledger.ErrForm wrapped with the input field and the
// problem.
func formError(field, format string, args ...any) error {
	return fmt.Errorf("%w: %s %s", ledger.ErrForm, field, fmt.Sprintf(format, args...))
}

// requireText returns ErrForm naming field when text is blank.
func requireText(field, text string) error {
	if strings.TrimSpace(text) == "" {
		return formError(field, "must not be blank")
	}
	return nil
}

// checkNotEnded returns ErrEnded when the item has ended.
func checkNotEnded(d Derivation, b *model.Book, item ids.ItemID) error {
	ended, err := d.Ended(b, item)
	if err != nil {
		return err
	}
	if ended {
		return fmt.Errorf("%w: %s", ledger.ErrEnded, item)
	}
	return nil
}

// find returns the record m holds under id, or a *ledger.NotFoundError of
// kind naming id.
func find[K ~string, V any](m map[K]V, kind ledger.RecordKind, id K) (V, error) {
	v, ok := m[id]
	if !ok {
		return v, &ledger.NotFoundError{Kind: kind, ID: string(id)}
	}
	return v, nil
}

// findEvent returns the event id of b, or a *ledger.NotFoundError when b has
// no such event or the event is deleted.
func findEvent(b *model.Book, id ids.EventID) (ledger.EventRecord, error) {
	if e, ok := eventByID(b, id); ok && e.Deleted == nil {
		return e, nil
	}
	return ledger.EventRecord{}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: string(id)}
}

func eventByID(b *model.Book, id ids.EventID) (ledger.EventRecord, bool) {
	for _, events := range b.Events {
		for _, e := range events {
			if e.ID == id {
				return e, true
			}
		}
	}
	return ledger.EventRecord{}, false
}

// checkPlanVersion returns a *ledger.NotFoundError of kind plan-version, named
// <item>/<version>, unless the item has the version and its plan-registered
// event is not deleted.
func checkPlanVersion(d Derivation, b *model.Book, item ids.ItemID, version int) error {
	_, ok, err := d.PlanVersionState(b, item, version)
	if err != nil {
		return err
	}
	if !ok {
		return &ledger.NotFoundError{Kind: ledger.RecordKindPlanVersion, ID: string(item) + "/" + strconv.Itoa(version)}
	}
	return nil
}

// newEvent returns the item's next event with payload p: its Seq is one more
// than the highest Seq of the item's events in b, deleted ones included, and
// its identifier and time come from env.
func newEvent(b *model.Book, env model.Env, item ids.ItemID, p ledger.Payload, by ledger.By) ledger.EventRecord {
	seq := 0
	for _, e := range b.Events[item] {
		seq = max(seq, e.Seq)
	}
	return ledger.EventRecord{
		ID: env.IDs.EventID(), Item: item, Seq: seq + 1, Kind: p.Kind(), Payload: p, By: by, At: env.Now,
	}
}
