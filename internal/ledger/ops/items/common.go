package items

import (
	"errors"
	"fmt"
	"slices"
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
	// StatusEvent returns the item's latest status-changing event that is not
	// deleted, false when it has none.
	StatusEvent(b *model.Book, item ids.ItemID) (ledger.EventRecord, bool, error)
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

// checkByForm checks the form of by: a valid registrant kind with exactly the
// field of its kind set, and a cause that is zero or has exactly the field of
// its kind set.
func checkByForm(by ledger.By) error {
	r := by.Registrant
	if !r.Kind.Valid() {
		return formError("By.Registrant.Kind", "%q is not a registrant kind", r.Kind)
	}
	if (r.Run != "") != (r.Kind == ledger.RegistrantKindRun) {
		return formError("By.Registrant.Run", "must be set exactly when the registrant kind is run")
	}
	if (r.Control != "") != (r.Kind == ledger.RegistrantKindControl) {
		return formError("By.Registrant.Control", "must be set exactly when the registrant kind is control")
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
			return formError("By.Cause."+f.name, "must be set exactly when the cause kind is %s", f.kind)
		}
	}
	return nil
}

// checkCause returns a *ledger.TargetNotFoundError when c names an event,
// decision or pending item that b does not hold. Other causes are not looked
// up.
func checkCause(b *model.Book, c ledger.Cause) error {
	switch c.Kind {
	case ledger.CauseKindEvent:
		for _, events := range b.Events {
			if slices.ContainsFunc(events, func(e ledger.EventRecord) bool { return e.ID == c.Event }) {
				return nil
			}
		}
		return targetNotFound(ledger.TargetRoleCause, ledger.RecordKindEvent, c.Event)
	case ledger.CauseKindDecision:
		if _, ok := b.Decisions[c.Decision]; !ok {
			return targetNotFound(ledger.TargetRoleCause, ledger.RecordKindDecision, c.Decision)
		}
	case ledger.CauseKindPending:
		if _, ok := b.Pendings[c.Pending]; !ok {
			return targetNotFound(ledger.TargetRoleCause, ledger.RecordKindPending, c.Pending)
		}
	}
	return nil
}

// causeScope returns the scope checkCause needs: the event, decision or
// pending item c names.
func causeScope(c ledger.Cause) model.Scope {
	switch {
	case c.Kind == ledger.CauseKindEvent && c.Event != "":
		return model.Scope{Events: []ids.EventID{c.Event}}
	case c.Kind == ledger.CauseKindDecision && c.Decision != "":
		return model.Scope{Decisions: []ids.DecisionID{c.Decision}}
	case c.Kind == ledger.CauseKindPending && c.Pending != "":
		return model.Scope{Pendings: []ids.PendingID{c.Pending}}
	}
	return model.Scope{}
}

// checkText checks text, the value of the input field at path field, against
// spec. Blank and valid texts pass; a failure is a *ledger.TextError.
func checkText(spec ledgertext.Spec, field, text string) error {
	err := spec.Check(field, text)
	if err == nil {
		return nil
	}
	if e, ok := errors.AsType[*ledgertext.Error](err); ok {
		return textError(e)
	}
	return err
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

// textError returns the ledger's form of the text check's error.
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
		return formError(field, "must not be blank")
	}
	return nil
}

func notFound[T ~string](kind ledger.RecordKind, id T) error {
	return &ledger.NotFoundError{Kind: kind, ID: string(id)}
}

func targetNotFound[T ~string](role ledger.TargetRole, kind ledger.RecordKind, id T) error {
	return &ledger.TargetNotFoundError{Role: role, Kind: kind, ID: string(id)}
}

// dependencyID names a dependency in an error:
// <waiting>/<counterpart>/<until>/<blocks>.
func dependencyID(k ledger.ConstraintKey) string {
	return strings.Join([]string{string(k.Waiting), string(k.Counterpart), string(k.Until), string(k.Blocks)}, "/")
}

// planVersionID names a plan version in an error: <item>/<version>.
func planVersionID(item ids.ItemID, version int) string {
	return string(item) + "/" + strconv.Itoa(version)
}

// nextSeq returns the Seq of the item's next event: one more than the highest
// Seq of its events in b, deleted ones included.
func nextSeq(b *model.Book, item ids.ItemID) int {
	last := 0
	for _, e := range b.Events[item] {
		last = max(last, e.Seq)
	}
	return last + 1
}

// newEvent returns the item's next event with payload p, its identifier and
// time from env.
func newEvent(b *model.Book, env model.Env, item ids.ItemID, p ledger.Payload, by ledger.By) ledger.EventRecord {
	return ledger.EventRecord{
		ID: env.IDs.EventID(), Item: item, Seq: nextSeq(b, item), Kind: p.Kind(), Payload: p, By: by, At: env.Now,
	}
}

// unionScope returns a scope naming what a or b names, each once: a's entries
// in order, then those of b that a lacks. It shares no slice with a or b.
func unionScope(a, b model.Scope) model.Scope {
	return model.Scope{
		Items:       union(a.Items, b.Items),
		Closure:     a.Closure || b.Closure,
		OpenGraph:   a.OpenGraph || b.OpenGraph,
		Events:      union(a.Events, b.Events),
		Holds:       union(a.Holds, b.Holds),
		Submissions: union(a.Submissions, b.Submissions),
		Decisions:   union(a.Decisions, b.Decisions),
		Pendings:    union(a.Pendings, b.Pendings),
		Projects:    union(a.Projects, b.Projects),
		SessionRuns: union(a.SessionRuns, b.SessionRuns),
	}
}

func union[T comparable](a, b []T) []T {
	var out []T
	for _, v := range slices.Concat(a, b) {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}
