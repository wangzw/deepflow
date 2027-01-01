package derive

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Value returns the value of the dependency or wait c, empty when c is
// removed. It reads the live events of c's counterpart and, for a work item
// counterpart, of its unit. It returns an error when c's kind is unknown or c
// waits for a step its counterpart does not have.
func Value(b *model.Book, c ledger.ConstraintRecord) (ledger.ConstraintValue, error) {
	if c.Removed != nil {
		return "", nil
	}
	h, err := historyOf(b, c.Key.Counterpart)
	if err != nil {
		return "", err
	}
	v, _, err := h.value(c.Key)
	return v, err
}

// history is a constraint's counterpart as its live events show it, in Seq
// order, with those of its unit when it is a work item.
type history struct {
	kind   ledger.ItemKind
	events []ledger.EventRecord
	unit   []ledger.EventRecord
}

func historyOf(b *model.Book, id ids.ItemID) (history, error) {
	if _, err := Status(b, id); err != nil {
		return history{}, err
	}
	rec := b.Items[id]
	h := history{kind: rec.Kind, events: liveEvents(b, id)}
	if rec.Kind == ledger.ItemWorkItem {
		if _, err := Status(b, rec.Parent); err != nil {
			return history{}, err
		}
		h.unit = liveEvents(b, rec.Parent)
	}
	return h, nil
}

// asOf returns the history as the events registered at or before t show it.
func (h history) asOf(t time.Time) history {
	return history{kind: h.kind, events: upTo(h.events, t), unit: upTo(h.unit, t)}
}

func upTo(events []ledger.EventRecord, t time.Time) []ledger.EventRecord {
	var kept []ledger.EventRecord
	for _, e := range events {
		if !e.At.After(t) {
			kept = append(kept, e)
		}
	}
	return kept
}

// value returns the value of the constraint with key k and, when it is met,
// the time of the event that meets it: for a dependency the latest event that
// reaches the step it waits for, for a wait the counterpart's end.
func (h history) value(k ledger.ConstraintKey) (ledger.ConstraintValue, time.Time, error) {
	last, ended := lastStatusEvent(h.events)
	switch k.Kind {
	case ledger.ConstraintWait:
		switch {
		case !ended:
			return ledger.NotMet, time.Time{}, nil
		case last.Kind == ledger.EventCancelled:
			return ledger.NeverMet, time.Time{}, nil
		}
		return ledger.Met, last.At, nil
	case ledger.ConstraintDependency:
		if !ledger.ValidUntil(h.kind, k.Until) {
			return "", time.Time{}, fmt.Errorf("derive: dependency of %q on %q waits for %q, which a %s does not reach",
				k.Waiting, k.Counterpart, k.Until, h.kind)
		}
		reach, undo := reaching(k.Until), undoing(h.kind, k.Until)
		var step ledger.EventRecord
		met := false
		for _, e := range h.events {
			switch {
			case slices.Contains(reach, e.Kind):
				step, met = e, true
			case slices.Contains(undo, e.Kind):
				met = false
			}
		}
		_, unitEnded := lastStatusEvent(h.unit)
		switch {
		case met:
			return ledger.Met, step.At, nil
		case ended || unitEnded:
			return ledger.NeverMet, time.Time{}, nil
		}
		return ledger.NotMet, time.Time{}, nil
	}
	return "", time.Time{}, fmt.Errorf("derive: constraint of %q on %q has unknown kind %q", k.Waiting, k.Counterpart, k.Kind)
}

// lastStatusEvent returns the latest status-changing event of events, in Seq
// order, and whether it ends the item.
func lastStatusEvent(events []ledger.EventRecord) (ledger.EventRecord, bool) {
	var last ledger.EventRecord
	for _, e := range events {
		if e.Kind.ChangesStatus() {
			last = e
		}
	}
	return last, statusOf(last.Kind).Ended()
}

// reaching returns the event kinds that reach step u of a counterpart.
func reaching(u ledger.Until) []ledger.EventKind {
	switch u {
	case ledger.UntilSubmitted:
		return []ledger.EventKind{ledger.EventSubmitted, ledger.EventApproved}
	case ledger.UntilBoarded:
		return []ledger.EventKind{ledger.EventBoarded, ledger.EventLanded}
	}
	return []ledger.EventKind{ledger.EventKind(u)}
}

// undoing returns the event kinds after which a reached step u of a
// counterpart of kind k no longer counts.
func undoing(k ledger.ItemKind, u ledger.Until) []ledger.EventKind {
	switch {
	case u == ledger.UntilStarted:
		return []ledger.EventKind{ledger.EventCancelled}
	case u == ledger.UntilSubmitted, u == ledger.UntilApproved:
		return []ledger.EventKind{ledger.EventReturned, ledger.EventReworked, ledger.EventCancelled}
	case u == ledger.UntilBoarded:
		return []ledger.EventKind{
			ledger.EventVoided, ledger.EventUnboarded, ledger.EventReturned, ledger.EventReworked, ledger.EventCancelled,
		}
	case u == ledger.UntilCompleted && k == ledger.ItemWorkItem:
		return []ledger.EventKind{ledger.EventStarted}
	case u == ledger.UntilCompleted && k == ledger.ItemTask:
		return []ledger.EventKind{ledger.EventReopened}
	}
	return nil
}
