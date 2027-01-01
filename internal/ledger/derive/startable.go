package derive

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// StartableAt returns the time from which the unit can start, false when one
// of its conditions to start does not hold. The time is the latest of those
// the Book's records give: the unit's plan events, its waits and
// start-limiting dependencies, removed ones included, with their
// counterparts' events, and its holds; after an event is deleted it is the
// time the remaining records give. It returns an error when the item is not a
// unit.
func StartableAt(b *model.Book, unit ids.ItemID) (time.Time, bool, error) {
	if _, err := Status(b, unit); err != nil {
		return time.Time{}, false, err
	}
	if k := b.Items[unit].Kind; k != ledger.ItemUnit {
		return time.Time{}, false, fmt.Errorf("derive: item %q is a %s, not a unit", unit, k)
	}
	at, ok := plansSince(liveEvents(b, unit))
	for _, c := range startConstraints(b, unit) {
		since, met, err := constraintSince(b, c)
		if err != nil {
			return time.Time{}, false, err
		}
		at, ok = later(at, since), ok && met
	}
	for _, h := range b.Holds {
		if h.Item != unit {
			continue
		}
		if h.Released == nil {
			ok = false
			continue
		}
		at = later(at, h.Released.At)
	}
	if !ok {
		return time.Time{}, false, nil
	}
	return at, true, nil
}

// plansSince returns the time from which the events have given a current plan
// version and no newer version waiting to take effect, by the version states
// of Plans: the later of the current version's activation and the time the
// newest version, when newer, became failed or invalid. It returns false
// without a current version or with a newer one pending.
func plansSince(live []ledger.EventRecord) (time.Time, bool) {
	registered := map[int]bool{}
	newest := 0
	for _, e := range live {
		if p, ok := e.Payload.(ledger.PlanRegistered); ok {
			registered[p.Version], newest = true, max(newest, p.Version)
		}
	}
	// Versions between the current and the newest became invalid when a newer
	// one was registered, before the newest could fail or be invalidated, so
	// only the newest gives a time.
	var (
		current          int
		activated, since time.Time
		failed, invalid  bool
	)
	for _, e := range live {
		settled := failed || invalid
		switch p := e.Payload.(type) {
		case ledger.PlanRegistered:
			failed = failed && p.Version != newest
		case ledger.PlanActivated:
			failed = failed && p.Version != newest
			if registered[p.Version] {
				current, activated = p.Version, e.At
			}
		case ledger.PlanFailed:
			failed = failed || p.Version == newest
		case ledger.PlanInvalidated:
			invalid = invalid || p.Version == newest
			if p.Version == current {
				current = 0
			}
		}
		if !settled && (failed || invalid) {
			since = e.At
		}
	}
	switch {
	case current == 0, current != newest && !failed && !invalid:
		return time.Time{}, false
	case current == newest:
		return activated, true
	}
	return later(activated, since), true
}

// startConstraints returns the unit's waits and start-limiting dependencies,
// removed ones included, ordered by counterpart so that the first record found
// missing does not depend on the order of Book.Constraints.
func startConstraints(b *model.Book, unit ids.ItemID) []ledger.ConstraintRecord {
	var out []ledger.ConstraintRecord
	for _, c := range b.Constraints {
		if c.Key.Waiting == unit && (c.Key.Kind == ledger.ConstraintWait || c.Key.Blocks == ledger.BlocksStart) {
			out = append(out, c)
		}
	}
	slices.SortStableFunc(out, func(x, y ledger.ConstraintRecord) int {
		return cmp.Compare(x.Key.Counterpart, y.Key.Counterpart)
	})
	return out
}

// constraintSince reports whether the constraint lets the unit start and the
// time it gives: for a live one the time of the event that meets it; for a
// removed one its removal when it was not met at that moment, from the events
// registered up to then.
func constraintSince(b *model.Book, c ledger.ConstraintRecord) (time.Time, bool, error) {
	h, err := historyOf(b, c.Key.Counterpart)
	if err != nil {
		return time.Time{}, false, err
	}
	if c.Removed != nil {
		h = h.asOf(c.Removed.At)
	}
	v, at, err := h.value(c.Key)
	switch {
	case err != nil:
		return time.Time{}, false, err
	case c.Removed == nil:
		return at, v == ledger.Met, nil
	case v == ledger.Met:
		return time.Time{}, true, nil
	}
	return c.Removed.At, true, nil
}

func later(x, y time.Time) time.Time {
	if y.After(x) {
		return y
	}
	return x
}
