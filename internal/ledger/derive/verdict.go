package derive

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Verdict returns what the task's events say about its end. A unit created at
// the same instant as a no-more-units declaration or a passed verification
// counts as created after it, so the declaration or the verification loses
// force.
func Verdict(b *model.Book, task ids.ItemID) (ledger.TaskVerdict, error) {
	if _, err := record(b, task); err != nil {
		return ledger.TaskVerdict{}, err
	}
	var declared, verified *ledger.EventRecord
	for _, e := range liveEvents(b, task) {
		switch e.Kind {
		case ledger.EventReopened:
			declared, verified = nil, nil
		case ledger.EventNoMoreUnits:
			declared = &e
		case ledger.EventVerificationPassed, ledger.EventVerificationFailed:
			verified = &e
		}
	}
	units := unitsOf(b, task)
	unitSince := func(e *ledger.EventRecord) bool {
		return slices.ContainsFunc(units, func(u ids.ItemID) bool { return !b.Items[u].CreatedAt.Before(e.At) })
	}
	verdict := ledger.TaskVerdict{Task: task, NoMoreUnits: declared != nil && !unitSince(declared)}
	if verified != nil {
		passed := verified.Kind == ledger.EventVerificationPassed
		if !passed || !unitSince(verified) {
			verdict.Verification = &passed
		}
	}
	var err error
	if verdict.UnitsEnded, err = unitsEnded(b, units); err != nil {
		return ledger.TaskVerdict{}, err
	}
	return verdict, nil
}

func unitsOf(b *model.Book, task ids.ItemID) []ids.ItemID {
	var units []ids.ItemID
	for id, rec := range b.Items {
		if rec.Kind == ledger.ItemUnit && rec.Parent == task {
			units = append(units, id)
		}
	}
	slices.Sort(units)
	return units
}

// unitsEnded reports whether there is a unit and every unit ended. It reads
// every unit, so a Book lacking one's events gives ErrIncomplete.
func unitsEnded(b *model.Book, units []ids.ItemID) (bool, error) {
	ended := len(units) > 0
	for _, u := range units {
		s, err := Status(b, u)
		if err != nil {
			return false, err
		}
		ended = ended && s.Ended()
	}
	return ended, nil
}
