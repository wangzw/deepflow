package adapters

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
	"github.com/wangzw/deepflow/internal/ledger/model"
	"github.com/wangzw/deepflow/internal/ledger/ops/items"
	"github.com/wangzw/deepflow/internal/ledger/ops/records"
)

// Rules is the derivation and the cycle check of the items and records
// writers, over package derive and the cycle check.
type Rules struct{}

var (
	_ items.Derivation   = Rules{}
	_ items.Cycles       = Rules{}
	_ records.Derivation = Rules{}
	_ records.Cycles     = Rules{}
)

// Ended reports whether the item's status is an ended one.
func (Rules) Ended(b *model.Book, item ids.ItemID) (bool, error) {
	s, err := derive.Status(b, item)
	if err != nil {
		return false, err
	}
	return s.Ended(), nil
}

// StatusEvent returns what derive.StatusEvent gives.
func (Rules) StatusEvent(b *model.Book, item ids.ItemID) (ledger.EventRecord, bool, error) {
	return derive.StatusEvent(b, item)
}

// PlanVersionState returns the state of the item's plan version, false when no
// listed version has that number.
func (Rules) PlanVersionState(b *model.Book, item ids.ItemID, version int) (ledger.PlanVersionState, bool, error) {
	plans, err := derive.Plans(b, item)
	if err != nil {
		return "", false, err
	}
	for _, v := range plans.Versions {
		if v.Version == version {
			return v.State, true, nil
		}
	}
	return "", false, nil
}

// CheckCycle returns the cycle the write would close. An item is open when b
// holds it and its status is not an ended one. The first error of
// derive.Status is returned after the check, in preference to its result.
func (Rules) CheckCycle(b *model.Book, newItems []ledger.ItemRecord, added, removed []ledger.ConstraintKey) error {
	var statusErr error
	open := func(id ids.ItemID) bool {
		if b == nil {
			return false
		}
		if _, ok := b.Items[id]; !ok {
			return false
		}
		s, err := derive.Status(b, id)
		if err != nil {
			if statusErr == nil {
				statusErr = err
			}
			return false
		}
		return !s.Ended()
	}
	err := cycle.Check(b, open, cycle.Addition{Items: newItems, Constraints: added, Removed: removed})
	if statusErr != nil {
		return statusErr
	}
	return err
}
