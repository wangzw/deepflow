package reads

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Constraints returns the dependencies and waits f selects with their values,
// in the order of ledger.Reader.Constraints. Two Load rounds at most, one
// Lookup call: the first loads the counterparts and, for OpenWaiting, the
// waiting items, the second the units of counterparts that are work items.
func (r *Reader) Constraints(ctx context.Context, tx *gorm.DB, f ledger.ConstraintFilter) ([]ledger.Constraint, error) {
	out := []ledger.Constraint{}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		records, err := r.lookup.Constraints(ctx, tx, model.ConstraintQuery{
			Waiting: f.Waiting, Counterparts: f.Counterparts, Project: f.Project, IncludeRemoved: f.IncludeRemoved,
		})
		if err != nil {
			return err
		}
		b := newBook()
		var first []ids.ItemID
		for _, c := range records {
			if f.OpenWaiting {
				first = append(first, c.Key.Waiting)
			}
			if c.Removed == nil {
				first = append(first, c.Key.Counterpart)
			}
		}
		if err := r.loadAbsent(ctx, tx, b, first); err != nil {
			return err
		}
		var units []ids.ItemID
		for _, c := range records {
			if rec := b.Items[c.Key.Counterpart]; c.Removed == nil && rec.Kind == ledger.ItemWorkItem {
				units = append(units, rec.Parent)
			}
		}
		if err := r.loadAbsent(ctx, tx, b, units); err != nil {
			return err
		}
		for _, c := range records {
			if f.OpenWaiting {
				status, err := derive.Status(b, c.Key.Waiting)
				if err != nil {
					return err
				}
				if status.Ended() {
					continue
				}
			}
			value, err := derive.Value(b, c)
			if err != nil {
				return err
			}
			out = append(out, ledger.Constraint{ConstraintRecord: c, Value: value})
		}
		slices.SortStableFunc(out, compareConstraints)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// compareConstraints follows the documented order and then compares every
// other field of the record, so records it ties are equal and the result does
// not depend on the order the port returned them in.
func compareConstraints(a, b ledger.Constraint) int {
	liveA, removalA := removal(a)
	liveB, removalB := removal(b)
	return cmp.Or(
		cmp.Compare(a.Key.Waiting, b.Key.Waiting), cmp.Compare(a.Key.Counterpart, b.Key.Counterpart),
		cmp.Compare(a.Key.Kind, b.Key.Kind), cmp.Compare(a.Key.Until, b.Key.Until),
		cmp.Compare(a.Key.Blocks, b.Key.Blocks), a.RegisteredAt.Compare(b.RegisteredAt),
		cmp.Compare(liveA, liveB), removalA.At.Compare(removalB.At), cmp.Compare(a.Reason, b.Reason),
		compareRegistrants(a.RegisteredBy, b.RegisteredBy), compareRegistrants(removalA.By, removalB.By),
		cmp.Compare(removalA.Reason, removalB.Reason),
	)
}

// removal returns 0 and the removal of a removed or cancelled constraint, 1
// and the zero Removal of a live one.
func removal(c ledger.Constraint) (int, ledger.Removal) {
	if c.Removed == nil {
		return 1, ledger.Removal{}
	}
	return 0, *c.Removed
}

func compareRegistrants(a, b ledger.Registrant) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Run, b.Run), cmp.Compare(a.Control, b.Control))
}

// Waiters returns, for each given item, the items waiting on it or on one of
// its work items, in ascending order.
func (r *Reader) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	return byItem(ctx, r, tx, items, r.lookup.Waiters, func(a, b ids.ItemID) int { return cmp.Compare(a, b) })
}

// HoldsNaming returns, for each given item, the holds not released that name
// it as their counterpart, in ascending order of identifier.
func (r *Reader) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
	return byItem(ctx, r, tx, items, r.lookup.HoldsNaming, func(a, b ledger.HoldRecord) int { return cmp.Compare(a.ID, b.ID) })
}

// byItem checks that every item exists, asks the port for the lists of the
// distinct items and returns them sorted by order, omitting an item with none.
func byItem[V any](
	ctx context.Context, r *Reader, tx *gorm.DB, items []ids.ItemID,
	port func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID][]V, error), order func(a, b V) int,
) (map[ids.ItemID][]V, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := make(map[ids.ItemID][]V, len(items))
	if len(items) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		if err := r.checkItems(ctx, tx, items); err != nil {
			return err
		}
		distinct := unique(items)
		got, err := port(ctx, tx, distinct)
		if err != nil {
			return err
		}
		for _, id := range distinct {
			if list := got[id]; len(list) > 0 {
				out[id] = slices.SortedStableFunc(slices.Values(list), order)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Holds returns the holds f selects in ascending order of identifier.
func (r *Reader) Holds(ctx context.Context, tx *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error) {
	out := []ledger.HoldRecord{}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		holds, err := r.lookup.Holds(ctx, tx, model.HoldQuery{
			Items: f.Items, Project: f.Project, IncludeReleased: f.IncludeReleased,
		})
		if err != nil {
			return err
		}
		out = append(out, holds...)
		slices.SortFunc(out, func(a, b ledger.HoldRecord) int { return cmp.Compare(a.ID, b.ID) })
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
