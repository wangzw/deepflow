package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Constraints returns the dependencies and waits q selects, as model.Lookup
// states. Project matches the stored project of the waiting item.
func (s *Store) Constraints(ctx context.Context, tx *gorm.DB, q model.ConstraintQuery) ([]ledger.ConstraintRecord, error) {
	var out []ledger.ConstraintRecord
	err := s.lookup(ctx, tx, "constraints", func(tx *gorm.DB) error {
		rows, err := findRows[constraintRow](func() *gorm.DB {
			c := tx.Model(&constraintRow{})
			if q.Project != "" {
				c = c.Where("project_id = ?", q.Project)
			}
			if !q.IncludeRemoved {
				c = c.Where("removed_at IS NULL")
			}
			return c
		}, in("waiting_id", q.Waiting), in("counterpart_id", q.Counterparts))
		for _, r := range rows {
			out = append(out, r.record())
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// waiterRow is the waiting item of a live constraint on a work item, with the
// unit of that work item.
type waiterRow struct {
	WaitingID ids.ItemID
	UnitID    ids.ItemID
}

// Waiters returns the waiting items of the live constraints on each given item
// or on its work items, as model.Lookup states, in two statements for each
// group of items.
func (s *Store) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	out := map[ids.ItemID][]ids.ItemID{}
	err := s.lookup(ctx, tx, "waiters", func(tx *gorm.DB) error {
		return inGroups(distinct(items), func(group []string) error {
			// One statement joining both sides by OR makes SQLite search every
			// constraint of the tenant instead of ledger_constraints_counterpart.
			var direct []constraintRow
			err := tx.Select("waiting_id", "counterpart_id").Where("removed_at IS NULL AND counterpart_id IN ?", group).
				Find(&direct).Error
			if err != nil {
				return fmt.Errorf("read the waiters: %w", err)
			}
			for _, r := range direct {
				out[r.CounterpartID] = append(out[r.CounterpartID], r.WaitingID)
			}
			workItems := tx.Model(&itemRow{}).Select("id").Where("kind = ? AND parent_id IN ?", ledger.ItemWorkItem, group)
			unit := tx.Model(&itemRow{}).Select("parent_id").Where("ledger_items.id = ledger_constraints.counterpart_id")
			var onWorkItems []waiterRow
			err = tx.Model(&constraintRow{}).Select("waiting_id, (?) AS unit_id", unit).
				Where("removed_at IS NULL AND counterpart_id IN (?)", workItems).Find(&onWorkItems).Error
			if err != nil {
				return fmt.Errorf("read the waiters on work items: %w", err)
			}
			for _, r := range onWorkItems {
				out[r.UnitID] = append(out[r.UnitID], r.WaitingID)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	for item, waiting := range out {
		slices.Sort(waiting)
		out[item] = slices.Compact(waiting)
	}
	return out, nil
}

// Holds returns the holds q selects, as model.Lookup states. Project matches
// the stored project of the held item.
func (s *Store) Holds(ctx context.Context, tx *gorm.DB, q model.HoldQuery) ([]ledger.HoldRecord, error) {
	var out []ledger.HoldRecord
	err := s.lookup(ctx, tx, "holds", func(tx *gorm.DB) error {
		rows, err := findRows[holdRow](func() *gorm.DB {
			c := tx.Model(&holdRow{})
			if q.Project != "" {
				c = c.Where("project_id = ?", q.Project)
			}
			if !q.IncludeReleased {
				c = c.Where("released_at IS NULL")
			}
			return c
		}, in("item_id", q.Items))
		for _, r := range rows {
			out = append(out, r.record())
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// HoldsNaming returns the unreleased holds naming each given item, in
// ascending order of identifier, as model.Lookup states.
func (s *Store) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
	out := map[ids.ItemID][]ledger.HoldRecord{}
	err := s.lookup(ctx, tx, "holds naming", func(tx *gorm.DB) error {
		// The terms repeat the WHERE of ledger_holds_counterpart, which SQLite
		// uses only then.
		rows, err := selectIn[holdRow](tx, "counterpart_id", distinct(items), func(q *gorm.DB) *gorm.DB {
			return q.Where("counterpart_id <> '' AND released_at IS NULL")
		})
		for _, r := range rows {
			out[r.CounterpartID] = append(out[r.CounterpartID], r.record())
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, list := range out {
		slices.SortFunc(list, func(a, b ledger.HoldRecord) int { return cmp.Compare(a.ID, b.ID) })
	}
	return out, nil
}
