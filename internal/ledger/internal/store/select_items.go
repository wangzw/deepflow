package store

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Items returns the identifiers of the items q selects, as model.Lookup
// states.
func (s *Store) Items(ctx context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	var out []ids.ItemID
	err := s.lookup(ctx, tx, "items", func(tx *gorm.DB) error {
		query := func() *gorm.DB {
			c := tx.Model(&itemRow{})
			if q.Project != "" {
				c = c.Where("project_id = ?", q.Project)
			}
			if len(q.Kinds) > 0 {
				c = c.Where("kind IN ?", q.Kinds)
			}
			if q.Parent != "" {
				c = c.Where("parent_id = ?", q.Parent)
			}
			// An origin condition repeats the WHERE of its partial index, which
			// SQLite uses only then.
			if q.Requirement != "" {
				c = c.Where("origin_requirement <> '' AND origin_requirement = ?", q.Requirement)
			}
			if q.Report != "" {
				c = c.Where("origin_report <> '' AND origin_report = ?", q.Report)
			}
			if len(q.LatestStateKinds) > 0 {
				c = c.Where("(?) IN ?", latestStateKind(tx), q.LatestStateKinds)
			}
			return c
		}
		var err error
		out, err = pluckIDs[ids.ItemID](query, in("id", q.IDs))
		return err
	})
	return out, err
}

// latestStateKind selects the kind of the latest state-changing event not
// deleted of the row of ledger_items the enclosing statement reads, with the
// terms of ledger_events_state.
func latestStateKind(tx *gorm.DB) *gorm.DB {
	return tx.Model(&eventRow{}).Select("kind").Where("deleted_at IS NULL").Where(stateKindCondition).
		Where("item_id = ledger_items.id").Order("seq DESC").Limit(1)
}

// Children returns the children of each given parent that has any, in
// ascending order, as model.Lookup states. The empty identifier has none.
func (s *Store) Children(ctx context.Context, tx *gorm.DB, parents []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	out := map[ids.ItemID][]ids.ItemID{}
	err := s.lookup(ctx, tx, "children", func(tx *gorm.DB) error {
		rows, err := selectIn[itemRow](tx, "parent_id", distinct(parents), func(q *gorm.DB) *gorm.DB {
			return q.Select("id", "parent_id").Where("parent_id <> ''")
		})
		for _, r := range rows {
			out[r.ParentID] = append(out[r.ParentID], r.ID)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, list := range out {
		slices.Sort(list)
	}
	return out, nil
}
