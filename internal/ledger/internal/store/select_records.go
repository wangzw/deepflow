package store

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Decisions returns the identifiers of the decisions q selects, as
// model.Lookup states. Project matches the decision's stored project.
func (s *Store) Decisions(ctx context.Context, tx *gorm.DB, q model.DecisionQuery) ([]ids.DecisionID, error) {
	var out []ids.DecisionID
	err := s.lookup(ctx, tx, "decisions", func(tx *gorm.DB) error {
		query := func() *gorm.DB {
			c := tx.Model(&decisionRow{})
			if q.Project != "" {
				c = c.Where("project_id = ?", q.Project)
			}
			if q.Source != "" {
				c = c.Where("source = ?", q.Source)
			}
			// The term repeats the WHERE of ledger_decisions_item, which SQLite
			// uses only then.
			if len(q.Items) > 0 {
				c = c.Where("item_id <> ''")
			}
			return c
		}
		var err error
		out, err = pluckIDs[ids.DecisionID](query, in("id", q.IDs), in("item_id", q.Items))
		return err
	})
	return out, err
}

// Pendings returns the identifiers of the pending items q selects, as
// model.Lookup states. Project matches the stored project of the subject.
func (s *Store) Pendings(ctx context.Context, tx *gorm.DB, q model.PendingQuery) ([]ids.PendingID, error) {
	var out []ids.PendingID
	err := s.lookup(ctx, tx, "pendings", func(tx *gorm.DB) error {
		query := func() *gorm.DB {
			c := tx.Model(&pendingRow{})
			// The terms on item_id, answered_at and withdrawn_at are written
			// as the WHERE of ledger_pendings_item and ledger_pendings_open,
			// which SQLite uses only then.
			if q.Item != "" {
				c = c.Where("item_id <> '' AND item_id = ?", q.Item)
			}
			if q.Project != "" {
				c = c.Where("project_id = ?", q.Project)
			}
			if q.Answered != nil {
				c = c.Where(nullTerm("answered_at", !*q.Answered))
			}
			if q.Withdrawn != nil {
				c = c.Where(nullTerm("withdrawn_at", !*q.Withdrawn))
			}
			return c
		}
		var err error
		out, err = pluckIDs[ids.PendingID](query, in("id", q.IDs))
		return err
	})
	return out, err
}

// nullTerm is the condition that column is NULL, or that it is not.
func nullTerm(column string, null bool) string {
	if null {
		return column + " IS NULL"
	}
	return column + " IS NOT NULL"
}
