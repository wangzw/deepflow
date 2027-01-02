package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// ActionFilter selects action records for Actions. Its conditions are ANDed;
// a nil list does not filter and an empty one matches nothing.
type ActionFilter struct {
	Projects []ids.ProjectID
	Keys     []ids.IdempotencyKey
	Kinds    []train.ActionKind
	// Entries holds the sequence numbers of the actions' boarding entries.
	Entries []int64
	// Unfinished keeps the actions that have not finished.
	Unfinished bool
	// DueBy, when not zero, keeps the unfinished actions due by then: those
	// without a next try time and those whose next try is not after DueBy.
	DueBy time.Time
	// Blocked keeps the actions that carry a blocked class.
	Blocked bool
	// After, when not zero, keeps the actions whose Seq is greater.
	After int64
	// Limit, when positive, keeps only that many actions, the first in Seq
	// order.
	Limit int
}

// Actions returns the action records f selects, in Seq order, then project
// id. A negative f.Limit is refused with ErrInvalid.
func (s *Store) Actions(ctx context.Context, tx *gorm.DB, f ActionFilter) ([]ActionRecord, error) {
	if f.Limit < 0 {
		return nil, fmt.Errorf("%w: ActionFilter.Limit %d is negative", ErrInvalid, f.Limit)
	}
	return readRecords(ctx, s, tx, "actions", func(q *gorm.DB) *gorm.DB {
		q = f.where(q)
		if f.Limit > 0 {
			q = q.Limit(f.Limit)
		}
		return q.Order("seq, project_id")
	}, actionRow.record)
}

// where applies f's conditions, without its order and limit.
func (f ActionFilter) where(q *gorm.DB) *gorm.DB {
	q = whereIn(whereIn(whereIn(q, "project_id", f.Projects), `"key"`, f.Keys), "kind", f.Kinds)
	q = whereIn(q, "entry_seq", f.Entries)
	if f.Unfinished {
		q = q.Where("finished_at IS NULL")
	}
	if !f.DueBy.IsZero() {
		q = q.Where("finished_at IS NULL AND (next_try_at IS NULL OR next_try_at <= ?)", f.DueBy)
	}
	if f.Blocked {
		q = q.Where("blocked_class <> ''")
	}
	if f.After != 0 {
		q = q.Where("seq > ?", f.After)
	}
	return q
}
