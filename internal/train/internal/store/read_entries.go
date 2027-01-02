package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// EntryFilter selects boarding entries for Entries. Its conditions are ANDed;
// a nil list does not filter and an empty one matches nothing.
type EntryFilter struct {
	Projects []ids.ProjectID
	Targets  []string
	Units    []ids.ItemID
	// Seqs holds entries' sequence numbers.
	Seqs   []int64
	States []train.EntryState
	// Unfinished keeps the entries that have not ended.
	Unfinished bool
	// EndedAfter, when not zero, keeps the entries that ended after it.
	EndedAfter time.Time
	// NewestFirst returns the entries in descending sequence order.
	NewestFirst bool
	// Limit, when positive, keeps only that many entries, the first in the
	// order asked for.
	Limit int
}

// recordKey names an entry by its sequence number, or a segment by its
// number, within a project.
type recordKey struct {
	project ids.ProjectID
	number  int64
}

// Entries returns the boarding entries f selects, each with its dependencies,
// in sequence order, then project id: one statement for the entries and one
// for all their dependencies, whatever their number. A negative f.Limit is
// refused with ErrInvalid.
func (s *Store) Entries(ctx context.Context, tx *gorm.DB, f EntryFilter) ([]EntryRecord, error) {
	if f.Limit < 0 {
		return nil, fmt.Errorf("%w: EntryFilter.Limit %d is negative", ErrInvalid, f.Limit)
	}
	var entries []EntryRecord
	err := s.read(ctx, tx, "entries", func(tx *gorm.DB) error {
		var err error
		entries, err = findEntries(tx, f.query)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// findEntries reads the entries query selects, in its order, each with its
// dependencies: one statement for the entries and one for all their
// dependencies, whatever their number.
func findEntries(tx *gorm.DB, query func(*gorm.DB) *gorm.DB) ([]EntryRecord, error) {
	var rows []entryRow
	var deps []dependencyRow
	if err := query(tx).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		keys := query(tx.Model(&entryRow{})).Select("tenant_id, project_id, seq")
		if err := tx.Where("(tenant_id, project_id, entry_seq) IN (?)", keys).Order("unit_id").Find(&deps).Error; err != nil {
			return nil, err
		}
	}
	byEntry := make(map[recordKey][]train.Dependency)
	for _, d := range deps {
		k := recordKey{d.ProjectID, d.EntrySeq}
		byEntry[k] = append(byEntry[k], d.dependency())
	}
	return convertSlice(rows, func(r entryRow) EntryRecord {
		e := r.record()
		e.Dependencies = byEntry[recordKey{r.ProjectID, r.Seq}]
		return e
	}), nil
}

// where applies f's conditions, without its order and limit.
func (f EntryFilter) where(q *gorm.DB) *gorm.DB {
	q = whereIn(whereIn(whereIn(q, "project_id", f.Projects), "target", f.Targets), "unit_id", f.Units)
	q = whereIn(whereIn(q, "seq", f.Seqs), "state", f.States)
	if f.Unfinished {
		q = q.Where("ended_at IS NULL")
	}
	if !f.EndedAfter.IsZero() {
		q = q.Where("ended_at > ?", f.EndedAfter)
	}
	return q
}

func (f EntryFilter) query(q *gorm.DB) *gorm.DB {
	q = f.where(q)
	if f.NewestFirst {
		q = q.Order("seq DESC, project_id")
	} else {
		q = q.Order("seq, project_id")
	}
	if f.Limit > 0 {
		q = q.Limit(f.Limit)
	}
	return q
}
