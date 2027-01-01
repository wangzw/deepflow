package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// LandedFilter selects a page of a target branch's landed boarding entries
// for LandedEntries.
type LandedFilter struct {
	Project ids.ProjectID
	Target  string
	// BeforeUpdate keeps the entries recorded landed at updates of the
	// target branch's recorded tip below it.
	BeforeUpdate int64
	// Min is how many entries the page holds at least, unless fewer exist.
	Min int
}

// LandedEntry is a landed boarding entry with the tip it landed.
type LandedEntry struct {
	EntryRecord
	// LandedTip is the tip of the entry's landed segment, or the base it
	// ended as landed on when it has no landed segment.
	LandedTip train.Commit
}

// LandedEntries returns the entries f selects, each with its dependencies, in
// descending order of update, then of sequence number: the landed entries of
// f.Target recorded at the newest updates below f.BeforeUpdate, whole updates
// only, until the page holds at least f.Min. An f without a Project or Target,
// or with a Min below 1, is refused with ErrInvalid.
func (s *Store) LandedEntries(ctx context.Context, tx *gorm.DB, f LandedFilter) ([]LandedEntry, error) {
	if err := checkFields(ErrInvalid, "is missing", []fieldCheck{
		{"LandedFilter.Project", f.Project != ""},
		{"LandedFilter.Target", f.Target != ""},
	}); err != nil {
		return nil, err
	}
	if f.Min < 1 {
		return nil, fmt.Errorf("%w: LandedFilter.Min %d is below 1", ErrInvalid, f.Min)
	}
	var page []LandedEntry
	err := s.read(ctx, tx, "landed entries", func(tx *gorm.DB) error {
		landed := func(from int64) *gorm.DB {
			return tx.Model(&entryRow{}).Where("project_id = ? AND target = ? AND state = ?", f.Project, f.Target, train.EntryLanded).
				Where("landed_tip_update >= ? AND landed_tip_update < ?", from, f.BeforeUpdate)
		}
		var updates, seqs []int64
		if err := landed(1).Order("landed_tip_update DESC").Limit(f.Min).Pluck("landed_tip_update", &updates).Error; err != nil || len(updates) == 0 {
			return err
		}
		if err := landed(updates[len(updates)-1]).Pluck("seq", &seqs).Error; err != nil {
			return err
		}
		entries, err := s.Entries(ctx, tx, EntryFilter{Projects: []ids.ProjectID{f.Project}, Seqs: seqs})
		if err != nil {
			return err
		}
		segments, err := s.Segments(ctx, tx, SegmentFilter{
			Projects: []ids.ProjectID{f.Project}, Entries: seqs, States: []train.SegmentState{train.SegmentLanded},
		})
		if err != nil {
			return err
		}
		tips := make(map[int64]train.Commit, len(segments))
		for _, g := range segments {
			tips[g.Entry] = g.Tip
		}
		page = convertSlice(entries, func(e EntryRecord) LandedEntry {
			tip, ok := tips[e.Seq]
			if !ok {
				tip = e.LandAsLandedBase
			}
			return LandedEntry{EntryRecord: e, LandedTip: tip}
		})
		slices.SortFunc(page, func(a, b LandedEntry) int {
			return cmp.Or(cmp.Compare(b.LandedTipUpdate, a.LandedTipUpdate), cmp.Compare(b.Seq, a.Seq))
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return page, nil
}
