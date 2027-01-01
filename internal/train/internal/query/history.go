package query

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// SegmentHistory returns every segment of every entry of the unit, oldest
// first, as train.Reader.SegmentHistory does.
func (q *Queries) SegmentHistory(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) ([]train.SegmentView, error) {
	var views []train.SegmentView
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		entries, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Units: []ids.ItemID{unit}})
		if err != nil {
			return err
		}
		segments, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Entries: seqs(entries)})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, entries, segments)
		if err != nil {
			return err
		}
		views = v.segmentViews(segments)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return views, nil
}

// Segments returns the segments with the given identifiers, oldest first, as
// train.Reader.Segments does.
func (q *Queries) Segments(ctx context.Context, tx *gorm.DB, project ids.ProjectID, segments []train.SegmentID) ([]train.SegmentView, error) {
	numbers, invalid := parseIDs("segment", segments, store.SegmentNumberOf)
	if invalid != nil {
		return nil, invalid
	}
	var views []train.SegmentView
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		found, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Numbers: numbers})
		if err != nil {
			return err
		}
		entrySeqs := make([]int64, 0, len(found))
		for _, g := range found {
			entrySeqs = append(entrySeqs, g.Entry)
		}
		entries, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Seqs: entrySeqs})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, entries, found)
		if err != nil {
			return err
		}
		views = v.segmentViews(found)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return views, nil
}
