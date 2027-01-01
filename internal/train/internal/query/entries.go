package query

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// maxIDs is how many identifiers a lookup takes at most.
const maxIDs = 1000

// Entry returns the unit's latest entry with its segments oldest first as
// train.Reader.Entry does.
func (q *Queries) Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (train.EntryDetail, error) {
	var d train.EntryDetail
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		latest, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Units: []ids.ItemID{unit}, NewestFirst: true, Limit: 1})
		if err != nil {
			return err
		}
		if len(latest) == 0 {
			return fmt.Errorf("%w: unit %s in project %s", train.ErrUnitNotSubmitted, unit, project)
		}
		segments, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Entries: seqs(latest)})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, latest, segments)
		if err != nil {
			return err
		}
		d = train.EntryDetail{EntryView: v.entry(latest[0]), Segments: v.segmentViews(segments)}
		return nil
	})
	if err != nil {
		return train.EntryDetail{}, err
	}
	return d, nil
}

// RecentEntries returns the project's unfinished entries and each unit's
// latest entry that ended at or after endedSince as train.Reader.RecentEntries
// does. An alighted entry whose step still runs has not ended in the store.
func (q *Queries) RecentEntries(ctx context.Context, tx *gorm.DB, project ids.ProjectID, endedSince time.Time) ([]train.EntryView, error) {
	var views []train.EntryView
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		unfinished, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Unfinished: true})
		if err != nil {
			return err
		}
		f := store.EntryFilter{Projects: projects, States: []train.EntryState{train.EntryLanded, train.EntryAlighted}}
		if !endedSince.IsZero() {
			f.EndedAfter = endedSince.Add(-time.Nanosecond)
		}
		finished, err := q.store.Entries(ctx, tx, f)
		if err != nil {
			return err
		}
		latest := map[ids.ItemID]store.EntryRecord{}
		for _, e := range finished {
			if l, ok := latest[e.Unit]; !e.EndedAt.IsZero() && !e.EndedAt.Before(endedSince) && (!ok || !e.EndedAt.Before(l.EndedAt)) {
				latest[e.Unit] = e
			}
		}
		entries := slices.Clip(unfinished)
		for _, e := range latest {
			entries = append(entries, e)
		}
		slices.SortFunc(entries, func(a, b store.EntryRecord) int { return cmp.Compare(a.Seq, b.Seq) })
		segments, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Entries: seqs(unfinished), OnTrain: true})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, entries, segments)
		if err != nil {
			return err
		}
		views = v.entryViews(entries)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return views, nil
}

// EntriesByID returns the entries with the given identifiers in Seq order as
// train.Reader.EntriesByID does.
func (q *Queries) EntriesByID(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries []train.EntryID) ([]train.EntryView, error) {
	numbers, invalid := parseIDs("boarding entry", entries, store.EntrySeqOf)
	if invalid != nil {
		return nil, invalid
	}
	var views []train.EntryView
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		found, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Seqs: numbers})
		if err != nil {
			return err
		}
		segments, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Entries: seqs(found), OnTrain: true})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, found, segments)
		if err != nil {
			return err
		}
		views = v.entryViews(found)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return views, nil
}

// parseIDs returns the numbers identifiers name, in a slice that is not nil,
// or an error wrapping train.ErrInvalidRequest when there are more than
// maxIDs or parse refuses one.
func parseIDs[T ~string](what string, identifiers []T, parse func(T) (int64, bool)) ([]int64, error) {
	if len(identifiers) > maxIDs {
		return nil, fmt.Errorf("%w: %d %s identifiers, more than %d", train.ErrInvalidRequest, len(identifiers), what, maxIDs)
	}
	numbers := make([]int64, 0, len(identifiers))
	for _, id := range identifiers {
		n, ok := parse(id)
		if !ok {
			return nil, fmt.Errorf("%w: %q is not a %s identifier", train.ErrInvalidRequest, id, what)
		}
		numbers = append(numbers, n)
	}
	return numbers, nil
}
