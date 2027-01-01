package query

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// BlockedActions returns the project's unfinished actions that fail
// consecutively as train.Reader.BlockedActions does: the oldest first
// failure first, and in recording order when equal.
func (q *Queries) BlockedActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]train.BlockedAction, error) {
	projects := []ids.ProjectID{project}
	actions, err := q.store.Actions(ctx, tx, store.ActionFilter{Projects: projects, Unfinished: true})
	if err != nil {
		return nil, err
	}
	actions = slices.DeleteFunc(actions, func(a store.ActionRecord) bool { return a.FirstFailedAt.IsZero() })
	if len(actions) == 0 {
		return nil, nil
	}
	slices.SortStableFunc(actions, func(a, b store.ActionRecord) int { return a.FirstFailedAt.Compare(b.FirstFailedAt) })
	seqs := make([]int64, 0, len(actions))
	for _, a := range actions {
		seqs = append(seqs, a.Entry)
	}
	entries, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Seqs: seqs})
	if err != nil {
		return nil, err
	}
	rs := newRecords(entries, nil, nil)
	views := make([]train.BlockedAction, len(actions))
	for i, a := range actions {
		views[i] = rs.blocked(a)
	}
	return views, nil
}
