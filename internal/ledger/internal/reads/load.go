package reads

import (
	"context"
	"maps"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// newBook returns an empty Book with its maps made.
func newBook() *model.Book {
	return &model.Book{
		Items:        map[ids.ItemID]ledger.ItemRecord{},
		Events:       map[ids.ItemID][]ledger.EventRecord{},
		Holds:        map[ids.HoldID]ledger.HoldRecord{},
		PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
		Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
		Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
		Pendings:     map[ids.PendingID]ledger.PendingRecord{},
		Projects:     map[ids.ProjectID]bool{},
	}
}

// merge adds the records of src to dst. A Book loaded by Scope.Items holds
// every constraint waiting from each item it holds, so a constraint of src
// whose waiting item dst already holds is already in dst and is skipped.
func merge(dst, src *model.Book) {
	for _, c := range src.Constraints {
		if _, held := dst.Items[c.Key.Waiting]; !held {
			dst.Constraints = append(dst.Constraints, c)
		}
	}
	maps.Copy(dst.Items, src.Items)
	maps.Copy(dst.Events, src.Events)
	maps.Copy(dst.Holds, src.Holds)
	maps.Copy(dst.PlanVersions, src.PlanVersions)
	maps.Copy(dst.Submissions, src.Submissions)
	maps.Copy(dst.Decisions, src.Decisions)
	maps.Copy(dst.Pendings, src.Pendings)
	maps.Copy(dst.Projects, src.Projects)
}

// loadItems loads into b the given items that b lacks and then, round by
// round, the parent of each item loaded in the round before while b lacks it:
// the unit and task of a work item, the task of a unit. An item or parent that
// does not exist stays absent and is asked for once.
func (r *Reader) loadItems(ctx context.Context, tx *gorm.DB, b *model.Book, items []ids.ItemID) error {
	asked := map[ids.ItemID]bool{}
	next := func(candidates []ids.ItemID) []ids.ItemID {
		var out []ids.ItemID
		for _, id := range candidates {
			if _, held := b.Items[id]; id != "" && !held && !asked[id] {
				asked[id] = true
				out = append(out, id)
			}
		}
		return out
	}
	for round := next(items); len(round) > 0; {
		loaded, err := r.store.Load(ctx, tx, model.Scope{Items: round})
		if err != nil {
			return err
		}
		merge(b, loaded)
		parents := make([]ids.ItemID, 0, len(round))
		for _, id := range round {
			parents = append(parents, b.Items[id].Parent)
		}
		round = next(parents)
	}
	return nil
}

// checkItems returns a *ledger.NotFoundError naming the first of items, in the
// order given, that does not exist, and nil when all exist.
func (r *Reader) checkItems(ctx context.Context, tx *gorm.DB, items []ids.ItemID) error {
	if len(items) == 0 {
		return nil
	}
	existing, err := r.lookup.Items(ctx, tx, model.ItemQuery{IDs: items})
	if err != nil {
		return err
	}
	for _, id := range items {
		if _, found := slices.BinarySearch(existing, id); !found {
			return &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(id)}
		}
	}
	return nil
}
