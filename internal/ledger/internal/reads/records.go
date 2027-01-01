package reads

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Decisions returns a page of the decisions f selects, in ascending order of
// identifier, with their corrections. Total counts every decision selected.
func (r *Reader) Decisions(ctx context.Context, tx *gorm.DB, f ledger.DecisionFilter) (ledger.DecisionPage, error) {
	if err := requireTenant(ctx); err != nil {
		return ledger.DecisionPage{}, err
	}
	req, reqErr := newPageRequest[ids.DecisionID]("Decisions", f.Cursor, f.Limit)
	if reqErr != nil {
		return ledger.DecisionPage{}, reqErr
	}
	q := model.DecisionQuery{IDs: f.IDs, Project: f.Project, Source: f.Source}
	if f.Item != "" {
		q.Items = []ids.ItemID{f.Item}
	}
	out := ledger.DecisionPage{Decisions: []ledger.DecisionRecord{}}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		selected, err := r.lookup.Decisions(ctx, tx, q)
		if err != nil {
			return err
		}
		p := req.slice(selected)
		out.Total, out.Next = p.Total, p.Next
		if len(p.IDs) == 0 {
			return nil
		}
		b, err := r.store.Load(ctx, tx, model.Scope{Decisions: p.IDs})
		if err != nil {
			return err
		}
		for _, id := range p.IDs {
			if d, ok := b.Decisions[id]; ok {
				out.Decisions = append(out.Decisions, d)
			}
		}
		return nil
	})
	if err != nil {
		return ledger.DecisionPage{}, err
	}
	return out, nil
}

// Pendings returns a page of the pending items f selects, in ascending order
// of identifier, with their notes, answer and withdrawal. Total counts every
// pending item selected.
func (r *Reader) Pendings(ctx context.Context, tx *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
	if err := requireTenant(ctx); err != nil {
		return ledger.PendingPage{}, err
	}
	req, reqErr := newPageRequest[ids.PendingID]("Pendings", f.Cursor, f.Limit)
	if reqErr != nil {
		return ledger.PendingPage{}, reqErr
	}
	q := model.PendingQuery{
		IDs: f.IDs, Item: f.Item, Project: f.Project, Answered: f.Answered, Withdrawn: f.Withdrawn,
	}
	out := ledger.PendingPage{Pendings: []ledger.PendingRecord{}}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		selected, err := r.lookup.Pendings(ctx, tx, q)
		if err != nil {
			return err
		}
		p := req.slice(selected)
		out.Total, out.Next = p.Total, p.Next
		if len(p.IDs) == 0 {
			return nil
		}
		b, err := r.store.Load(ctx, tx, model.Scope{Pendings: p.IDs})
		if err != nil {
			return err
		}
		for _, id := range p.IDs {
			if rec, ok := b.Pendings[id]; ok {
				out.Pendings = append(out.Pendings, rec)
			}
		}
		return nil
	})
	if err != nil {
		return ledger.PendingPage{}, err
	}
	return out, nil
}

// Events returns every event of the given items, grouped by item in the order
// given, a repeated item repeating its group, and by Seq within a group. The
// events are as Load gives them, deleted ones and corrections included.
func (r *Reader) Events(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.EventRecord, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := []ledger.EventRecord{}
	if len(items) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		if err := r.checkItems(ctx, tx, items); err != nil {
			return err
		}
		b, err := r.store.Load(ctx, tx, model.Scope{Items: unique(items)})
		if err != nil {
			return err
		}
		for _, id := range items {
			group := slices.Clone(b.Events[id])
			slices.SortStableFunc(group, func(a, b ledger.EventRecord) int { return cmp.Compare(a.Seq, b.Seq) })
			out = append(out, group...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Event returns the event with the given identifier as Events gives it:
// deleted events and corrections included, CauseDeleted filled. An identifier
// that names no event fails with *ledger.NotFoundError of kind
// ledger.RecordKindEvent.
func (r *Reader) Event(ctx context.Context, tx *gorm.DB, id ids.EventID) (ledger.EventRecord, error) {
	if err := requireTenant(ctx); err != nil {
		return ledger.EventRecord{}, err
	}
	var out ledger.EventRecord
	found := false
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		b, err := r.store.Load(ctx, tx, model.Scope{Events: []ids.EventID{id}})
		if err != nil {
			return err
		}
		for _, group := range b.Events {
			if i := slices.IndexFunc(group, func(e ledger.EventRecord) bool { return e.ID == id }); i >= 0 {
				out, found = group[i], true
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return ledger.EventRecord{}, err
	}
	if !found {
		return ledger.EventRecord{}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: string(id)}
	}
	return out, nil
}
