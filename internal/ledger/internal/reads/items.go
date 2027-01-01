package reads

import (
	"context"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// listChunk is the number of candidates ListItems loads and derives in one
// round when a filter depends on derived values.
const listChunk = 500

// stateKinds lists, for each status, the events that can be the latest
// status-changing event of an item in that status.
var stateKinds = map[ledger.Status][]ledger.EventKind{
	ledger.StatusRegistered: {ledger.EventCreated, ledger.EventReopened},
	ledger.StatusStarted:    {ledger.EventStarted},
	ledger.StatusLanded:     {ledger.EventLanded},
	ledger.StatusCompleted:  {ledger.EventCompleted},
	ledger.StatusCancelled:  {ledger.EventCancelled},
}

// Items returns the given items with their derived values, one per identifier
// in the order given.
func (r *Reader) Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.Item, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := make([]ledger.Item, 0, len(items))
	if len(items) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		if err := r.checkItems(ctx, tx, items); err != nil {
			return err
		}
		b := newBook()
		if err := r.loadItems(ctx, tx, b, items); err != nil {
			return err
		}
		for _, id := range items {
			view, err := derive.ItemView(b, id)
			if err != nil {
				return err
			}
			out = append(out, view)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// derivedFilter is the part of an ItemFilter that only derived values decide:
// the status and the time the item entered it.
type derivedFilter struct {
	statuses []ledger.Status
	ended    *bool
	from, to time.Time
}

func newDerivedFilter(f ledger.ItemFilter) derivedFilter {
	return derivedFilter{statuses: f.Statuses, ended: f.Ended, from: f.EndedFrom, to: f.EndedTo}
}

// active reports whether the filter asks anything of derived values.
func (d derivedFilter) active() bool {
	return len(d.statuses) > 0 || d.ended != nil || !d.from.IsZero() || !d.to.IsZero()
}

// statusOK reports whether an item in status s may be selected, whatever time
// it entered s. A bound on the time selects ended items only.
func (d derivedFilter) statusOK(s ledger.Status) bool {
	if len(d.statuses) > 0 && !slices.Contains(d.statuses, s) {
		return false
	}
	if d.ended != nil && *d.ended != s.Ended() {
		return false
	}
	return s.Ended() || d.from.IsZero() && d.to.IsZero()
}

// keep reports whether the item satisfies the filter.
func (d derivedFilter) keep(it ledger.Item) bool {
	return d.statusOK(it.Status) && (d.from.IsZero() || !it.StatusSince.Before(d.from)) &&
		(d.to.IsZero() || it.StatusSince.Before(d.to))
}

// stateKinds returns the events that can be the latest status-changing event
// of an item the filter selects, empty when every status is allowed and
// nothing is narrowed. The kinds only narrow the candidates: keep decides.
func (d derivedFilter) stateKinds() []ledger.EventKind {
	var kinds []ledger.EventKind
	all := true
	for s, k := range stateKinds {
		if d.statusOK(s) {
			kinds = append(kinds, k...)
		} else {
			all = false
		}
	}
	if all {
		return nil
	}
	slices.Sort(kinds)
	return kinds
}

// ListItems returns a page of the items f selects, in ascending order of
// identifier, with the derived values of each.
func (r *Reader) ListItems(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
	if err := requireTenant(ctx); err != nil {
		return ledger.ItemPage{}, err
	}
	req, reqErr := newPageRequest[ids.ItemID]("ListItems", f.Cursor, f.Limit)
	if reqErr != nil {
		return ledger.ItemPage{}, reqErr
	}
	d := newDerivedFilter(f)
	var out ledger.ItemPage
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		q := model.ItemQuery{
			Project: f.Project, Kinds: f.Kinds, Parent: f.Parent, Requirement: f.Requirement, Report: f.Report,
		}
		if d.active() {
			q.LatestStateKinds = d.stateKinds()
		}
		candidates, err := r.lookup.Items(ctx, tx, q)
		if err != nil {
			return err
		}
		if d.active() {
			out, err = r.listDerived(ctx, tx, req, d, candidates)
		} else {
			out, err = r.listPage(ctx, tx, req.slice(candidates))
		}
		return err
	})
	if err != nil {
		return ledger.ItemPage{}, err
	}
	return out, nil
}

// listPage derives the items of p, which no derived value selected.
func (r *Reader) listPage(ctx context.Context, tx *gorm.DB, p page[ids.ItemID]) (ledger.ItemPage, error) {
	b := newBook()
	if err := r.loadItems(ctx, tx, b, p.IDs); err != nil {
		return ledger.ItemPage{}, err
	}
	out := ledger.ItemPage{Items: make([]ledger.Item, 0, len(p.IDs)), Total: p.Total, Next: p.Next}
	for _, id := range p.IDs {
		view, err := derive.ItemView(b, id)
		if err != nil {
			return ledger.ItemPage{}, err
		}
		out.Items = append(out.Items, view)
	}
	return out, nil
}

// listDerived derives every candidate, in chunks, keeps those d selects and
// returns the page req asks for of them; the total counts all that are kept.
func (r *Reader) listDerived(
	ctx context.Context, tx *gorm.DB, req pageRequest[ids.ItemID], d derivedFilter, candidates []ids.ItemID,
) (ledger.ItemPage, error) {
	out := ledger.ItemPage{Items: []ledger.Item{}}
	more := false
	for chunk := range slices.Chunk(candidates, listChunk) {
		b := newBook()
		if err := r.loadItems(ctx, tx, b, chunk); err != nil {
			return ledger.ItemPage{}, err
		}
		for _, id := range chunk {
			view, err := derive.ItemView(b, id)
			if err != nil {
				return ledger.ItemPage{}, err
			}
			if !d.keep(view) {
				continue
			}
			out.Total++
			switch {
			case id <= req.after:
			case len(out.Items) < req.limit:
				out.Items = append(out.Items, view)
			default:
				more = true
			}
		}
	}
	if more {
		out.Next = encodeCursor(req.method, out.Items[len(out.Items)-1].ID)
	}
	return out, nil
}
