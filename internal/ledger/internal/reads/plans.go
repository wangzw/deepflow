package reads

import (
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Plans returns the plan versions and submissions of the given units and
// tasks, one per identifier in the order given.
func (r *Reader) Plans(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.ItemPlans, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := make([]ledger.ItemPlans, 0, len(items))
	if len(items) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		distinct := unique(items)
		decisions, err := r.lookup.Decisions(ctx, tx, model.DecisionQuery{Items: distinct})
		if err != nil {
			return err
		}
		b, err := r.store.Load(ctx, tx, model.Scope{Items: distinct, Decisions: decisions})
		if err != nil {
			return err
		}
		if err := requireKinds(b, "Plans", items, ledger.ItemUnit, ledger.ItemTask); err != nil {
			return err
		}
		for _, id := range items {
			plans, err := derive.Plans(b, id)
			if err != nil {
				return err
			}
			out = append(out, plans)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// TaskVerdicts returns the verdicts of the given tasks, one per identifier in
// the order given.
func (r *Reader) TaskVerdicts(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]ledger.TaskVerdict, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := make([]ledger.TaskVerdict, 0, len(tasks))
	if len(tasks) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		distinct := unique(tasks)
		b, err := r.store.Load(ctx, tx, model.Scope{Items: distinct})
		if err != nil {
			return err
		}
		if err = requireKinds(b, "TaskVerdicts", tasks, ledger.ItemTask); err != nil {
			return err
		}
		children, err := r.lookup.Children(ctx, tx, distinct)
		if err != nil {
			return err
		}
		var units []ids.ItemID
		for _, task := range distinct {
			units = append(units, children[task]...)
		}
		if err := r.loadAbsent(ctx, tx, b, units); err != nil {
			return err
		}
		for _, id := range tasks {
			verdict, err := derive.Verdict(b, id)
			if err != nil {
				return err
			}
			out = append(out, verdict)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// StartableAt returns, for each given unit whose conditions to start all hold,
// the time they last came to hold; a unit whose conditions do not all hold is
// absent.
func (r *Reader) StartableAt(ctx context.Context, tx *gorm.DB, units []ids.ItemID) (map[ids.ItemID]time.Time, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	out := make(map[ids.ItemID]time.Time, len(units))
	if len(units) == 0 {
		return out, nil
	}
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		b, err := r.store.Load(ctx, tx, model.Scope{Items: unique(units)})
		if err != nil {
			return err
		}
		if err := requireKinds(b, "StartableAt", units, ledger.ItemUnit); err != nil {
			return err
		}
		var counterparts []ids.ItemID
		for _, c := range b.Constraints {
			counterparts = append(counterparts, c.Key.Counterpart)
		}
		if err := r.loadAbsent(ctx, tx, b, counterparts); err != nil {
			return err
		}
		var parents []ids.ItemID
		for _, id := range counterparts {
			if rec := b.Items[id]; rec.Kind == ledger.ItemWorkItem {
				parents = append(parents, rec.Parent)
			}
		}
		if err := r.loadAbsent(ctx, tx, b, parents); err != nil {
			return err
		}
		for _, id := range units {
			at, ok, err := derive.StartableAt(b, id)
			if err != nil {
				return err
			}
			if ok {
				out[id] = at
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// unique returns the identifiers of list once each, in ascending order.
func unique(list []ids.ItemID) []ids.ItemID {
	out := slices.Clone(list)
	slices.Sort(out)
	return slices.Compact(out)
}

// loadAbsent loads into b, in one round, the items of list that b lacks, and
// nothing when b holds them all.
func (r *Reader) loadAbsent(ctx context.Context, tx *gorm.DB, b *model.Book, list []ids.ItemID) error {
	var absent []ids.ItemID
	for _, id := range unique(list) {
		if _, held := b.Items[id]; id != "" && !held {
			absent = append(absent, id)
		}
	}
	if len(absent) == 0 {
		return nil
	}
	loaded, err := r.store.Load(ctx, tx, model.Scope{Items: absent})
	if err != nil {
		return err
	}
	merge(b, loaded)
	return nil
}

// requireKinds checks that b holds every item of list and that each is of one
// of the kinds. It returns a *ledger.NotFoundError for the first item of list
// that b lacks and, when none is lacking, an error wrapping
// ledger.ErrInvalidQuery for the first of another kind.
func requireKinds(b *model.Book, method string, list []ids.ItemID, kinds ...ledger.ItemKind) error {
	for _, id := range list {
		if _, found := b.Items[id]; !found {
			return &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(id)}
		}
	}
	for _, id := range list {
		if k := b.Items[id].Kind; !slices.Contains(kinds, k) {
			return fmt.Errorf("%w: %s takes %v, and item %s is a %s", ledger.ErrInvalidQuery, method, kinds, id, k)
		}
	}
	return nil
}
