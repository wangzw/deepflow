package assembly

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

const (
	itemPageLimit  = 1000
	plansChunkSize = 200
)

var _ port.Items = (*itemsAdapter)(nil)

// itemsAdapter reads tasks and units from the ledger.
type itemsAdapter struct{ src ledger.Reader }

func newItems(src ledger.Reader) *itemsAdapter { return &itemsAdapter{src: src} }

func (a *itemsAdapter) Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (tally.ItemFact, error) {
	got, err := a.src.Items(ctx, tx, []ids.ItemID{id})
	if errors.Is(err, ledger.ErrNotFound) {
		return tally.ItemFact{}, fmt.Errorf("item %s: %w", id, port.ErrNotFound)
	}
	if err != nil {
		return tally.ItemFact{}, fmt.Errorf("stats: read item %s: %w", id, err)
	}
	if len(got) != 1 || (got[0].Kind != ledger.ItemTask && got[0].Kind != ledger.ItemUnit) {
		return tally.ItemFact{}, fmt.Errorf("item %s is not a task or unit: %w", id, port.ErrNotFound)
	}
	facts := []tally.ItemFact{itemFact(got[0])}
	if err := a.fillRejections(ctx, tx, facts); err != nil {
		return tally.ItemFact{}, err
	}
	return facts[0], nil
}

func (a *itemsAdapter) ProjectItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]tally.ItemFact, error) {
	return a.list(ctx, tx, ledger.ItemFilter{Project: project, Kinds: []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit}})
}

func (a *itemsAdapter) UnitsOf(ctx context.Context, tx *gorm.DB, task ids.ItemID) ([]tally.ItemFact, error) {
	return a.list(ctx, tx, ledger.ItemFilter{Parent: task, Kinds: []ledger.ItemKind{ledger.ItemUnit}})
}

func (a *itemsAdapter) list(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) ([]tally.ItemFact, error) {
	f.Limit = itemPageLimit
	var facts []tally.ItemFact
	for {
		page, err := a.src.ListItems(ctx, tx, f)
		if err != nil {
			return nil, fmt.Errorf("stats: list items: %w", err)
		}
		for _, it := range page.Items {
			facts = append(facts, itemFact(it))
		}
		if page.Next == "" {
			break
		}
		f.Cursor = page.Next
	}
	if err := a.fillRejections(ctx, tx, facts); err != nil {
		return nil, err
	}
	return facts, nil
}

func (a *itemsAdapter) fillRejections(ctx context.Context, tx *gorm.DB, facts []tally.ItemFact) error {
	var units []ids.ItemID
	at := map[ids.ItemID]int{}
	for i, f := range facts {
		if f.Kind == tally.ItemUnit {
			units = append(units, f.ID)
			at[f.ID] = i
		}
	}
	for start := 0; start < len(units); start += plansChunkSize {
		chunk := units[start:min(start+plansChunkSize, len(units))]
		plans, err := a.src.Plans(ctx, tx, chunk)
		if err != nil {
			return fmt.Errorf("stats: read plans of %d units: %w", len(chunk), err)
		}
		for _, p := range plans {
			if i, ok := at[p.Item]; ok {
				facts[i].Rejections = p.ReviewReturns
			}
		}
	}
	return nil
}

func itemFact(it ledger.Item) tally.ItemFact {
	f := tally.ItemFact{
		ID:      it.ID,
		Kind:    tally.ItemKind(it.Kind),
		Project: it.Project,
		Title:   it.Title,
		Status:  string(it.Status),
	}
	if it.Kind == ledger.ItemUnit {
		f.Task = it.Task
	}
	if it.Status.Ended() {
		f.EndedAt = it.StatusSince
	}
	if tf := it.ItemRecord.Task; tf != nil && it.Kind == ledger.ItemTask {
		f.Origin = origin(tf.Origin)
	}
	return f
}

func origin(o ledger.Origin) stats.Origin {
	if o.Requirement != "" {
		return stats.Origin{Kind: stats.OriginRequirement, Requirement: o.Requirement}
	}
	return stats.Origin{Kind: stats.OriginReport, Report: o.Report}
}
