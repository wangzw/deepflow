package assembly

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
)

var (
	priorities = map[ledger.Priority]dashboard.Priority{
		ledger.PriorityHigh:   dashboard.PriorityHigh,
		ledger.PriorityNormal: dashboard.PriorityNormal,
	}
	endKinds = map[ledger.Status]dashboard.EndKind{
		ledger.StatusLanded:    dashboard.EndLanded,
		ledger.StatusCompleted: dashboard.EndCompleted,
		ledger.StatusCancelled: dashboard.EndCancelled,
	}
	dependencyKinds = map[ledger.ConstraintKind]dashboard.DependencyKind{
		ledger.ConstraintDependency: dashboard.DependencyKindDependency,
		ledger.ConstraintWait:       dashboard.DependencyKindWait,
	}
	limits = map[ledger.Blocks]dashboard.DependencyLimit{
		ledger.BlocksPlan:  dashboard.LimitPlan,
		ledger.BlocksStart: dashboard.LimitStart,
		ledger.BlocksBoard: dashboard.LimitBoard,
	}
	holdKinds = map[flow.HoldReason]dashboard.HoldKind{
		flow.HoldHalted:             dashboard.HoldHalted,
		flow.HoldAwaitingReReview:   dashboard.HoldReReview,
		flow.HoldUserPause:          dashboard.HoldUserPause,
		flow.HoldDefinitionConflict: dashboard.HoldConflict,
		flow.HoldAwaitingArchitect:  dashboard.HoldArchitect,
		flow.HoldIterationLimit:     dashboard.HoldIterationLimit,
		flow.HoldAwaitingPending:    dashboard.HoldPending,
	}
)

type unitsLedger struct{ ledger ledger.Reader }

func newUnitsLedger(r ledger.Reader) dashboard.UnitsLedger { return unitsLedger{ledger: r} }

// Records returns the record of each unit among units, in ascending order of
// identifier; a task, a work item and an item the ledger does not know are
// left out.
func (a unitsLedger) Records(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]dashboard.UnitRecord, error) {
	found, err := readItems(ctx, tx, a.ledger, units)
	if err != nil {
		return nil, failure("ledger", "read items", err)
	}
	byID := make(map[ids.ItemID]dashboard.UnitRecord)
	var order []ids.ItemID
	for _, it := range found {
		if it.Kind != ledger.ItemUnit {
			continue
		}
		rec, recErr := unitRecord(it)
		if recErr != nil {
			return nil, recErr
		}
		byID[it.ID] = rec
		order = append(order, it.ID)
	}
	if len(order) == 0 {
		return nil, nil
	}
	work := make(map[ids.ItemID][]ledger.Item)
	for _, id := range order {
		if work[id], err = a.workItems(ctx, tx, id); err != nil {
			return nil, err
		}
	}
	waiters, err := a.ledger.Waiters(ctx, tx, order)
	if err != nil {
		return nil, failure("ledger", "read waiters", err)
	}
	waiting := slices.Clone(order)
	for _, id := range order {
		waiting = append(waiting, waiters[id]...)
	}
	waitingItems, err := readItems(ctx, tx, a.ledger, waiting)
	if err != nil {
		return nil, failure("ledger", "read items", err)
	}
	constraints, err := a.ledger.Constraints(ctx, tx, ledger.ConstraintFilter{Waiting: waiting})
	if err != nil {
		return nil, failure("ledger", "read constraints", err)
	}
	holds, err := a.ledger.Holds(ctx, tx, ledger.HoldFilter{Items: order})
	if err != nil {
		return nil, failure("ledger", "read holds", err)
	}

	open := make(map[ids.ItemID]bool)
	for _, it := range waitingItems {
		open[it.ID] = it.Kind == ledger.ItemUnit && !it.Status.Ended()
	}
	byWaiting := make(map[ids.ItemID][]ledger.Constraint)
	for _, c := range constraints {
		byWaiting[c.Key.Waiting] = append(byWaiting[c.Key.Waiting], c)
	}
	out := make([]dashboard.UnitRecord, 0, len(order))
	for _, id := range order {
		rec := byID[id]
		targets := map[ids.ItemID]bool{id: true}
		for _, w := range work[id] {
			targets[w.ID] = true
			switch w.Status {
			case ledger.StatusCancelled:
				continue
			case ledger.StatusCompleted, ledger.StatusLanded:
				rec.WorkItemsDone++
			}
			rec.WorkItems++
		}
		for _, c := range byWaiting[id] {
			dep, err := dependencyFact(c)
			if err != nil {
				return nil, err
			}
			rec.Dependencies = append(rec.Dependencies, dep)
		}
		for _, w := range waiters[id] {
			if open[w] && slices.ContainsFunc(byWaiting[w], func(c ledger.Constraint) bool {
				return c.Value != ledger.Met && targets[c.Key.Counterpart]
			}) {
				rec.Blocks = append(rec.Blocks, w)
			}
		}
		for _, h := range holds {
			if h.Item == id {
				rec.Holds = append(rec.Holds, holdFact(h))
			}
		}
		out = append(out, rec)
	}
	return out, nil
}

func unitRecord(it ledger.Item) (dashboard.UnitRecord, error) {
	rec := dashboard.UnitRecord{ID: it.ID, Task: it.Task}
	if it.Unit == nil {
		return rec, unmapped("priority")
	}
	priority, ok := priorities[it.Unit.Priority]
	if !ok {
		return rec, unmapped("priority")
	}
	rec.Priority = priority
	if it.Status.Ended() {
		end, ok := endKinds[it.Status]
		if !ok {
			return rec, unmapped("end kind")
		}
		at := it.StatusSince
		rec.Ended, rec.EndedAt = &end, &at
	}
	return rec, nil
}

// workItems returns every work item of unit.
func (a unitsLedger) workItems(ctx context.Context, tx *gorm.DB, unit ids.ItemID) ([]ledger.Item, error) {
	f := ledger.ItemFilter{Parent: unit, Kinds: []ledger.ItemKind{ledger.ItemWorkItem}, Limit: ledgerPage}
	var out []ledger.Item
	for {
		page, err := a.ledger.ListItems(ctx, tx, f)
		if err != nil {
			return nil, failure("ledger", "read work items", err)
		}
		out = append(out, page.Items...)
		if page.Next == "" {
			return out, nil
		}
		f.Cursor = page.Next
	}
}

func dependencyFact(c ledger.Constraint) (dashboard.UnitDependencyFact, error) {
	kind, ok := dependencyKinds[c.Key.Kind]
	if !ok {
		return dashboard.UnitDependencyFact{}, unmapped("constraint kind")
	}
	fact := dashboard.UnitDependencyFact{Kind: kind, On: c.Key.Counterpart, Step: string(c.Key.Until), Met: c.Value == ledger.Met}
	if c.Key.Kind == ledger.ConstraintDependency {
		if fact.Limit, ok = limits[c.Key.Blocks]; !ok {
			return dashboard.UnitDependencyFact{}, unmapped("dependency limit")
		}
	}
	return fact, nil
}

// holdFact maps a hold; a reason flow does not name becomes HoldOther. The
// user placed the hold when one of the user's controls did.
func holdFact(h ledger.HoldRecord) dashboard.WorkHoldFact {
	kind, ok := holdKinds[flow.HoldReason(h.Reason)]
	if !ok {
		kind = dashboard.HoldOther
	}
	return dashboard.WorkHoldFact{
		Kind: kind, Reason: h.Detail, Since: h.PlacedAt,
		ByUser: h.PlacedBy.Kind == ledger.RegistrantKindControl,
	}
}
