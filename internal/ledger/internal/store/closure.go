package store

import (
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// loadClosure adds the two tiers of model.Scope.Closure (design-ledger "一次写入",
// step 2) to a load that has read named, the items the scope names; those of
// them that exist are S0. Each step reads one set with one statement per
// table: the units of the work items of S0, the tasks T, the children of S0
// and T, the waiters, the holders, the tier 1 records, then the tier 2 items,
// the units of the counterparts that are work items and the tier 2 events.
func (l *loader) loadClosure(named []ids.ItemID) error {
	s0 := newItemSet()
	for _, id := range named {
		if _, ok := l.book.Items[id]; ok {
			s0.add(id)
		}
	}
	if len(s0.list()) == 0 {
		return nil
	}
	units := l.parents(s0.list(), ledger.ItemWorkItem)
	if err := l.loadItems(units); err != nil {
		return err
	}
	tasks := l.parents(union(s0.list(), units), ledger.ItemUnit)
	if err := l.loadItems(tasks); err != nil {
		return err
	}
	children, err := selectIn[itemRow](l.tx, "parent_id", union(s0.list(), tasks), func(q *gorm.DB) *gorm.DB {
		return q.Select("id", "kind", "parent_id")
	})
	if err != nil {
		return err
	}
	awaited, taskUnits, inT := newItemSet(s0.list()...), newItemSet(), newItemSet(tasks...)
	awaited.add(tasks...)
	for _, c := range children {
		switch {
		case c.Kind == ledger.ItemWorkItem && s0.has(c.ParentID):
			awaited.add(c.ID)
		case c.Kind == ledger.ItemUnit && inT.has(c.ParentID):
			taskUnits.add(c.ID)
		}
	}
	waiters, err := pluck[ids.ItemID](l.tx, &constraintRow{}, "waiting_id", "counterpart_id", awaited.list(), "removed_at IS NULL")
	if err != nil {
		return err
	}
	// The condition on counterpart_id repeats the WHERE of ledger_holds_counterpart
	// so that SQLite can use that partial index.
	holders, err := pluck[ids.ItemID](l.tx, &holdRow{}, "item_id", "counterpart_id", s0.list(),
		"counterpart_id <> ''", "released_at IS NULL")
	if err != nil {
		return err
	}
	tier1 := newItemSet(union(s0.list(), units, tasks, waiters, holders)...)
	if err := l.loadItemsWithRecords(tier1.list()); err != nil {
		return err
	}
	return l.loadContext(tier1, taskUnits.list())
}

// loadContext reads the record and events of the tier 2 items of a closure
// whose tier 1 is loaded: the counterparts of the constraints tier 1 waits
// with, the unit of each counterpart that is a work item, and taskUnits. The
// counterparts of removed constraints are included, so that every constraint
// the Book holds comes with its counterpart.
func (l *loader) loadContext(tier1 *itemSet, taskUnits []ids.ItemID) error {
	counterparts := newItemSet()
	for _, c := range l.constraintRows {
		if tier1.has(c.WaitingID) {
			counterparts.add(c.CounterpartID)
		}
	}
	if err := l.loadItems(union(counterparts.list(), taskUnits)); err != nil {
		return err
	}
	units := l.parents(counterparts.list(), ledger.ItemWorkItem)
	if err := l.loadItems(units); err != nil {
		return err
	}
	return l.loadEvents(union(counterparts.list(), taskUnits, units))
}

// parents returns the parents of those of items that the Book holds as items
// of kind.
func (l *loader) parents(items []ids.ItemID, kind ledger.ItemKind) []ids.ItemID {
	out := newItemSet()
	for _, id := range items {
		if rec, ok := l.book.Items[id]; ok && rec.Kind == kind {
			out.add(rec.Parent)
		}
	}
	return out.list()
}

// union returns the identifiers of lists in order, without repeats and without
// the empty identifier, in a new slice.
func union(lists ...[]ids.ItemID) []ids.ItemID {
	out := newItemSet()
	for _, list := range lists {
		out.add(list...)
	}
	return out.list()
}
