package store

import (
	"fmt"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// stateKindCondition is the term of the partial index ledger_events_state on
// the kind, written as the migration writes it. SQLite uses a partial index
// only for a query that repeats its terms, and a bound parameter in an IN list
// does not match the literal the index names.
var stateKindCondition = func() string {
	var quoted []string
	for _, k := range ledger.EventKind("").Values() {
		if k.ChangesStatus() {
			quoted = append(quoted, "'"+string(k)+"'")
		}
	}
	return "kind IN (" + strings.Join(quoted, ", ") + ")"
}()

// endingKinds are the state-changing events after which an item has ended.
var endingKinds = []ledger.EventKind{ledger.EventLanded, ledger.EventCompleted, ledger.EventCancelled}

// loadOpenGraph adds model.Scope.OpenGraph, the input of the cycle check
// (design-ledger "检查成环"), reached from s0 one step at a time: each step
// reads the open items among those it newly reached, in groups of groupSize.
func (l *loader) loadOpenGraph(s0 []ids.ItemID) error {
	reached, open := newItemSet(s0...), newItemSet()
	var constraints []constraintRow
	for step := reached.list(); len(step) > 0; {
		events, err := l.openEvents(step)
		if err != nil {
			return err
		}
		var items []ids.ItemID
		var latest []eventRow
		var targets []string
		for _, e := range events {
			items = append(items, e.ItemID)
			if !l.eventsRead[e.ItemID] {
				l.eventsRead[e.ItemID] = true
				latest, targets = append(latest, e), append(targets, string(e.ID))
			}
		}
		open.add(items...)
		if err = l.loadItems(items); err != nil {
			return err
		}
		corrections, err := selectIn[correctionRow](l.tx, "target_id", targets, func(q *gorm.DB) *gorm.DB {
			return q.Where("target_kind = ?", targetEvent)
		})
		if err != nil {
			return err
		}
		if err = l.addEvents(latest, corrections); err != nil {
			return err
		}
		rows, err := selectIn[constraintRow](l.tx, "waiting_id", items, func(q *gorm.DB) *gorm.DB {
			return q.Where("removed_at IS NULL")
		})
		if err != nil {
			return err
		}
		children, err := pluck[ids.ItemID](l.tx, &itemRow{}, "id", "parent_id", items)
		if err != nil {
			return err
		}
		known := len(reached.list())
		reached.add(children...)
		for _, c := range rows {
			reached.add(c.CounterpartID)
		}
		for _, id := range items {
			if rec := l.book.Items[id]; rec.Kind == ledger.ItemWorkItem {
				reached.add(rec.Parent)
			}
		}
		constraints = append(constraints, rows...)
		step = reached.list()[known:]
	}
	for _, c := range constraints {
		if open.has(c.CounterpartID) && !l.constraintSeen[c.Seq] {
			l.constraintSeen[c.Seq] = true
			l.constraintRows = append(l.constraintRows, c)
		}
	}
	return nil
}

// openEvents returns the latest state-changing event that is not deleted of
// each open item among items: the last entry of ledger_events_state under the
// item, kept when its kind does not end the item.
func (l *loader) openEvents(items []ids.ItemID) ([]eventRow, error) {
	var out []eventRow
	err := inGroups(items, func(group []ids.ItemID) error {
		latest := l.stateEvents().Select("id").Where("item_id = ledger_items.id").Order("seq DESC").Limit(1)
		var rows []eventRow
		err := l.tx.Where("id IN (?)", l.tx.Model(&itemRow{}).Select("(?)", latest).Where("id IN ?", group)).
			Where("kind NOT IN ?", endingKinds).Find(&rows).Error
		if err != nil {
			return fmt.Errorf("read the latest state-changing events: %w", err)
		}
		out = append(out, rows...)
		return nil
	})
	return out, err
}

// stateEvents selects the state-changing events that are not deleted, with the
// terms of ledger_events_state.
func (l *loader) stateEvents() *gorm.DB {
	return l.tx.Model(&eventRow{}).Where("deleted_at IS NULL").Where(stateKindCondition)
}
