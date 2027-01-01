package store

import (
	"fmt"
	"strings"

	"gorm.io/gorm"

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
// (design-ledger "检查成环"): every open item of the tenant, the constraints
// that are not removed between two open items, and, for each open item whose
// events the load has not read, its latest state-changing event that is not
// deleted, complete with its corrections and the deletion of its cause. An
// item is open when that event is not landed, completed or cancelled.
//
// The open items are a subquery, not a list of identifiers, so each read is
// one statement whatever their number.
func (l *loader) loadOpenGraph() error {
	var items []itemRow
	if err := l.tx.Where("id IN (?)", l.openItems()).Find(&items).Error; err != nil {
		return fmt.Errorf("read the open items: %w", err)
	}
	var origins []unitOriginRow
	if err := l.tx.Where("unit_id IN (?)", l.openItems()).Find(&origins).Error; err != nil {
		return fmt.Errorf("read the origins of the open items: %w", err)
	}
	var events []eventRow
	if err := l.openEvents().Find(&events).Error; err != nil {
		return fmt.Errorf("read the events of the open items: %w", err)
	}
	var corrections []correctionRow
	err := l.tx.Where("target_kind = ? AND target_id IN (?)", targetEvent, l.openEvents().Select("id")).
		Find(&corrections).Error
	if err != nil {
		return fmt.Errorf("read the corrections of the open items' events: %w", err)
	}
	err = l.tx.Model(&eventRow{}).Where("id IN (?)", l.openEvents().Select("cause_event")).
		Where("deleted_at IS NOT NULL").Pluck("id", &l.openCausesDeleted).Error
	if err != nil {
		return fmt.Errorf("read the deleted causes of the open items' events: %w", err)
	}
	// The counterpart is matched against the open items here rather than with
	// a second subquery, which would evaluate the open items again.
	var constraints []constraintRow
	err = l.tx.Where("waiting_id IN (?) AND removed_at IS NULL", l.openItems()).Find(&constraints).Error
	if err != nil {
		return fmt.Errorf("read the constraints of the open items: %w", err)
	}

	open := newItemSet()
	var unread []itemRow
	for _, r := range items {
		open.add(r.ID)
		if !l.itemsRead[r.ID] {
			l.itemsRead[r.ID] = true
			unread = append(unread, r)
		}
	}
	if err := l.addItems(unread, origins); err != nil {
		return err
	}
	var latest []eventRow
	for _, r := range events {
		if !l.eventsRead[r.ItemID] {
			l.eventsRead[r.ItemID], l.openOnly[r.ItemID] = true, true
			latest = append(latest, r)
		}
	}
	if err := l.addEvents(latest, corrections); err != nil {
		return err
	}
	for _, c := range constraints {
		if open.has(c.CounterpartID) && !l.constraintSeen[c.Seq] {
			l.constraintSeen[c.Seq] = true
			l.constraintRows = append(l.constraintRows, c)
		}
	}
	return nil
}

// openEvents selects the latest state-changing event that is not deleted of
// each open item: for each item of the tenant, the last entry of
// ledger_events_state under it, kept when its kind does not end the item.
func (l *loader) openEvents() *gorm.DB {
	latest := l.stateEvents().Select("id").Where("item_id = ledger_items.id").Order("seq DESC").Limit(1)
	return l.tx.Model(&eventRow{}).
		Where("id IN (?)", l.tx.Model(&itemRow{}).Select("(?)", latest)).
		Where("kind NOT IN ?", endingKinds)
}

// openItems selects the identifiers of the open items.
func (l *loader) openItems() *gorm.DB { return l.openEvents().Select("item_id") }

// stateEvents selects the state-changing events that are not deleted, with the
// terms of ledger_events_state.
func (l *loader) stateEvents() *gorm.DB {
	return l.tx.Model(&eventRow{}).Where("deleted_at IS NULL").Where(stateKindCondition)
}
