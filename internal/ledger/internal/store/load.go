package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// groupSize is the most identifiers one statement takes in its IN list. It is
// a variable so that a test can run a group boundary with few rows.
var groupSize = 500

// Load returns the Book of the records scope names, as IF-0047-5 rule 1 states:
// the items named directly or through a named event, hold, submission,
// decision or pending item, each with its events, its constraints as the
// waiting side, its holds, plan versions and submissions; the named decisions
// and pending items; and the decisions the scope's session runs registered. An
// identifier that names nothing is absent. Scope.Closure adds the objects a
// write can affect (rule 2, loadClosure); Scope.OpenGraph adds the open items
// and the constraints between them (rule 3, loadOpenGraph). Scope.Projects is
// not read.
//
// The number of statements does not depend on the number of identifiers up to
// groupSize of each kind, nor on the number of open items. tx is the caller's
// transaction, or nil for a read-only one of its own; a handle outside a
// transaction is refused with dbtx.ErrNotTransaction, for an empty scope too.
func (s *Store) Load(ctx context.Context, tx *gorm.DB, scope model.Scope) (*model.Book, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, fmt.Errorf("ledger store: load: %w", tenant.ErrNoTenantInContext)
	}
	if tx != nil && !inTransaction(tx) {
		return nil, fmt.Errorf("ledger store: load: %w", dbtx.ErrNotTransaction)
	}
	if !scope.OpenGraph && scopeNamesNothing(scope) {
		return newBook(), nil
	}
	var book *model.Book
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		l := newLoader(tx)
		s0, err := l.loadNamed(scope)
		if err != nil {
			return err
		}
		if scope.Closure {
			if err = l.loadClosure(s0); err != nil {
				return err
			}
		}
		if scope.OpenGraph {
			if err = l.loadOpenGraph(); err != nil {
				return err
			}
		}
		book, err = l.finish()
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("ledger store: load: %w", err)
	}
	return book, nil
}

func scopeNamesNothing(scope model.Scope) bool {
	return len(scope.Items) == 0 && len(scope.Events) == 0 && len(scope.Holds) == 0 &&
		len(scope.Submissions) == 0 && len(scope.Decisions) == 0 && len(scope.Pendings) == 0 &&
		len(scope.SessionRuns) == 0
}

func newBook() *model.Book {
	return &model.Book{
		Items:        map[ids.ItemID]ledger.ItemRecord{},
		Events:       map[ids.ItemID][]ledger.EventRecord{},
		Holds:        map[ids.HoldID]ledger.HoldRecord{},
		PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
		Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
		Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
		Pendings:     map[ids.PendingID]ledger.PendingRecord{},
	}
}

// loader collects the rows of one Load. Each item is read once for each kind of
// record (itemsRead, eventsRead, recordsRead), so the parts of a load that
// reach the same item do not repeat it.
type loader struct {
	tx   *gorm.DB
	book *model.Book

	itemsRead, eventsRead, recordsRead map[ids.ItemID]bool
	constraintRows                     []constraintRow
	constraintSeen                     map[int64]bool

	// openOnly holds the items whose one event the open graph supplied, and
	// openCausesDeleted the deleted causes of those events, which the open
	// graph reads with them.
	openOnly          map[ids.ItemID]bool
	openCausesDeleted []ids.EventID
}

func newLoader(tx *gorm.DB) *loader {
	return &loader{
		tx: tx, book: newBook(),
		itemsRead: map[ids.ItemID]bool{}, eventsRead: map[ids.ItemID]bool{}, recordsRead: map[ids.ItemID]bool{},
		constraintSeen: map[int64]bool{}, openOnly: map[ids.ItemID]bool{},
	}
}

// loadNamed reads what scope names: the named decisions and pending items, the
// decisions of the session runs, and every item the scope reaches with all its
// records. It returns those items, S0.
func (l *loader) loadNamed(scope model.Scope) ([]ids.ItemID, error) {
	s0 := newItemSet(scope.Items...)
	events, err := pluck[ids.ItemID](l.tx, &eventRow{}, "item_id", "id", scope.Events)
	if err != nil {
		return nil, err
	}
	s0.add(events...)
	holds, err := selectIn[holdRow](l.tx, "id", scope.Holds, func(q *gorm.DB) *gorm.DB {
		return q.Select("item_id", "counterpart_id")
	})
	if err != nil {
		return nil, err
	}
	for _, h := range holds {
		s0.add(h.ItemID, h.CounterpartID)
	}
	submissions, err := pluck[ids.ItemID](l.tx, &submissionRow{}, "unit_id", "id", scope.Submissions)
	if err != nil {
		return nil, err
	}
	s0.add(submissions...)
	decisions, err := l.loadDecisions(scope.Decisions, scope.SessionRuns)
	if err != nil {
		return nil, err
	}
	for _, d := range decisions {
		if slices.Contains(scope.Decisions, d.ID) {
			s0.add(d.Item)
		}
	}
	pendings, err := l.loadPendings(scope.Pendings)
	if err != nil {
		return nil, err
	}
	for _, p := range pendings {
		s0.add(p.Subject.Item)
	}
	return s0.list(), l.loadItemsWithRecords(s0.list())
}

// loadItemsWithRecords reads the items, their events and the records of
// IF-0047-5 rule 1 that belong to them.
func (l *loader) loadItemsWithRecords(items []ids.ItemID) error {
	if err := l.loadItems(items); err != nil {
		return err
	}
	if err := l.loadEvents(items); err != nil {
		return err
	}
	return l.loadItemRecords(items)
}

// loadItems reads the item records and, for units, their origins. An item that
// does not exist is left out.
func (l *loader) loadItems(items []ids.ItemID) error {
	items = l.unread(l.itemsRead, items)
	rows, err := selectIn[itemRow](l.tx, "id", items, nil)
	if err != nil {
		return err
	}
	origins, err := selectIn[unitOriginRow](l.tx, "unit_id", items, nil)
	if err != nil {
		return err
	}
	return l.addItems(rows, origins)
}

// addItems puts the items of rows into the Book, each unit with its origins.
func (l *loader) addItems(rows []itemRow, origins []unitOriginRow) error {
	slices.SortFunc(origins, func(a, b unitOriginRow) int { return cmp.Compare(a.Position, b.Position) })
	byUnit := map[ids.ItemID][]unitOriginRow{}
	for _, o := range origins {
		byUnit[o.UnitID] = append(byUnit[o.UnitID], o)
	}
	for _, r := range rows {
		rec, err := r.record(byUnit[r.ID])
		if err != nil {
			return err
		}
		l.book.Items[r.ID] = rec
	}
	return nil
}

// loadEvents reads every event of the items with its corrections, in Seq order.
func (l *loader) loadEvents(items []ids.ItemID) error {
	items = l.unread(l.eventsRead, items)
	rows, err := selectIn[eventRow](l.tx, "item_id", items, nil)
	if err != nil {
		return err
	}
	// Only an event's correction has an item. The condition repeats the WHERE of
	// ledger_corrections_item so that SQLite uses that partial index; a
	// condition on target_kind would make it prefer the primary key.
	corrections, err := selectIn[correctionRow](l.tx, "item_id", items, func(q *gorm.DB) *gorm.DB {
		return q.Where("item_id <> ''")
	})
	if err != nil {
		return err
	}
	if err := l.addEvents(rows, corrections); err != nil {
		return err
	}
	for _, item := range items {
		slices.SortFunc(l.book.Events[item], func(a, b ledger.EventRecord) int { return cmp.Compare(a.Seq, b.Seq) })
	}
	return nil
}

// addEvents appends the events of rows, with their corrections, to the Book.
func (l *loader) addEvents(rows []eventRow, corrections []correctionRow) error {
	byEvent := correctionsByTarget(corrections)
	for _, r := range rows {
		rec, err := r.record(byEvent[string(r.ID)])
		if err != nil {
			return err
		}
		l.book.Events[r.ItemID] = append(l.book.Events[r.ItemID], rec)
	}
	return nil
}

// loadItemRecords reads the constraints the items wait with, their holds, plan
// versions and submissions.
func (l *loader) loadItemRecords(items []ids.ItemID) error {
	items = l.unread(l.recordsRead, items)
	constraints, err := selectIn[constraintRow](l.tx, "waiting_id", items, nil)
	if err != nil {
		return err
	}
	for _, c := range constraints {
		if !l.constraintSeen[c.Seq] {
			l.constraintSeen[c.Seq] = true
			l.constraintRows = append(l.constraintRows, c)
		}
	}
	holds, err := selectIn[holdRow](l.tx, "item_id", items, nil)
	if err != nil {
		return err
	}
	for _, h := range holds {
		l.book.Holds[h.ID] = h.record()
	}
	plans, err := selectIn[planVersionRow](l.tx, "item_id", items, nil)
	if err != nil {
		return err
	}
	slices.SortFunc(plans, func(a, b planVersionRow) int { return cmp.Compare(a.Version, b.Version) })
	for _, p := range plans {
		l.book.PlanVersions[p.ItemID] = append(l.book.PlanVersions[p.ItemID], p.record())
	}
	submissions, err := selectIn[submissionRow](l.tx, "unit_id", items, nil)
	if err != nil {
		return err
	}
	for _, r := range submissions {
		l.book.Submissions[r.ID] = r.record()
	}
	return nil
}

// loadDecisions reads the named decisions and those the runs registered, with
// their corrections, and returns their records.
func (l *loader) loadDecisions(named []ids.DecisionID, runs []ids.RunID) ([]ledger.DecisionRecord, error) {
	byID, err := selectIn[decisionRow](l.tx, "id", named, nil)
	if err != nil {
		return nil, err
	}
	// The condition repeats the WHERE of ledger_decisions_run so that SQLite
	// uses that partial index, and an empty run selects no decision of the
	// engine or a user.
	byRun, err := selectIn[decisionRow](l.tx, "registered_run", runs, func(q *gorm.DB) *gorm.DB {
		return q.Where("registered_run <> ''")
	})
	if err != nil {
		return nil, err
	}
	rows := byID
	for _, r := range byRun {
		if !slices.ContainsFunc(byID, func(o decisionRow) bool { return o.ID == r.ID }) {
			rows = append(rows, r)
		}
	}
	targets := make([]string, len(rows))
	for i, r := range rows {
		targets[i] = string(r.ID)
	}
	corrections, err := selectIn[correctionRow](l.tx, "target_id", targets, func(q *gorm.DB) *gorm.DB {
		return q.Where("target_kind = ?", targetDecision)
	})
	if err != nil {
		return nil, err
	}
	byDecision := correctionsByTarget(corrections)
	records := make([]ledger.DecisionRecord, 0, len(rows))
	for _, r := range rows {
		rec := r.record(byDecision[string(r.ID)])
		l.book.Decisions[r.ID] = rec
		records = append(records, rec)
	}
	return records, nil
}

// loadPendings reads the named pending items with their notes in order.
func (l *loader) loadPendings(named []ids.PendingID) ([]ledger.PendingRecord, error) {
	rows, err := selectIn[pendingRow](l.tx, "id", named, nil)
	if err != nil {
		return nil, err
	}
	notes, err := selectIn[pendingNoteRow](l.tx, "pending_id", named, nil)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(notes, func(a, b pendingNoteRow) int { return cmp.Compare(a.Position, b.Position) })
	byPending := map[ids.PendingID][]pendingNoteRow{}
	for _, n := range notes {
		byPending[n.PendingID] = append(byPending[n.PendingID], n)
	}
	records := make([]ledger.PendingRecord, 0, len(rows))
	for _, r := range rows {
		rec := r.record(byPending[r.ID])
		l.book.Pendings[r.ID] = rec
		records = append(records, rec)
	}
	return records, nil
}

// finish orders the constraints, marks the events whose cause was deleted and
// returns the Book.
func (l *loader) finish() (*model.Book, error) {
	slices.SortFunc(l.constraintRows, compareConstraintRows)
	for _, r := range l.constraintRows {
		l.book.Constraints = append(l.book.Constraints, r.record())
	}
	if err := l.markDeletedCauses(); err != nil {
		return nil, err
	}
	return l.book, nil
}

// compareConstraintRows orders by waiting item, counterpart, kind, until,
// blocks, registration time and seq, the order of the Reader's contract.
func compareConstraintRows(a, b constraintRow) int {
	return cmp.Or(
		cmp.Compare(a.WaitingID, b.WaitingID),
		cmp.Compare(a.CounterpartID, b.CounterpartID),
		cmp.Compare(a.Kind, b.Kind),
		cmp.Compare(a.Until, b.Until),
		cmp.Compare(a.Blocks, b.Blocks),
		a.RegisteredAt.Compare(b.RegisteredAt),
		cmp.Compare(a.Seq, b.Seq),
	)
}

// markDeletedCauses sets CauseDeleted on each event whose cause event is
// deleted, wherever the cause event is. The causes of the events the open
// graph supplied are not listed here: the open graph read them.
func (l *loader) markDeletedCauses() error {
	causes := newSet[ids.EventID]()
	for item, events := range l.book.Events {
		if l.openOnly[item] {
			continue
		}
		for _, e := range events {
			if e.By.Cause.Event != "" {
				causes.add(e.By.Cause.Event)
			}
		}
	}
	deleted, err := pluck[ids.EventID](l.tx, &eventRow{}, "id", "id", causes.list(), "deleted_at IS NOT NULL")
	if err != nil {
		return err
	}
	gone := newSet(deleted...)
	gone.add(l.openCausesDeleted...)
	for _, events := range l.book.Events {
		for i := range events {
			events[i].CauseDeleted = gone.has(events[i].By.Cause.Event)
		}
	}
	return nil
}

// unread returns the items not yet in done, in order and without repeats, and
// adds them to done.
func (l *loader) unread(done map[ids.ItemID]bool, items []ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	for _, id := range items {
		if !done[id] {
			done[id] = true
			out = append(out, id)
		}
	}
	return out
}

func correctionsByTarget(rows []correctionRow) map[string][]correctionRow {
	slices.SortFunc(rows, func(a, b correctionRow) int { return cmp.Compare(a.Position, b.Position) })
	out := map[string][]correctionRow{}
	for _, r := range rows {
		out[r.TargetID] = append(out[r.TargetID], r)
	}
	return out
}

// selectIn reads the rows of R whose column is one of keys, one statement for
// each group of groupSize keys and none for no keys. apply adds conditions.
func selectIn[R any, K any](tx *gorm.DB, column string, keys []K, apply func(*gorm.DB) *gorm.DB) ([]R, error) {
	var out []R
	err := inGroups(keys, func(group []K) error {
		q := tx.Where(column+" IN ?", group)
		if apply != nil {
			q = apply(q)
		}
		var rows []R
		if err := q.Find(&rows).Error; err != nil {
			return fmt.Errorf("read %T: %w", *new(R), err)
		}
		out = append(out, rows...)
		return nil
	})
	return out, err
}

// pluck reads one column of the rows of table whose key column is one of keys,
// one statement for each group and none for no keys. Extra are further
// conditions.
func pluck[V any, K any](tx *gorm.DB, table any, column, key string, keys []K, extra ...string) ([]V, error) {
	var out []V
	err := inGroups(keys, func(group []K) error {
		q := tx.Model(table).Where(key+" IN ?", group)
		for _, cond := range extra {
			q = q.Where(cond)
		}
		var values []V
		if err := q.Pluck(column, &values).Error; err != nil {
			return fmt.Errorf("read %T: %w", table, err)
		}
		out = append(out, values...)
		return nil
	})
	return out, err
}

func inGroups[K any](keys []K, fn func(group []K) error) error {
	for len(keys) > 0 {
		n := min(len(keys), groupSize)
		if err := fn(keys[:n]); err != nil {
			return err
		}
		keys = keys[n:]
	}
	return nil
}

// set is an insertion-ordered set.
type set[K comparable] struct {
	seen  map[K]bool
	order []K
}

func newSet[K comparable](values ...K) *set[K] {
	s := &set[K]{seen: map[K]bool{}}
	s.add(values...)
	return s
}

func (s *set[K]) add(values ...K) {
	for _, v := range values {
		if !s.seen[v] {
			s.seen[v] = true
			s.order = append(s.order, v)
		}
	}
}

func (s *set[K]) has(v K) bool { return s.seen[v] }
func (s *set[K]) list() []K    { return s.order }

// itemSet is a set of item identifiers without the empty identifier.
type itemSet struct{ set[ids.ItemID] }

func newItemSet(values ...ids.ItemID) *itemSet {
	s := &itemSet{set[ids.ItemID]{seen: map[ids.ItemID]bool{"": true}}}
	s.add(values...)
	return s
}
