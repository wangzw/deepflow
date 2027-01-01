// Package readstest supports the tests of the ledger's queries: an in-memory
// loader and lookup over a Book, and a fixed Book to read.
package readstest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Mem is an in-memory reads.Loader and model.Lookup over one Book.
//
// Load takes Scope.Items, Events, Decisions, Pendings and OpenGraph and fails
// on any other field of a Scope. For each item named in Items, or on which a
// named event, decision or pending item is, it returns the item's record, its events in
// Seq order with CauseDeleted filled, its plan versions in order of version,
// its submissions, the constraints it waits from, removed ones included, and
// its holds, released ones included; it returns the named decisions and
// pending items themselves. OpenGraph adds each open item, with its latest
// status-changing event not deleted as its only event, and the constraints
// not removed whose ends are both open. Each record appears once, constraints
// in ascending order of waiting item, counterpart, kind, until, blocks and
// registration time; an identifier that names nothing is absent.
//
// Every method serves the Book to whichever tenant ctx carries and fails when
// ctx carries none or tx is nil. Mem never changes the Book and is safe for
// concurrent use.
type Mem struct {
	book   *model.Book
	events map[ids.EventID]ledger.EventRecord
}

// NewMem returns a Mem over b, which must not change while the Mem is in use.
func NewMem(b *model.Book) *Mem {
	m := &Mem{book: b, events: map[ids.EventID]ledger.EventRecord{}}
	for _, events := range b.Events {
		for _, e := range events {
			m.events[e.ID] = e
		}
	}
	return m
}

func check(ctx context.Context, tx *gorm.DB) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("readstest: %w", tenant.ErrNoTenantInContext)
	}
	if tx == nil {
		return errors.New("readstest: no transaction")
	}
	return nil
}

// Load returns the records s names, as Mem describes.
func (m *Mem) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	if s.Closure || len(s.Holds)+len(s.Submissions)+len(s.Projects)+len(s.SessionRuns) > 0 {
		return nil, fmt.Errorf("readstest: Mem loads only Items, Events, Decisions, Pendings and OpenGraph, not %+v", s)
	}
	out := emptyBook()
	named := slices.Clone(s.Items)
	for _, id := range s.Events {
		if e, ok := m.events[id]; ok {
			named = append(named, e.Item)
		}
	}
	for _, id := range s.Decisions {
		if d, ok := m.book.Decisions[id]; ok {
			out.Decisions[id] = d
			named = append(named, d.Item)
		}
	}
	for _, id := range s.Pendings {
		if p, ok := m.book.Pendings[id]; ok {
			out.Pendings[id] = p
			named = append(named, p.Subject.Item)
		}
	}
	picked := map[int]bool{}
	for _, id := range named {
		if _, ok := m.book.Items[id]; ok {
			m.addItem(out, id, picked)
		}
	}
	if s.OpenGraph {
		m.addOpenGraph(out, picked)
	}
	order := slices.Sorted(maps.Keys(picked))
	slices.SortStableFunc(order, func(i, j int) int {
		a, b := m.book.Constraints[i], m.book.Constraints[j]
		return cmp.Or(
			cmp.Compare(a.Key.Waiting, b.Key.Waiting), cmp.Compare(a.Key.Counterpart, b.Key.Counterpart),
			cmp.Compare(a.Key.Kind, b.Key.Kind), cmp.Compare(a.Key.Until, b.Key.Until),
			cmp.Compare(a.Key.Blocks, b.Key.Blocks), a.RegisteredAt.Compare(b.RegisteredAt),
		)
	})
	for _, i := range order {
		out.Constraints = append(out.Constraints, m.book.Constraints[i])
	}
	return out, nil
}

// addItem adds the item's records to out and the indexes of the constraints it
// waits from to picked.
func (m *Mem) addItem(out *model.Book, id ids.ItemID, picked map[int]bool) {
	out.Items[id] = m.book.Items[id]
	events := make([]ledger.EventRecord, 0, len(m.book.Events[id]))
	for _, e := range m.book.Events[id] {
		events = append(events, m.read(e))
	}
	slices.SortFunc(events, func(a, b ledger.EventRecord) int { return cmp.Compare(a.Seq, b.Seq) })
	out.Events[id] = events
	if versions := m.book.PlanVersions[id]; len(versions) > 0 {
		out.PlanVersions[id] = slices.SortedFunc(slices.Values(versions), func(a, b ledger.PlanVersionRecord) int {
			return cmp.Compare(a.Version, b.Version)
		})
	}
	for sid, s := range m.book.Submissions {
		if s.Unit == id {
			out.Submissions[sid] = s
		}
	}
	for hid, h := range m.book.Holds {
		if h.Item == id {
			out.Holds[hid] = h
		}
	}
	for i, c := range m.book.Constraints {
		if c.Key.Waiting == id {
			picked[i] = true
		}
	}
}

// addOpenGraph adds to out each open item out lacks, with its latest
// status-changing event, and to picked the constraints not removed between
// open items.
func (m *Mem) addOpenGraph(out *model.Book, picked map[int]bool) {
	open := map[ids.ItemID]bool{}
	for id, rec := range m.book.Items {
		e, ok := m.latestState(id)
		if !ok || e.Kind == ledger.EventLanded || e.Kind == ledger.EventCompleted || e.Kind == ledger.EventCancelled {
			continue
		}
		open[id] = true
		if _, full := out.Items[id]; !full {
			out.Items[id] = rec
			out.Events[id] = []ledger.EventRecord{m.read(e)}
		}
	}
	for i, c := range m.book.Constraints {
		if c.Removed == nil && open[c.Key.Waiting] && open[c.Key.Counterpart] {
			picked[i] = true
		}
	}
}

// read returns e as the store reads it, with CauseDeleted filled.
func (m *Mem) read(e ledger.EventRecord) ledger.EventRecord {
	cause, ok := m.events[e.By.Cause.Event]
	e.CauseDeleted = e.By.Cause.Kind == ledger.CauseKindEvent && ok && cause.Deleted != nil
	return e
}

// latestState returns the item's latest status-changing event not deleted.
func (m *Mem) latestState(id ids.ItemID) (ledger.EventRecord, bool) {
	var latest ledger.EventRecord
	found := false
	for _, e := range m.book.Events[id] {
		if e.Deleted == nil && e.Kind.ChangesStatus() && (!found || e.Seq > latest.Seq) {
			latest, found = e, true
		}
	}
	return latest, found
}

// among reports whether v is in list, or list is empty.
func among[T comparable](list []T, v T) bool { return len(list) == 0 || slices.Contains(list, v) }

// is reports whether v is want, or want is zero.
func is[T comparable](want, v T) bool {
	var zero T
	return want == zero || want == v
}

// Items follows model.Lookup.
func (m *Mem) Items(ctx context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	var out []ids.ItemID
	for id, rec := range m.book.Items {
		var origin ledger.Origin
		if rec.Task != nil {
			origin = rec.Task.Origin
		}
		latest, _ := m.latestState(id)
		if among(q.IDs, id) && is(q.Project, rec.Project) && among(q.Kinds, rec.Kind) && is(q.Parent, rec.Parent) &&
			(q.Requirement == "" || rec.Task != nil && origin.Requirement == q.Requirement) &&
			(q.Report == "" || rec.Task != nil && origin.Report == q.Report) &&
			(len(q.LatestStateKinds) == 0 || latest.Kind != "" && slices.Contains(q.LatestStateKinds, latest.Kind)) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Children follows model.Lookup.
func (m *Mem) Children(ctx context.Context, tx *gorm.DB, parents []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	out := map[ids.ItemID][]ids.ItemID{}
	for id, rec := range m.book.Items {
		if rec.Parent != "" && slices.Contains(parents, rec.Parent) {
			out[rec.Parent] = append(out[rec.Parent], id)
		}
	}
	for _, children := range out {
		slices.Sort(children)
	}
	return out, nil
}

// Constraints follows model.Lookup.
func (m *Mem) Constraints(ctx context.Context, tx *gorm.DB, q model.ConstraintQuery) ([]ledger.ConstraintRecord, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	var out []ledger.ConstraintRecord
	for _, c := range m.book.Constraints {
		if among(q.Waiting, c.Key.Waiting) && among(q.Counterparts, c.Key.Counterpart) &&
			is(q.Project, m.book.Items[c.Key.Waiting].Project) && (q.IncludeRemoved || c.Removed == nil) {
			out = append(out, c)
		}
	}
	return out, nil
}

// Waiters follows model.Lookup.
func (m *Mem) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	out := map[ids.ItemID][]ids.ItemID{}
	for _, item := range items {
		var waiters []ids.ItemID
		for _, c := range m.book.Constraints {
			on := m.book.Items[c.Key.Counterpart]
			if c.Removed == nil && (on.ID == item || on.Kind == ledger.ItemWorkItem && on.Parent == item) &&
				!slices.Contains(waiters, c.Key.Waiting) {
				waiters = append(waiters, c.Key.Waiting)
			}
		}
		if len(waiters) > 0 {
			slices.Sort(waiters)
			out[item] = waiters
		}
	}
	return out, nil
}

// Holds follows model.Lookup.
func (m *Mem) Holds(ctx context.Context, tx *gorm.DB, q model.HoldQuery) ([]ledger.HoldRecord, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	var out []ledger.HoldRecord
	for _, h := range m.book.Holds {
		if among(q.Items, h.Item) && is(q.Project, m.book.Items[h.Item].Project) && (q.IncludeReleased || h.Released == nil) {
			out = append(out, h)
		}
	}
	return out, nil
}

// HoldsNaming follows model.Lookup.
func (m *Mem) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	out := map[ids.ItemID][]ledger.HoldRecord{}
	for _, h := range m.book.Holds {
		if h.Released == nil && h.Counterpart != "" && slices.Contains(items, h.Counterpart) {
			out[h.Counterpart] = append(out[h.Counterpart], h)
		}
	}
	for _, holds := range out {
		slices.SortFunc(holds, func(a, b ledger.HoldRecord) int { return cmp.Compare(a.ID, b.ID) })
	}
	return out, nil
}

// Decisions follows model.Lookup.
func (m *Mem) Decisions(ctx context.Context, tx *gorm.DB, q model.DecisionQuery) ([]ids.DecisionID, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	var out []ids.DecisionID
	for id, d := range m.book.Decisions {
		if among(q.IDs, id) && among(q.Items, d.Item) && is(q.Project, d.Project) && is(q.Source, d.Source) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Pendings follows model.Lookup.
func (m *Mem) Pendings(ctx context.Context, tx *gorm.DB, q model.PendingQuery) ([]ids.PendingID, error) {
	if err := check(ctx, tx); err != nil {
		return nil, err
	}
	var out []ids.PendingID
	for id, p := range m.book.Pendings {
		project := p.Subject.Project
		if project == "" {
			project = m.book.Items[p.Subject.Item].Project
		}
		if among(q.IDs, id) && is(q.Item, p.Subject.Item) && is(q.Project, project) &&
			(q.Answered == nil || *q.Answered == (p.Answer != nil)) &&
			(q.Withdrawn == nil || *q.Withdrawn == (p.Withdrawn != nil)) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out, nil
}
