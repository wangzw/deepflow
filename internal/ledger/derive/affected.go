package derive

import (
	"cmp"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// comparer is one Compare call. It keeps the first error it meets.
type comparer struct {
	before, after *model.Book
	w             model.Writes
	// moved are the items whose derived values w can change: the items it
	// creates, the items whose events it adds or deletes and the
	// counterparts of the dependencies and waits it adds or removes.
	created, moved map[ids.ItemID]bool
	// last is, per item, the event with the highest Seq that w adds or
	// deletes.
	last    map[ids.ItemID]ledger.EventRecord
	updated map[ids.ItemID]bool
	changes []ledger.Change
	err     error
}

func newComparer(before, after *model.Book, w model.Writes) *comparer {
	c := &comparer{
		before: before, after: after, w: w,
		created: map[ids.ItemID]bool{}, moved: map[ids.ItemID]bool{},
		last: map[ids.ItemID]ledger.EventRecord{}, updated: map[ids.ItemID]bool{},
	}
	for _, r := range w.Items {
		c.created[r.ID], c.moved[r.ID] = true, true
	}
	for _, e := range w.Events {
		c.touch(e)
	}
	for _, d := range w.Deletions {
		if e, ok := c.event(d.Event); ok {
			c.touch(e)
		}
	}
	for _, r := range w.Constraints {
		c.moved[r.Key.Counterpart] = true
	}
	for _, r := range w.ConstraintRemovals {
		c.moved[r.Key.Counterpart] = true
	}
	return c
}

func (c *comparer) touch(e ledger.EventRecord) {
	c.moved[e.Item] = true
	if l, ok := c.last[e.Item]; !ok || e.Seq > l.Seq {
		c.last[e.Item] = e
	}
}

// affectedConstraints returns the live constraints after w whose counterpart
// is moved or is a work item under a moved unit, ordered by key.
func (c *comparer) affectedConstraints() []ledger.ConstraintRecord {
	var out []ledger.ConstraintRecord
	for _, r := range c.after.Constraints {
		cp := c.after.Items[r.Key.Counterpart]
		if r.Removed == nil && (c.moved[r.Key.Counterpart] || cp.Kind == ledger.ItemWorkItem && c.moved[cp.Parent]) {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(x, y ledger.ConstraintRecord) int {
		a, b := x.Key, y.Key
		return cmp.Or(
			cmp.Compare(a.Waiting, b.Waiting), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Counterpart, b.Counterpart),
			cmp.Compare(a.Until, b.Until), cmp.Compare(a.Blocks, b.Blocks),
		)
	})
	return out
}

// affectedHolds returns the holds not released after w whose counterpart is
// moved, ordered by identifier.
func (c *comparer) affectedHolds() []ledger.HoldRecord {
	var out []ledger.HoldRecord
	for _, h := range c.after.Holds {
		if h.Released == nil && h.Counterpart != "" && c.moved[h.Counterpart] {
			out = append(out, h)
		}
	}
	slices.SortFunc(out, func(x, y ledger.HoldRecord) int { return cmp.Compare(x.ID, y.ID) })
	return out
}

// affectedTasks returns the tasks of the moved units, ordered by identifier.
func (c *comparer) affectedTasks() []ids.ItemID {
	var out []ids.ItemID
	for id := range c.moved {
		if rec := c.after.Items[id]; rec.Kind == ledger.ItemUnit {
			out = append(out, rec.Parent)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// statusBefore returns the item's status before w, empty for an item w
// creates.
func (c *comparer) statusBefore(id ids.ItemID) ledger.Status {
	if c.created[id] {
		return ""
	}
	return c.status(c.before, id)
}

func (c *comparer) status(b *model.Book, id ids.ItemID) ledger.Status {
	s, err := Status(b, id)
	c.fail(err)
	return s
}

// event returns the event of the Book before w.
func (c *comparer) event(id ids.EventID) (ledger.EventRecord, bool) {
	e, err := applier{b: c.before}.event(id)
	if err != nil {
		c.fail(err)
		return ledger.EventRecord{}, false
	}
	return *e, true
}

func (c *comparer) fail(err error) {
	if c.err == nil {
		c.err = err
	}
}
