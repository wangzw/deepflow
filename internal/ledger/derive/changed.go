package derive

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// ChangedItems returns the items whose records w changes, each once, in
// ascending order of identifier; nil when w.Duplicate is set or w changes no
// item. They are the items of the events w adds, deletes, sizes or corrects,
// of the items it creates or updates and of the holds and plan versions it
// writes; the waiting items of the dependencies and waits it writes; the
// units of the submissions it registers or repoints; and the items of the
// decisions and pending items it writes, when they have one.
//
// b is the Book before or after w. An event, hold, submission, decision or
// pending item that a row of w updates and b does not hold returns an error
// wrapping ErrIncomplete.
func ChangedItems(b *model.Book, w model.Writes) ([]ids.ItemID, error) {
	if w.Duplicate != (ledger.RecordRef{}) {
		return nil, nil
	}
	c := changed{b: b}
	for _, r := range w.Items {
		c.add(r.ID)
	}
	for _, u := range w.ItemUpdates {
		c.add(u.New.ID)
	}
	for _, e := range w.Events {
		c.add(e.Item)
	}
	for _, d := range w.Deletions {
		c.event(d.Event)
	}
	for _, s := range w.Sizes {
		c.event(s.Event)
	}
	for _, r := range w.Constraints {
		c.add(r.Key.Waiting)
	}
	for _, r := range w.ConstraintReasons {
		c.add(r.Key.Waiting)
	}
	for _, r := range w.ConstraintRemovals {
		c.add(r.Key.Waiting)
	}
	for _, h := range w.Holds {
		c.add(h.Item)
	}
	for _, u := range w.HoldUpdates {
		lookup(&c, b.Holds, ledger.RecordKindHold, u.Hold, holdItem)
	}
	for _, r := range w.HoldReleases {
		lookup(&c, b.Holds, ledger.RecordKindHold, r.Hold, holdItem)
	}
	for _, v := range w.PlanVersions {
		c.add(v.Item)
	}
	for _, s := range w.Submissions {
		c.add(s.Unit)
	}
	for _, r := range w.Repoints {
		lookup(&c, b.Submissions, ledger.RecordKindSubmission, r.Submission, submissionUnit)
	}
	for _, d := range w.Decisions {
		c.add(d.Item)
	}
	for _, r := range w.Corrections {
		if r.Event != "" {
			c.event(r.Event)
		}
		if r.Decision != "" {
			lookup(&c, b.Decisions, ledger.RecordKindDecision, r.Decision, decisionItem)
		}
	}
	for _, p := range w.Pendings {
		c.add(p.Subject.Item)
	}
	for _, n := range w.PendingNotes {
		lookup(&c, b.Pendings, ledger.RecordKindPending, n.Pending, pendingItem)
	}
	for _, a := range w.PendingAnswers {
		lookup(&c, b.Pendings, ledger.RecordKindPending, a.Pending, pendingItem)
	}
	for _, r := range w.PendingWithdrawals {
		lookup(&c, b.Pendings, ledger.RecordKindPending, r.Pending, pendingItem)
	}
	if c.err != nil {
		return nil, c.err
	}
	slices.Sort(c.items)
	return slices.Compact(c.items), nil
}

// changed collects items and keeps the first lookup error.
type changed struct {
	b     *model.Book
	items []ids.ItemID
	err   error
}

func (c *changed) add(id ids.ItemID) {
	if id != "" {
		c.items = append(c.items, id)
	}
}

func (c *changed) event(id ids.EventID) {
	item, _, err := findEvent(c.b, id)
	if err != nil && c.err == nil {
		c.err = err
	}
	c.add(item)
}

func lookup[K ~string, V any](c *changed, m map[K]V, kind ledger.RecordKind, id K, item func(V) ids.ItemID) {
	v, ok := m[id]
	if !ok {
		if c.err == nil {
			c.err = missing(kind, string(id))
		}
		return
	}
	c.add(item(v))
}

func holdItem(h ledger.HoldRecord) ids.ItemID { return h.Item }

func submissionUnit(s ledger.SubmissionRecord) ids.ItemID { return s.Unit }

func decisionItem(d ledger.DecisionRecord) ids.ItemID { return d.Item }

func pendingItem(p ledger.PendingRecord) ids.ItemID { return p.Subject.Item }
