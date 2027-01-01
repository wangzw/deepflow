package derive

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// ItemView returns the item with its derived values: its status and since
// when, whether it was ever reopened, its issue and the task it belongs to.
func ItemView(b *model.Book, id ids.ItemID) (ledger.Item, error) {
	rec, err := record(b, id)
	if err != nil {
		return ledger.Item{}, err
	}
	view := ledger.Item{ItemRecord: rec}
	if view.Task, err = taskOf(b, rec); err != nil {
		return ledger.Item{}, err
	}
	found := false
	for _, e := range liveEvents(b, id) {
		if e.Kind.ChangesStatus() {
			view.Status, view.StatusSince, found = statusOf(e.Kind), e.At, true
		}
		if e.Kind == ledger.EventReopened {
			view.Reopened = true
		}
		if p, ok := e.Payload.(ledger.IssueLinked); ok {
			issue := p.Issue
			view.Issue = &issue
		}
	}
	if !found {
		return ledger.Item{}, noStatusEvent(id)
	}
	return view, nil
}

// Status returns the item's current status. It reads only the item's record
// and events.
func Status(b *model.Book, id ids.ItemID) (ledger.Status, error) {
	e, ok, err := StatusEvent(b, id)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", noStatusEvent(id)
	}
	return statusOf(e.Kind), nil
}

// StatusEvent returns the item's latest live status-changing event, false when
// it has none.
func StatusEvent(b *model.Book, id ids.ItemID) (ledger.EventRecord, bool, error) {
	if _, err := record(b, id); err != nil {
		return ledger.EventRecord{}, false, err
	}
	var latest ledger.EventRecord
	found := false
	for _, e := range b.Events[id] {
		if e.Deleted == nil && e.Kind.ChangesStatus() && (!found || e.Seq > latest.Seq) {
			latest, found = e, true
		}
	}
	return latest, found, nil
}

// Attributes returns the attributes of the item that UpdateItem changes, its
// live dependencies in the order of ledger.Reader.Constraints, whatever the
// order of Book.Constraints.
func Attributes(b *model.Book, id ids.ItemID) (ledger.ItemAttributes, error) {
	rec, err := record(b, id)
	if err != nil {
		return ledger.ItemAttributes{}, err
	}
	attrs := ledger.ItemAttributes{Title: rec.Title}
	if t := rec.Task; t != nil {
		attrs.Scope, attrs.DoneCriteria = t.Scope, t.DoneCriteria
	}
	if u := rec.Unit; u != nil {
		attrs.Priority, attrs.Urgent, attrs.Theme, attrs.IntroducedBy = u.Priority, u.Urgent, u.Theme, u.IntroducedBy
	}
	var live []ledger.ConstraintRecord
	for _, c := range b.Constraints {
		if c.Key.Kind == ledger.ConstraintDependency && c.Key.Waiting == id && c.Removed == nil {
			live = append(live, c)
		}
	}
	slices.SortFunc(live, byReaderKey)
	for _, c := range live {
		attrs.Dependencies = append(attrs.Dependencies, ledger.DependencySpec{
			On: c.Key.Counterpart, Until: c.Key.Until, Blocks: c.Key.Blocks, Reason: c.Reason,
		})
	}
	return attrs, nil
}

// byReaderKey orders constraints as ledger.Reader.Constraints lists them.
func byReaderKey(x, y ledger.ConstraintRecord) int {
	a, b := x.Key, y.Key
	return cmp.Or(
		cmp.Compare(a.Waiting, b.Waiting), cmp.Compare(a.Counterpart, b.Counterpart), cmp.Compare(a.Kind, b.Kind),
		cmp.Compare(a.Until, b.Until), cmp.Compare(a.Blocks, b.Blocks), x.RegisteredAt.Compare(y.RegisteredAt),
	)
}

func record(b *model.Book, id ids.ItemID) (ledger.ItemRecord, error) {
	rec, ok := b.Items[id]
	if !ok {
		return ledger.ItemRecord{}, missing(ledger.RecordKindItem, string(id))
	}
	return rec, nil
}

func taskOf(b *model.Book, rec ledger.ItemRecord) (ids.ItemID, error) {
	switch rec.Kind {
	case ledger.ItemTask:
		return rec.ID, nil
	case ledger.ItemUnit:
		_, err := record(b, rec.Parent)
		return rec.Parent, err
	case ledger.ItemWorkItem:
		unit, err := record(b, rec.Parent)
		if err == nil {
			_, err = record(b, unit.Parent)
		}
		return unit.Parent, err
	}
	return "", fmt.Errorf("derive: item %q has unknown kind %q", rec.ID, rec.Kind)
}

func liveEvents(b *model.Book, id ids.ItemID) []ledger.EventRecord {
	var live []ledger.EventRecord
	for _, e := range b.Events[id] {
		if e.Deleted == nil {
			live = append(live, e)
		}
	}
	slices.SortFunc(live, bySeq)
	return live
}

func bySeq(x, y ledger.EventRecord) int { return cmp.Compare(x.Seq, y.Seq) }

func statusOf(k ledger.EventKind) ledger.Status {
	switch k {
	case ledger.EventStarted:
		return ledger.StatusStarted
	case ledger.EventLanded:
		return ledger.StatusLanded
	case ledger.EventCompleted:
		return ledger.StatusCompleted
	case ledger.EventCancelled:
		return ledger.StatusCancelled
	}
	return ledger.StatusRegistered
}

func noStatusEvent(id ids.ItemID) error {
	return fmt.Errorf("%w: live status-changing event of item %q", ErrIncomplete, id)
}
