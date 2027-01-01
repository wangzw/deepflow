package derive

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestStateWalkthrough checks that every transition of the state diagram, and
// the deletion of an ending event, gives the status the diagram shows, with
// its start, whether the item was reopened and the item's task.
func TestStateWalkthrough(t *testing.T) {
	const deleteLast ledger.EventKind = "delete-last"
	const (
		registered = ledger.StatusRegistered
		started    = ledger.StatusStarted
		landed     = ledger.StatusLanded
		completed  = ledger.StatusCompleted
		cancelled  = ledger.StatusCancelled
	)
	type kinds = []ledger.EventKind
	cases := []struct {
		name  string
		kind  ledger.ItemKind
		steps kinds
		want  []ledger.Status
	}{
		{"task completes", ledger.ItemTask, kinds{ledger.EventCompleted}, []ledger.Status{completed}},
		{"completed task reopens", ledger.ItemTask, kinds{ledger.EventCompleted, ledger.EventReopened}, []ledger.Status{completed, registered}},
		{"cancelled task reopens", ledger.ItemTask, kinds{ledger.EventCancelled, ledger.EventReopened}, []ledger.Status{cancelled, registered}},
		{"reopened task completes again", ledger.ItemTask, kinds{ledger.EventCompleted, ledger.EventReopened, ledger.EventCompleted}, []ledger.Status{completed, registered, completed}},
		{"task completion deleted", ledger.ItemTask, kinds{ledger.EventCompleted, deleteLast}, []ledger.Status{completed, registered}},
		{"unit lands", ledger.ItemUnit, kinds{ledger.EventStarted, ledger.EventLanded}, []ledger.Status{started, landed}},
		{"unit stays started through review and boarding", ledger.ItemUnit, kinds{ledger.EventStarted, ledger.EventReworked, ledger.EventBoarded, ledger.EventUnboarded}, []ledger.Status{started, started, started, started}},
		{"unit completes without commits", ledger.ItemUnit, kinds{ledger.EventStarted, ledger.EventCompleted}, []ledger.Status{started, completed}},
		{"unit cancelled before start", ledger.ItemUnit, kinds{ledger.EventCancelled}, []ledger.Status{cancelled}},
		{"unit cancelled after start", ledger.ItemUnit, kinds{ledger.EventStarted, ledger.EventCancelled}, []ledger.Status{started, cancelled}},
		{"unit cancellation deleted", ledger.ItemUnit, kinds{ledger.EventStarted, ledger.EventCancelled, deleteLast}, []ledger.Status{started, cancelled, started}},
		{"work item completes", ledger.ItemWorkItem, kinds{ledger.EventStarted, ledger.EventCompleted}, []ledger.Status{started, completed}},
		{"work item completes directly", ledger.ItemWorkItem, kinds{ledger.EventCompleted}, []ledger.Status{completed}},
		{"work item started again", ledger.ItemWorkItem, kinds{ledger.EventStarted, ledger.EventCompleted, ledger.EventStarted}, []ledger.Status{started, completed, started}},
		{"work item cancelled", ledger.ItemWorkItem, kinds{ledger.EventStarted, ledger.EventCancelled}, []ledger.Status{started, cancelled}},
		{"work item completion deleted", ledger.ItemWorkItem, kinds{ledger.EventCompleted, deleteLast}, []ledger.Status{completed, registered}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture()
			f.task("task-t")
			f.unit("unit-u", "task-t")
			f.workItem("work-w", "unit-u")
			id := map[ledger.ItemKind]ids.ItemID{ledger.ItemTask: "task-t", ledger.ItemUnit: "unit-u", ledger.ItemWorkItem: "work-w"}[c.kind]
			history := []ledger.EventRecord{f.book.Events[id][0]}
			checkStatus(t, f.book, id, registered, history)
			for i, k := range c.steps {
				if k == deleteLast {
					f.deleteEvent(history[len(history)-1])
					history = history[:len(history)-1]
				} else {
					e := f.event(id, ledger.PayloadFor(k))
					if k.ChangesStatus() {
						history = append(history, e)
					}
				}
				checkStatus(t, f.book, id, c.want[i], history)
			}
		})
	}

	t.Run("issue of the latest issue-linked", func(t *testing.T) {
		f := newFixture()
		f.task("task-t")
		view, err := ItemView(f.book, "task-t")
		if err != nil || view.Issue != nil {
			t.Fatalf("ItemView before any issue = %+v, %v; want no issue", view.Issue, err)
		}
		f.event("task-t", ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-1", Link: "https://example.test/1"}})
		f.event("task-t", ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-2", Link: "https://example.test/2"}})
		for _, b := range []*model.Book{f.book, reversed(f.book)} {
			view, err = ItemView(b, "task-t")
			if err != nil || view.Issue == nil || view.Issue.Ref != "issue-2" {
				t.Errorf("ItemView.Issue = %+v, %v; want issue-2", view.Issue, err)
			}
		}
	})
}

// checkStatus checks the derived status of the item against want and the
// live status-changing events in history, on b and on b with events reversed.
func checkStatus(t *testing.T, b *model.Book, id ids.ItemID, want ledger.Status, history []ledger.EventRecord) {
	t.Helper()
	latest := history[len(history)-1]
	reopened := slices.ContainsFunc(history, func(e ledger.EventRecord) bool { return e.Kind == ledger.EventReopened })
	for _, book := range []*model.Book{b, reversed(b)} {
		view, err := ItemView(book, id)
		if err != nil {
			t.Fatalf("ItemView(%s): %v", id, err)
		}
		if view.Status != want || !view.StatusSince.Equal(latest.At) || view.Reopened != reopened || view.Task != "task-t" {
			t.Errorf("ItemView(%s) = status %s since %s, reopened %t, task %s; want %s since %s, reopened %t, task task-t",
				id, view.Status, view.StatusSince, view.Reopened, view.Task, want, latest.At, reopened)
		}
		if s, err := Status(book, id); s != want || err != nil {
			t.Errorf("Status(%s) = %s, %v; want %s", id, s, err, want)
		}
		if e, ok, err := StatusEvent(book, id); e.ID != latest.ID || !ok || err != nil {
			t.Errorf("StatusEvent(%s) = %s, %t, %v; want %s", id, e.ID, ok, err, latest.ID)
		}
	}
}

// TestItemViewIncomplete checks that an item, a parent or a status-changing
// event the Book lacks gives ErrIncomplete.
func TestItemViewIncomplete(t *testing.T) {
	build := func() *model.Book {
		f := newFixture()
		f.task("task-t")
		f.unit("unit-u", "task-t")
		f.workItem("work-w", "unit-u")
		return f.book
	}
	cases := []struct {
		name string
		drop func(b *model.Book)
		item ids.ItemID
	}{
		{"missing item", func(*model.Book) {}, "item-absent"},
		{"missing task of a unit", func(b *model.Book) { delete(b.Items, "task-t") }, "unit-u"},
		{"missing unit of a work item", func(b *model.Book) { delete(b.Items, "unit-u") }, "work-w"},
		{"missing task of a work item", func(b *model.Book) { delete(b.Items, "task-t") }, "work-w"},
		{"missing events", func(b *model.Book) { delete(b.Events, "unit-u") }, "unit-u"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := build()
			c.drop(b)
			if _, err := ItemView(b, c.item); !errors.Is(err, ErrIncomplete) {
				t.Errorf("ItemView(%s) error = %v, want ErrIncomplete", c.item, err)
			}
		})
	}

	t.Run("every function on a missing item", func(t *testing.T) {
		b := build()
		calls := map[string]func() error{
			"Status":      func() error { _, err := Status(b, "item-absent"); return err },
			"StatusEvent": func() error { _, _, err := StatusEvent(b, "item-absent"); return err },
			"Attributes":  func() error { _, err := Attributes(b, "item-absent"); return err },
			"Plans":       func() error { _, err := Plans(b, "item-absent"); return err },
			"Verdict":     func() error { _, err := Verdict(b, "item-absent"); return err },
		}
		for name, call := range calls {
			if err := call(); !errors.Is(err, ErrIncomplete) {
				t.Errorf("%s error = %v, want ErrIncomplete", name, err)
			}
		}
	})

	t.Run("status without events", func(t *testing.T) {
		b := build()
		delete(b.Events, "unit-u")
		if _, err := Status(b, "unit-u"); !errors.Is(err, ErrIncomplete) {
			t.Errorf("Status error = %v, want ErrIncomplete", err)
		}
		if _, ok, err := StatusEvent(b, "unit-u"); ok || err != nil {
			t.Errorf("StatusEvent = %t, %v; want false, nil", ok, err)
		}
	})
}

// TestAttributes checks the attributes of a task, a unit and a work item, and
// that only the item's live dependencies are listed, in key order.
func TestAttributes(t *testing.T) {
	f := newFixture()
	f.task("task-t")
	f.unit("unit-u", "task-t")
	f.unit("unit-v", "task-t")
	f.workItem("work-w", "unit-v")
	task := f.book.Items["task-t"]
	task.Task.Scope, task.Task.DoneCriteria = "the scope", "the done criteria"
	unit := f.book.Items["unit-v"]
	unit.Unit.Priority, unit.Unit.Urgent, unit.Unit.Theme = ledger.PriorityHigh, true, true
	unit.Unit.IntroducedBy = &ledger.IntroducedBy{Units: []ids.ItemID{"unit-u"}}
	board := f.constraint(dependency("unit-v", "unit-u", ledger.UntilBoarded, ledger.BlocksBoard), "boards after unit-u")
	start := f.constraint(dependency("unit-v", "unit-u", ledger.UntilApproved, ledger.BlocksStart), "uses unit-u's code")
	f.removeConstraint(f.constraint(dependency("unit-v", "unit-u", ledger.UntilLanded, ledger.BlocksStart), "removed"))
	f.constraint(wait("unit-v", "unit-u"), "a wait is no dependency")
	work := f.constraint(dependency("work-w", "unit-u", ledger.UntilLanded, ledger.BlocksStart), "needs unit-u landed")

	spec := func(k ledger.ConstraintKey, reason string) ledger.DependencySpec {
		return ledger.DependencySpec{On: k.Counterpart, Until: k.Until, Blocks: k.Blocks, Reason: reason}
	}
	want := map[ids.ItemID]ledger.ItemAttributes{
		"task-t": {Title: "title of task-t", Scope: "the scope", DoneCriteria: "the done criteria"},
		"unit-v": {
			Title: "title of unit-v", Priority: ledger.PriorityHigh, Urgent: true, Theme: true,
			IntroducedBy: unit.Unit.IntroducedBy,
			Dependencies: []ledger.DependencySpec{spec(start, "uses unit-u's code"), spec(board, "boards after unit-u")},
		},
		"unit-u": {Title: "title of unit-u", Priority: ledger.PriorityNormal},
		"work-w": {Title: "title of work-w", Dependencies: []ledger.DependencySpec{spec(work, "needs unit-u landed")}},
	}
	for id, w := range want {
		got, err := Attributes(f.book, id)
		if err != nil || !reflect.DeepEqual(got, w) {
			t.Errorf("Attributes(%s) = %+v, %v; want %+v", id, got, err, w)
		}
	}
}

// TestAttributesKeyOrder checks that the Book Apply appends a dependency to
// and the Book Load reads back in key order give the same attributes: two
// UpdateItem writes add unit-a's dependency on unit-c, then on unit-b.
func TestAttributesKeyOrder(t *testing.T) {
	f := newFixture()
	f.task("task-t")
	f.unit("unit-a", "task-t")
	f.unit("unit-b", "task-t")
	f.unit("unit-c", "task-t")
	applied := f.book
	for _, on := range []ids.ItemID{"unit-c", "unit-b"} {
		w := model.Writes{Constraints: []ledger.ConstraintRecord{{
			Key:          dependency("unit-a", on, ledger.UntilStarted, ledger.BlocksStart),
			Reason:       "needs " + string(on),
			RegisteredAt: f.tick(), RegisteredBy: fixtureEngine,
		}}}
		var err error
		if applied, err = Apply(applied, w); err != nil {
			t.Fatalf("Apply(dependency on %s): %v", on, err)
		}
	}
	if got := applied.Constraints; len(got) != 2 || got[0].Key.Counterpart != "unit-c" {
		t.Fatalf("Apply's constraints = %+v; want unit-c's dependency, then unit-b's", got)
	}
	reloaded := *applied
	reloaded.Constraints = []ledger.ConstraintRecord{applied.Constraints[1], applied.Constraints[0]}

	want := []ledger.DependencySpec{
		{On: "unit-b", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "needs unit-b"},
		{On: "unit-c", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "needs unit-c"},
	}
	for name, b := range map[string]*model.Book{"applied": applied, "reloaded": &reloaded} {
		got, err := Attributes(b, "unit-a")
		if err != nil || !slices.Equal(got.Dependencies, want) {
			t.Errorf("Attributes(unit-a) on the %s Book = %+v, %v; want dependencies %+v", name, got.Dependencies, err, want)
		}
	}
}
