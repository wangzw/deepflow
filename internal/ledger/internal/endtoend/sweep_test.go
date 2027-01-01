package endtoend

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// walkSweepCall applies walkSweepBook's checks to one call through the tap
// and returns what failed. A call that failed is not swept: it wrote nothing.
// For a write whose scope has Closure, every derive function is called on the
// Book the tap recorded and on derive.Apply of it with the write's Writes; for
// any write, Apply, Compare and ChangedItems are (C-10(2)).
func walkSweepCall(c tapped) []error {
	if c.LoadErr != nil {
		return []error{fmt.Errorf("loading the scope: %w", c.LoadErr)}
	}
	if c.Err != nil {
		return nil
	}
	before, w := c.Book, c.Applied.Writes
	after, err := derive.Apply(before, w)
	if err != nil {
		return []error{fmt.Errorf("Apply: %w", err)}
	}
	var errs []error
	if _, err := derive.Compare(before, after, w); err != nil {
		errs = append(errs, fmt.Errorf("Compare: %w", err))
	}
	if _, err := derive.ChangedItems(before, w); err != nil {
		errs = append(errs, fmt.Errorf("ChangedItems: %w", err))
	}
	if !c.Scope.Closure {
		return errs
	}
	var created []ids.ItemID
	for _, rec := range w.Items {
		created = append(created, rec.ID)
	}
	for _, e := range walkSweepBook(before, c.Scope, nil) {
		errs = append(errs, fmt.Errorf("on the Book before the write: %w", e))
	}
	for _, e := range walkSweepBook(after, c.Scope, created) {
		errs = append(errs, fmt.Errorf("on the Book after the write: %w", e))
	}
	return errs
}

// walkSweepBook calls the derive functions for the items a scope with Closure
// reaches in b and returns each error. S0 are the items scope names directly
// or through a named record, and created, on a Book after a write, the items
// the write created. The calls are those listed in derive's package comment
// and the comment of model.Scope.Closure: Status and StatusEvent for every
// item of b; ItemView and Attributes for S0; Plans for every unit and task of
// S0; Verdict for every task of S0 and for the tasks of the units of S0 and
// of the units of S0's work items; Value for every constraint whose waiting
// item is in S0, and every constraint not removed whose waiting item is in
// tier 1; StartableAt for every unit of S0.
func walkSweepBook(b *model.Book, scope model.Scope, created []ids.ItemID) []error {
	s := &walkSweeper{b: b}
	s0 := s.direct(scope, created)
	s.statuses()
	for _, id := range s0 {
		s.call("ItemView", id, func() error { _, err := derive.ItemView(b, id); return err })
		s.call("Attributes", id, func() error { _, err := derive.Attributes(b, id); return err })
		switch b.Items[id].Kind {
		case ledger.ItemUnit:
			s.call("Plans", id, func() error { _, err := derive.Plans(b, id); return err })
			s.call("StartableAt", id, func() error { _, _, err := derive.StartableAt(b, id); return err })
		case ledger.ItemTask:
			s.call("Plans", id, func() error { _, err := derive.Plans(b, id); return err })
		}
	}
	tasks := s.tasks(s0)
	for _, id := range tasks {
		s.call("Verdict", id, func() error { _, err := derive.Verdict(b, id); return err })
	}
	s.values(s0, tasks)
	return s.errs
}

// walkSweeper collects the errors of one walkSweepBook.
type walkSweeper struct {
	b    *model.Book
	errs []error
}

func (s *walkSweeper) call(fn string, id ids.ItemID, f func() error) {
	if err := f(); err != nil {
		s.errs = append(s.errs, fmt.Errorf("%s(%s): %w", fn, id, err))
	}
}

// fail adds an error for a record the scope names and the Book lacks.
func (s *walkSweeper) fail(format string, args ...any) {
	s.errs = append(s.errs, fmt.Errorf("%w: "+format, append([]any{derive.ErrIncomplete}, args...)...))
}

// direct returns S0 in ascending order: the items scope names, the items of
// the events, holds, submissions, decisions and pending items it names, and
// created.
func (s *walkSweeper) direct(scope model.Scope, created []ids.ItemID) []ids.ItemID {
	set := map[ids.ItemID]bool{}
	for _, id := range slices.Concat(scope.Items, created) {
		set[id] = true
	}
	byEvent := map[ids.EventID]ids.ItemID{}
	for item, events := range s.b.Events {
		for _, e := range events {
			byEvent[e.ID] = item
		}
	}
	for _, id := range scope.Events {
		if item, ok := byEvent[id]; ok {
			set[item] = true
		} else {
			s.fail("event %q named by the scope", id)
		}
	}
	for _, id := range scope.Holds {
		if h, ok := s.b.Holds[id]; ok {
			set[h.Item] = true
		} else {
			s.fail("hold %q named by the scope", id)
		}
	}
	for _, id := range scope.Submissions {
		if sub, ok := s.b.Submissions[id]; ok {
			set[sub.Unit] = true
		} else {
			s.fail("submission %q named by the scope", id)
		}
	}
	for _, id := range scope.Decisions {
		if d, ok := s.b.Decisions[id]; ok {
			if d.Item != "" {
				set[d.Item] = true
			}
		} else {
			s.fail("decision %q named by the scope", id)
		}
	}
	for _, id := range scope.Pendings {
		if p, ok := s.b.Pendings[id]; ok {
			if p.Subject.Item != "" {
				set[p.Subject.Item] = true
			}
		} else {
			s.fail("pending item %q named by the scope", id)
		}
	}
	out := make([]ids.ItemID, 0, len(set))
	for id := range set {
		if _, ok := s.b.Items[id]; ok {
			out = append(out, id)
		} else {
			s.fail("item %q of S0", id)
		}
	}
	slices.Sort(out)
	return out
}

func (s *walkSweeper) statuses() {
	for _, id := range slices.Sorted(maps.Keys(s.b.Items)) {
		s.call("Status", id, func() error { _, err := derive.Status(s.b, id); return err })
		s.call("StatusEvent", id, func() error { _, _, err := derive.StatusEvent(s.b, id); return err })
	}
}

// tasks returns the tasks among s0 and the tasks T, in ascending order: the
// task of each unit of s0 and of the unit of each work item of s0.
func (s *walkSweeper) tasks(s0 []ids.ItemID) []ids.ItemID {
	set := map[ids.ItemID]bool{}
	for _, id := range s0 {
		rec := s.b.Items[id]
		unit := rec
		switch rec.Kind {
		case ledger.ItemTask:
			set[id] = true
			continue
		case ledger.ItemWorkItem:
			unit = s.b.Items[rec.Parent]
		}
		if task, ok := s.b.Items[unit.Parent]; ok && task.Kind == ledger.ItemTask {
			set[task.ID] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// values calls Value for the constraints of the waiting items of S0 and, for
// those not removed, of tier 1: the items with a constraint on an item of S0,
// on a work item under one or on a task of tasks, and the items with an
// unreleased hold naming an item of S0.
func (s *walkSweeper) values(s0, tasks []ids.ItemID) {
	reached := map[ids.ItemID]bool{}
	for _, id := range slices.Concat(s0, tasks) {
		reached[id] = true
	}
	for id, rec := range s.b.Items {
		if rec.Kind == ledger.ItemWorkItem && slices.Contains(s0, rec.Parent) {
			reached[id] = true
		}
	}
	tier1 := map[ids.ItemID]bool{}
	for _, c := range s.b.Constraints {
		if c.Removed == nil && reached[c.Key.Counterpart] {
			tier1[c.Key.Waiting] = true
		}
	}
	for _, h := range s.b.Holds {
		if h.Released == nil && slices.Contains(s0, h.Counterpart) {
			tier1[h.Item] = true
		}
	}
	for _, c := range s.b.Constraints {
		if slices.Contains(s0, c.Key.Waiting) || (tier1[c.Key.Waiting] && c.Removed == nil) {
			s.call("Value", c.Key.Waiting, func() error { _, err := derive.Value(s.b, c); return err })
		}
	}
}

// walkIncomplete reports whether any of errs wraps derive.ErrIncomplete.
func walkIncomplete(errs []error) bool {
	return slices.ContainsFunc(errs, func(err error) bool { return errors.Is(err, derive.ErrIncomplete) })
}
