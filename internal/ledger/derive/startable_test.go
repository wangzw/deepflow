package derive

import (
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// hold places a hold on the item.
func (f *fixture) hold(item ids.ItemID) ids.HoldID {
	id := ids.HoldID(f.nextID("hold"))
	f.book.Holds[id] = ledger.HoldRecord{
		ID: id, Item: item, Reason: "waiting-for-user", PlacedAt: f.tick(), PlacedBy: fixtureEngine,
	}
	return id
}

// release releases the hold and returns when.
func (f *fixture) release(id ids.HoldID) time.Time {
	h := f.book.Holds[id]
	h.Released = &ledger.Removal{At: f.tick(), By: fixtureEngine, Reason: "answered"}
	f.book.Holds[id] = h
	return h.Released.At
}

// checkStartable checks StartableAt of the unit on b and on b with events
// reversed.
func checkStartable(t *testing.T, b *model.Book, unit ids.ItemID, want time.Time, wantOK bool, when string) {
	t.Helper()
	for _, book := range []*model.Book{b, reversed(b)} {
		got, ok, err := StartableAt(book, unit)
		if err != nil || ok != wantOK || !got.Equal(want) {
			t.Errorf("%s: StartableAt(%s) = %s, %t, %v; want %s, %t",
				when, unit, got.Format(time.TimeOnly), ok, err, want.Format(time.TimeOnly), wantOK)
		}
	}
}

// startableFixture builds task-t with units unit-u, unit-v and unit-x, where
// unit-u's plan version 1 is current; it returns when version 1 took effect.
func startableFixture() (*fixture, time.Time) {
	f := newFixture()
	f.task("task-t")
	f.unit("unit-u", "task-t")
	f.unit("unit-v", "task-t")
	f.unit("unit-x", "task-t")
	f.plan("unit-u", 1)
	return f, f.event("unit-u", ledger.PlanActivated{Version: 1}).At
}

// TestStartableAt checks when a unit can start: each condition failing on its
// own, the latest time winning, removals of met and unmet constraints, deleted
// events giving back the earlier time, holds and newer plan versions.
func TestStartableAt(t *testing.T) {
	const u, v, x = ids.ItemID("unit-u"), ids.ItemID("unit-v"), ids.ItemID("unit-x")
	var never time.Time
	approvedByV := dependency(u, v, ledger.UntilApproved, ledger.BlocksStart)

	t.Run("plan versions", func(t *testing.T) {
		f := newFixture()
		f.task("task-t")
		f.unit(u, "task-t")
		checkStartable(t, f.book, u, never, false, "without a plan")
		f.plan(u, 1)
		checkStartable(t, f.book, u, never, false, "with version 1 pending")
		activated := f.event(u, ledger.PlanActivated{Version: 1}).At
		checkStartable(t, f.book, u, activated, true, "with version 1 current")
		f.plan(u, 2)
		checkStartable(t, f.book, u, never, false, "with version 2 pending")
		failed := f.event(u, ledger.PlanFailed{Version: 2, Failure: ledger.PlanFailureValidation}).At
		checkStartable(t, f.book, u, failed, true, "after version 2 failed")
		f.plan(u, 3)
		checkStartable(t, f.book, u, never, false, "with version 3 pending")
		invalidated := f.event(u, ledger.PlanInvalidated{Version: 3, Invalidation: ledger.PlanInvalidationWithdrawn}).At
		checkStartable(t, f.book, u, invalidated, true, "after version 3 was withdrawn")
		f.plan(u, 4)
		f.event(u, ledger.PlanFailed{Version: 4, Failure: ledger.PlanFailureComparison})
		activated = f.event(u, ledger.PlanActivated{Version: 4}).At
		checkStartable(t, f.book, u, activated, true, "with version 4 current after it failed")
		f.event(u, ledger.PlanInvalidated{Version: 4, Invalidation: ledger.PlanInvalidationWithdrawn})
		checkStartable(t, f.book, u, never, false, "after the current version was invalidated")
	})

	t.Run("dependencies", func(t *testing.T) {
		f, _ := startableFixture()
		f.constraint(approvedByV, "needs unit-v's interface")
		f.constraint(dependency(u, x, ledger.UntilLanded, ledger.BlocksBoard), "boards after unit-x")
		checkStartable(t, f.book, u, never, false, "before unit-v is submitted")
		f.event(v, submittedP)
		checkStartable(t, f.book, u, never, false, "with unit-v submitted")
		approved := f.event(v, approvedP).At
		checkStartable(t, f.book, u, approved, true, "after unit-v is approved")
		returned := f.event(v, returnedP)
		checkStartable(t, f.book, u, never, false, "after unit-v is returned")
		f.deleteEvent(returned)
		checkStartable(t, f.book, u, approved, true, "after the return is deleted")
		f.event(v, cancelledP)
		checkStartable(t, f.book, u, never, false, "after unit-v is cancelled")
	})

	t.Run("waits", func(t *testing.T) {
		f, _ := startableFixture()
		f.constraint(wait(u, x), "unit-x changes the same code")
		checkStartable(t, f.book, u, never, false, "with unit-x open")
		f.event(x, startedP)
		checkStartable(t, f.book, u, never, false, "with unit-x started")
		landed := f.event(x, landedP).At
		checkStartable(t, f.book, u, landed, true, "after unit-x landed")
	})

	t.Run("holds", func(t *testing.T) {
		f, activated := startableFixture()
		f.hold("task-t")
		checkStartable(t, f.book, u, activated, true, "with a hold on the task only")
		first, second := f.hold(u), f.hold(u)
		checkStartable(t, f.book, u, never, false, "with two holds")
		f.release(second)
		checkStartable(t, f.book, u, never, false, "with one hold released")
		released := f.release(first)
		checkStartable(t, f.book, u, released, true, "with both holds released, the later one last")
	})

	t.Run("the latest time wins", func(t *testing.T) {
		f, _ := startableFixture()
		f.constraint(dependency(u, v, ledger.UntilBoarded, ledger.BlocksStart), "boards after unit-v")
		f.constraint(wait(u, x), "unit-x changes the same code")
		h := f.hold(u)
		f.event(v, boardedP)
		f.event(x, landedP)
		released := f.release(h)
		checkStartable(t, f.book, u, released, true, "after the hold is released last")
		landed := f.event(v, landedP).At
		checkStartable(t, f.book, u, landed, true, "after unit-v lands, reaching its boarding step again")
	})

	t.Run("removals", func(t *testing.T) {
		f := newFixture()
		f.task("task-t")
		f.unit(u, "task-t")
		f.unit(v, "task-t")
		f.unit(x, "task-t")
		f.constraint(approvedByV, "needs unit-v's interface")
		f.event(v, submittedP)
		f.event(v, approvedP)
		f.plan(u, 1)
		activated := f.event(u, ledger.PlanActivated{Version: 1}).At
		checkStartable(t, f.book, u, activated, true, "with the dependency met before the plan")
		f.removeConstraint(approvedByV)
		checkStartable(t, f.book, u, activated, true, "after the met dependency is removed")
		landedByX := f.constraint(dependency(u, x, ledger.UntilLanded, ledger.BlocksStart), "needs unit-x landed")
		checkStartable(t, f.book, u, never, false, "with a dependency on unit-x")
		f.removeConstraint(landedByX)
		removed := f.now
		checkStartable(t, f.book, u, removed, true, "after the unmet dependency is removed")
		f.event(x, landedP)
		checkStartable(t, f.book, u, removed, true, "after unit-x lands once the dependency is removed")
		f.constraint(wait(u, v), "unit-v changes the same code")
		checkStartable(t, f.book, u, never, false, "with a wait for unit-v")
		f.removeConstraint(wait(u, v))
		checkStartable(t, f.book, u, f.now, true, "after the unmet wait is cancelled")
	})

	t.Run("a deleted return before a removal", func(t *testing.T) {
		f, activated := startableFixture()
		f.constraint(approvedByV, "needs unit-v's interface")
		f.event(v, submittedP)
		f.event(v, approvedP)
		returned := f.event(v, returnedP)
		f.removeConstraint(approvedByV)
		removed := f.now
		checkStartable(t, f.book, u, removed, true, "after removing the dependency the return undid")
		f.deleteEvent(returned)
		checkStartable(t, f.book, u, activated, true, "after the return is deleted")
	})

	t.Run("incomplete or not a unit", func(t *testing.T) {
		f, _ := startableFixture()
		f.constraint(dependency(u, "unit-gone", ledger.UntilLanded, ledger.BlocksBoard), "not read")
		if _, _, err := StartableAt(f.book, u); err != nil {
			t.Errorf("StartableAt with a missing counterpart of a board dependency: %v", err)
		}
		f.constraint(dependency(u, "unit-gone", ledger.UntilLanded, ledger.BlocksStart), "read")
		f.removeConstraint(dependency(u, "unit-gone", ledger.UntilLanded, ledger.BlocksStart))
		for _, id := range []ids.ItemID{u, "unit-absent"} {
			if _, _, err := StartableAt(f.book, id); !errors.Is(err, ErrIncomplete) {
				t.Errorf("StartableAt(%s) error = %v, want ErrIncomplete", id, err)
			}
		}
		if _, _, err := StartableAt(f.book, "task-t"); err == nil || errors.Is(err, ErrIncomplete) {
			t.Errorf("StartableAt(task-t) error = %v, want an error other than ErrIncomplete", err)
		}
	})
}
