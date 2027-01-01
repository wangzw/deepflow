package derive

import (
	"cmp"
	"errors"
	"fmt"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

var (
	startedP    = ledger.Started{}
	submittedP  = ledger.Submitted{Submission: "s1"}
	approvedP   = ledger.Approved{Submission: "s1", Approval: "a1"}
	returnedP   = ledger.Returned{Submission: "s1", ReturnKind: ledger.ReturnKindReview}
	reReturnedP = ledger.Returned{Submission: "s1", ReturnKind: ledger.ReturnKindReReview}
	reworkedP   = ledger.Reworked{}
	boardedP    = ledger.Boarded{Segment: "seg-1"}
	voidedP     = ledger.Voided{Segment: "seg-1"}
	unboardedP  = ledger.Unboarded{Reason: ledger.UnboardReasonWait}
	landedP     = ledger.Landed{}
	completedP  = ledger.Completed{}
	cancelledP  = ledger.Cancelled{}
	reopenedP   = ledger.Reopened{}
)

// checkValue checks Value of c on b and on b with events reversed.
func checkValue(t *testing.T, b *model.Book, c ledger.ConstraintRecord, want ledger.ConstraintValue, when string) {
	t.Helper()
	for _, book := range []*model.Book{b, reversed(b)} {
		if got, err := Value(book, c); err != nil || got != want {
			t.Errorf("%s: Value(%+v) = %q, %v; want %q", when, c.Key, got, err, want)
		}
	}
}

// valueFixture builds task-t with unit-w, which carries the constraints, and
// the counterparts task-c, unit-c and unit-c's work item work-c.
func valueFixture() *fixture {
	f := newFixture()
	f.task("task-t")
	f.unit("unit-w", "task-t")
	f.task("task-c")
	f.unit("unit-c", "task-t")
	f.workItem("work-c", "unit-c")
	return f
}

// TestConstraintValueTable checks a dependency's value through every row of
// the design's table of events that undo a reached step, for every step of
// each counterpart kind, including counterparts that end the wrong way and a
// work item whose unit ended before it completed.
func TestConstraintValueTable(t *testing.T) {
	const unitC, workC, taskC = ids.ItemID("unit-c"), ids.ItemID("work-c"), ids.ItemID("task-c")
	// A step registers p on item on, the counterpart when empty; a nil p
	// deletes the event the step before registered.
	type step struct {
		on   ids.ItemID
		p    ledger.Payload
		want ledger.ConstraintValue
	}
	met, notMet, neverMet := ledger.Met, ledger.NotMet, ledger.NeverMet
	cases := []struct {
		name  string
		on    ids.ItemID
		until ledger.Until
		steps []step
	}{
		{"unit started", unitC, ledger.UntilStarted, []step{
			{p: startedP, want: met}, {p: cancelledP, want: neverMet},
		}},
		{"unit submitted", unitC, ledger.UntilSubmitted, []step{
			{p: submittedP, want: met},
			{p: returnedP, want: notMet},
			{p: approvedP, want: met},
			{p: reReturnedP, want: notMet},
			{p: submittedP, want: met},
			{p: reworkedP, want: notMet},
			{p: submittedP, want: met},
			{p: cancelledP, want: neverMet},
		}},
		{"unit approved, then cancelled", unitC, ledger.UntilApproved, []step{
			{p: submittedP, want: notMet},
			{p: approvedP, want: met},
			{p: reReturnedP, want: notMet},
			{want: met},
			{p: returnedP, want: notMet},
			{p: approvedP, want: met},
			{p: reworkedP, want: notMet},
			{p: submittedP, want: notMet},
			{p: approvedP, want: met},
			{p: cancelledP, want: neverMet},
		}},
		{"unit boarded, landing by other commits", unitC, ledger.UntilBoarded, []step{
			{p: approvedP, want: notMet},
			{p: boardedP, want: met},
			{p: voidedP, want: notMet},
			{p: boardedP, want: met},
			{p: unboardedP, want: notMet},
			{p: boardedP, want: met},
			{p: reReturnedP, want: notMet},
			{p: boardedP, want: met},
			{p: reworkedP, want: notMet},
			{p: ledger.Landed{ByOtherCommits: true}, want: met},
		}},
		{"unit boarded, then cancelled", unitC, ledger.UntilBoarded, []step{
			{p: boardedP, want: met},
			{p: returnedP, want: notMet},
			{p: boardedP, want: met},
			{p: cancelledP, want: neverMet},
		}},
		{"unit landed", unitC, ledger.UntilLanded, []step{
			{p: boardedP, want: notMet}, {p: landedP, want: met},
		}},
		{"unit landed, but completed without commits", unitC, ledger.UntilLanded, []step{
			{p: startedP, want: notMet}, {p: completedP, want: neverMet},
		}},
		{"unit completed", unitC, ledger.UntilCompleted, []step{
			{p: startedP, want: notMet}, {p: completedP, want: met},
		}},
		{"unit completed, but landed with commits", unitC, ledger.UntilCompleted, []step{
			{p: boardedP, want: notMet}, {p: landedP, want: neverMet},
		}},
		{"work item started", workC, ledger.UntilStarted, []step{
			{p: startedP, want: met},
			{p: completedP, want: met},
			{p: startedP, want: met},
			{p: cancelledP, want: neverMet},
		}},
		{"work item completed", workC, ledger.UntilCompleted, []step{
			{p: startedP, want: notMet},
			{p: completedP, want: met},
			{p: startedP, want: notMet},
			{p: completedP, want: met},
			{p: startedP, want: notMet},
			{p: cancelledP, want: neverMet},
		}},
		{"task completed", taskC, ledger.UntilCompleted, []step{
			{p: completedP, want: met},
			{p: reopenedP, want: notMet},
			{p: completedP, want: met},
			{p: reopenedP, want: notMet},
			{p: cancelledP, want: neverMet},
		}},
		{"work item whose unit ended, then completed", workC, ledger.UntilCompleted, []step{
			{p: startedP, want: notMet}, {on: unitC, p: cancelledP, want: neverMet}, {p: completedP, want: met},
		}},
		{"work item whose unit landed, then started", workC, ledger.UntilStarted, []step{
			{on: unitC, p: landedP, want: neverMet}, {p: startedP, want: met},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := valueFixture()
			dep := ledger.ConstraintRecord{Key: dependency("unit-w", c.on, c.until, ledger.BlocksStart)}
			checkValue(t, f.book, dep, notMet, "at first")
			var last ledger.EventRecord
			for i, s := range c.steps {
				if s.p == nil {
					f.deleteEvent(last)
					checkValue(t, f.book, dep, s.want, fmt.Sprintf("step %d, deleting %s", i+1, last.Kind))
					continue
				}
				last = f.event(cmp.Or(s.on, c.on), s.p)
				checkValue(t, f.book, dep, s.want, fmt.Sprintf("step %d, %s on %s", i+1, last.Kind, last.Item))
			}
			dep.Removed = &ledger.Removal{At: f.tick(), By: fixtureEngine, Reason: "no longer needed"}
			checkValue(t, f.book, dep, "", "once removed")
		})
	}

	t.Run("incomplete or invalid", func(t *testing.T) {
		on := func(id ids.ItemID, u ledger.Until) ledger.ConstraintRecord {
			return ledger.ConstraintRecord{Key: dependency("unit-w", id, u, ledger.BlocksStart)}
		}
		f := valueFixture()
		noUnit := valueFixture()
		delete(noUnit.book.Items, unitC)
		noEvents := valueFixture()
		delete(noEvents.book.Events, unitC)
		for _, ic := range []struct {
			name string
			b    *model.Book
			c    ledger.ConstraintRecord
		}{
			{"missing counterpart", f.book, on("unit-gone", ledger.UntilLanded)},
			{"missing unit of a work item", noUnit.book, on(workC, ledger.UntilCompleted)},
			{"counterpart without events", noEvents.book, on(unitC, ledger.UntilLanded)},
			{"unit of a work item without events", noEvents.book, on(workC, ledger.UntilCompleted)},
		} {
			if _, err := Value(ic.b, ic.c); !errors.Is(err, ErrIncomplete) {
				t.Errorf("%s: Value error = %v, want ErrIncomplete", ic.name, err)
			}
		}
		unknown := ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: "other", Waiting: "unit-w", Counterpart: unitC}}
		for _, c := range []ledger.ConstraintRecord{on(taskC, ledger.UntilStarted), on(workC, ledger.UntilLanded), unknown} {
			if _, err := Value(f.book, c); err == nil || errors.Is(err, ErrIncomplete) {
				t.Errorf("Value(%+v) error = %v, want an error other than ErrIncomplete", c.Key, err)
			}
		}
	})
}

// TestWaitValue checks that a wait is met once its counterpart landed or
// completed, never met once it was cancelled, not met while it is open, and
// empty once the wait itself is cancelled.
func TestWaitValue(t *testing.T) {
	cases := []struct {
		name   string
		events []ledger.Payload
		want   ledger.ConstraintValue
	}{
		{"open", nil, ledger.NotMet},
		{"started and on the train", []ledger.Payload{startedP, submittedP, approvedP, boardedP}, ledger.NotMet},
		{"landed", []ledger.Payload{startedP, boardedP, landedP}, ledger.Met},
		{"completed", []ledger.Payload{startedP, completedP}, ledger.Met},
		{"cancelled", []ledger.Payload{startedP, cancelledP}, ledger.NeverMet},
	}
	for _, c := range cases {
		f := valueFixture()
		for _, p := range c.events {
			f.event("unit-c", p)
		}
		w := ledger.ConstraintRecord{Key: wait("unit-w", "unit-c")}
		checkValue(t, f.book, w, c.want, c.name)
		w.Removed = &ledger.Removal{At: f.tick(), By: fixtureEngine, Reason: "no longer needed"}
		checkValue(t, f.book, w, "", c.name+", wait cancelled")
	}
}
