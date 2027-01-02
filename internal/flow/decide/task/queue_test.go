package task_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	theTask = ids.ItemID("0190a0b2-0000-7000-8000-000000000010")
	unitA   = ids.ItemID("0190a0b2-0000-7000-8000-000000000011")
	unitB   = ids.ItemID("0190a0b2-0000-7000-8000-000000000012")
	unitC   = ids.ItemID("0190a0b2-0000-7000-8000-000000000013")
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// at returns the time n minutes after the epoch.
func at(n int) time.Time { return epoch.Add(time.Duration(n) * time.Minute) }

func entry(no int64, origin flow.QueueOrigin, since int, units ...ids.ItemID) core.QueueEntry {
	return core.QueueEntry{No: no, Origin: origin, Units: units, Since: at(since)}
}

// snapshot returns a snapshot with the task holding queue and the units,
// which the options put in the states they name.
func snapshot(queue []core.QueueEntry, opts ...coretest.Option) *core.Snapshot {
	withQueue := coretest.WithTask(theTask, flow.TaskAwaitingUnits, func(t *core.TaskView) { t.Queue = queue })
	return coretest.NewSnapshot(project, at(1000), append([]coretest.Option{withQueue}, opts...)...)
}

func unit(id ids.ItemID, state flow.UnitState, edits ...coretest.UnitEdit) coretest.Option {
	return coretest.WithUnit(id, state, append([]coretest.UnitEdit{coretest.OfTask(theTask)}, edits...)...)
}

func userPause(released bool) coretest.UnitEdit {
	return func(u *core.UnitView) {
		h := port.Hold{ID: "pause", Item: u.Ledger.ID, Reason: flow.HoldUserPause.String()}
		if released {
			h.ReleasedAt = &time.Time{}
		}
		u.Ledger.Holds = append(u.Ledger.Holds, h)
	}
}

func numbers(got []task.Ordered) []int64 {
	nos := make([]int64, len(got))
	for i, o := range got {
		nos[i] = o.Entry.No
	}
	return nos
}

func sameNumbers(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func wantOrder(t *testing.T, got []task.Ordered, want ...int64) {
	t.Helper()
	if nos := numbers(got); !sameNumbers(nos, want) {
		t.Errorf("order of entries %v, want %v", nos, want)
	}
}

// TestTaskQueueClasses checks the class of each origin, entry by entry, in
// the design's list of eight classes.
func TestTaskQueueClasses(t *testing.T) {
	classes := map[int][]flow.QueueOrigin{
		1: {flow.OriginFaultFix, flow.OriginFaultNoUrgentFix, flow.OriginUrgentWaitsRegular, flow.OriginLandedContentGone, flow.OriginFaultRecovered},
		2: {flow.OriginUserMessage, flow.OriginPendingAnswer, flow.OriginGrantPendingAnswer, flow.OriginExternalActionConsent},
		3: {flow.OriginTrainReport},
		5: {flow.OriginQuestion, flow.OriginEngineerStuck, flow.OriginWorkBranchGone},
		6: {flow.OriginReviewPlanIssues, flow.OriginIterationLimit},
		7: {flow.OriginPlanCheckFailed, flow.OriginDefinitionConflict, flow.OriginNeverMet},
		8: {
			flow.OriginWritePlan, flow.OriginDecompose, flow.OriginVerify, flow.OriginNewPlanAfterHalt,
			flow.OriginEndedWithOpenPlan, flow.OriginCancelNotEffective, flow.OriginCrossProjectChange,
			flow.OriginReportConclusion, flow.OriginReportCompletion, flow.OriginReportWithdrawn, flow.OriginReopenReason,
		},
	}
	seen := map[flow.QueueOrigin]bool{}
	for class, origins := range classes {
		for _, origin := range origins {
			seen[origin] = true
			t.Run(origin.String(), func(t *testing.T) {
				got := task.Order(snapshot([]core.QueueEntry{entry(1, origin, 1)}), theTask)
				if len(got) != 1 || got[0].Class != class {
					t.Errorf("class of %s = %+v, want %d", origin, got, class)
				}
			})
		}
	}
	// A new origin of the vocabulary has to be placed in a class above.
	const origins = 29
	if len(seen) != origins {
		t.Errorf("the test places %d origins, the vocabulary has %d", len(seen), origins)
	}

	t.Run("later classes come after earlier ones", func(t *testing.T) {
		q := []core.QueueEntry{
			entry(1, flow.OriginWritePlan, 1),
			entry(2, flow.OriginNeverMet, 2),
			entry(3, flow.OriginIterationLimit, 3),
			entry(4, flow.OriginQuestion, 4),
			entry(5, flow.OriginTrainReport, 5),
			entry(6, flow.OriginPendingAnswer, 6),
			entry(7, flow.OriginFaultFix, 7),
		}
		wantOrder(t, task.Order(snapshot(q), theTask), 7, 6, 5, 4, 3, 2, 1)
	})

	t.Run("a task the snapshot lacks has no queue", func(t *testing.T) {
		if got := task.Order(snapshot(nil), "0190a0b2-0000-7000-8000-0000000000ff"); got != nil {
			t.Errorf("Order = %v", got)
		}
	})
}

// TestTaskQueuePromotions checks the entries of classes 5 to 8 that move to
// class 3 (a unit on the train or handling a train report) or class 4 (a
// priority unit), and that the entries of classes 1 to 3 do not move.
func TestTaskQueuePromotions(t *testing.T) {
	high := coretest.WithPriority(port.PriorityHigh)

	t.Run("a unit on the train", func(t *testing.T) {
		for _, state := range []flow.UnitState{flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
			got := task.Order(snapshot([]core.QueueEntry{entry(1, flow.OriginWritePlan, 1, unitA)}, unit(unitA, state)), theTask)
			if len(got) != 1 || got[0].Class != 3 {
				t.Errorf("%s: %+v, want class 3", state, got)
			}
		}
	})
	t.Run("a unit not on the train stays", func(t *testing.T) {
		for _, state := range []flow.UnitState{flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitEnded} {
			got := task.Order(snapshot([]core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA)}, unit(unitA, state)), theTask)
			if len(got) != 1 || got[0].Class != 5 {
				t.Errorf("%s: %+v, want class 5", state, got)
			}
		}
	})
	t.Run("a priority unit", func(t *testing.T) {
		got := task.Order(snapshot([]core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA)}, unit(unitA, flow.UnitImplementing, high)), theTask)
		if len(got) != 1 || got[0].Class != 4 || !got[0].Priority {
			t.Errorf("%+v, want class 4 with Priority", got)
		}
	})
	t.Run("on the train wins over priority", func(t *testing.T) {
		got := task.Order(snapshot([]core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA)}, unit(unitA, flow.UnitOnTrain, high)), theTask)
		if len(got) != 1 || got[0].Class != 3 || !got[0].Priority {
			t.Errorf("%+v, want class 3 with Priority", got)
		}
	})
	t.Run("one priority unit among several is enough", func(t *testing.T) {
		got := task.Order(snapshot([]core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA, unitB)},
			unit(unitA, flow.UnitImplementing), unit(unitB, flow.UnitImplementing, high)), theTask)
		if len(got) != 1 || got[0].Class != 4 {
			t.Errorf("%+v, want class 4", got)
		}
	})
	t.Run("classes 1 to 3 do not move", func(t *testing.T) {
		q := []core.QueueEntry{
			entry(1, flow.OriginFaultFix, 1, unitA),
			entry(2, flow.OriginUserMessage, 2, unitA),
			entry(3, flow.OriginTrainReport, 3, unitA),
		}
		got := task.Order(snapshot(q, unit(unitA, flow.UnitOnTrain, high)), theTask)
		for i, class := range []int{1, 2, 3} {
			if got[i].Class != class || !got[i].Priority {
				t.Errorf("entry %d: %+v, want class %d with Priority", i+1, got[i], class)
			}
		}
	})
	t.Run("class 4 is ordered by the class each entry would have", func(t *testing.T) {
		q := []core.QueueEntry{
			entry(1, flow.OriginWritePlan, 1, unitA),
			entry(2, flow.OriginNeverMet, 2, unitA),
			entry(3, flow.OriginQuestion, 9, unitA),
			entry(4, flow.OriginIterationLimit, 3, unitA),
		}
		wantOrder(t, task.Order(snapshot(q, unit(unitA, flow.UnitImplementing, high)), theTask), 3, 4, 2, 1)
	})
	t.Run("class 4 sits between the train and the rest", func(t *testing.T) {
		q := []core.QueueEntry{
			entry(1, flow.OriginQuestion, 1),
			entry(2, flow.OriginWritePlan, 2, unitA),
			entry(3, flow.OriginQuestion, 3, unitB),
			entry(4, flow.OriginTrainReport, 4),
		}
		got := task.Order(snapshot(q, unit(unitA, flow.UnitImplementing, high), unit(unitB, flow.UnitOnTrain)), theTask)
		wantOrder(t, got, 3, 4, 2, 1)
	})
}

// TestTaskQueueOrderWithinClass checks that inside a class the entries
// concerning a priority unit come first, then the earlier queued, then the
// lower number.
func TestTaskQueueOrderWithinClass(t *testing.T) {
	high := coretest.WithPriority(port.PriorityHigh)
	t.Run("arrival order", func(t *testing.T) {
		q := []core.QueueEntry{entry(1, flow.OriginQuestion, 30), entry(2, flow.OriginEngineerStuck, 10), entry(3, flow.OriginWorkBranchGone, 20)}
		wantOrder(t, task.Order(snapshot(q), theTask), 2, 3, 1)
	})
	t.Run("equal arrival, lower number first", func(t *testing.T) {
		q := []core.QueueEntry{entry(7, flow.OriginQuestion, 5), entry(3, flow.OriginQuestion, 5), entry(5, flow.OriginQuestion, 5)}
		wantOrder(t, task.Order(snapshot(q), theTask), 3, 5, 7)
	})
	t.Run("priority first in a class that is not promoted", func(t *testing.T) {
		q := []core.QueueEntry{entry(1, flow.OriginPendingAnswer, 1), entry(2, flow.OriginPendingAnswer, 9, unitA), entry(3, flow.OriginPendingAnswer, 2, unitB)}
		got := task.Order(snapshot(q, unit(unitA, flow.UnitImplementing, high), unit(unitB, flow.UnitImplementing)), theTask)
		wantOrder(t, got, 2, 1, 3)
		if !got[0].Priority || got[1].Priority || got[2].Priority {
			t.Errorf("Priority flags %v %v %v", got[0].Priority, got[1].Priority, got[2].Priority)
		}
	})
	t.Run("the queue is not changed", func(t *testing.T) {
		q := []core.QueueEntry{entry(1, flow.OriginQuestion, 30), entry(2, flow.OriginQuestion, 10)}
		s := snapshot(q)
		task.Order(s, theTask)
		if s.Tasks[theTask].Queue[0].No != 1 || s.Tasks[theTask].Queue[1].No != 2 {
			t.Errorf("queue reordered: %v", s.Tasks[theTask].Queue)
		}
	})
}

// TestTaskQueueTakenFirst checks that an entry already handed to a run stays
// at the head whatever its class.
func TestTaskQueueTakenFirst(t *testing.T) {
	taken := entry(1, flow.OriginWritePlan, 50)
	taken.Taken = "0190a0b2-0000-7000-8000-0000000000c1"
	q := []core.QueueEntry{entry(2, flow.OriginFaultFix, 1), taken, entry(3, flow.OriginPendingAnswer, 2)}
	got := task.Order(snapshot(q), theTask)
	wantOrder(t, got, 1, 2, 3)
	if got[0].Class != 8 {
		t.Errorf("taken entry class %d, want its own class 8", got[0].Class)
	}
}

// TestTaskQueueHeldBack checks the stored held-back reasons, the one computed
// for an entry whose units the user paused, and that nothing else is held.
func TestTaskQueueHeldBack(t *testing.T) {
	question := &flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: "q-1"}
	stored := entry(1, flow.OriginWritePlan, 1)
	stored.HeldBack = question
	pending := entry(2, flow.OriginVerify, 2)
	pending.HeldBack = &flow.HeldBack{Kind: flow.HeldBackPending, Ref: "p-1"}

	t.Run("stored", func(t *testing.T) {
		got := task.Order(snapshot([]core.QueueEntry{stored, pending}), theTask)
		if got[0].HeldBack == nil || *got[0].HeldBack != *question || got[0].HeldBack == question {
			t.Errorf("stored question: %+v", got[0].HeldBack)
		}
		if got[1].HeldBack == nil || got[1].HeldBack.Kind != flow.HeldBackPending || got[1].HeldBack.Ref != "p-1" {
			t.Errorf("stored pending: %+v", got[1].HeldBack)
		}
	})

	paused := unit(unitA, flow.UnitImplementing, userPause(false))
	t.Run("every unit paused by the user", func(t *testing.T) {
		q := []core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA, unitB)}
		got := task.Order(snapshot(q, paused, unit(unitB, flow.UnitImplementing, userPause(false))), theTask)
		if got[0].HeldBack == nil || got[0].HeldBack.Kind != flow.HeldBackUserPause || got[0].HeldBack.Ref != "" {
			t.Errorf("HeldBack %+v, want user-pause", got[0].HeldBack)
		}
	})
	t.Run("the task paused by the user", func(t *testing.T) {
		q := []core.QueueEntry{entry(1, flow.OriginQuestion, 1, unitA)}
		pausedTask := coretest.WithTask(theTask, flow.TaskAwaitingUnits, func(tv *core.TaskView) {
			tv.Queue = q
			tv.Ledger.Holds = []port.Hold{{ID: "task-pause", Item: theTask, Reason: flow.HoldUserPause.String()}}
		})
		s := coretest.NewSnapshot(project, at(1000), pausedTask, unit(unitA, flow.UnitImplementing))
		got := task.Order(s, theTask)
		if got[0].HeldBack == nil || got[0].HeldBack.Kind != flow.HeldBackUserPause {
			t.Errorf("HeldBack %+v, want user-pause", got[0].HeldBack)
		}
	})
	notHeld := map[string]struct {
		entry core.QueueEntry
		opts  []coretest.Option
	}{
		"one unit not paused": {entry(1, flow.OriginQuestion, 1, unitA, unitB), []coretest.Option{paused, unit(unitB, flow.UnitImplementing)}},
		"the pause is released": {entry(1, flow.OriginQuestion, 1, unitA), []coretest.Option{
			unit(unitA, flow.UnitImplementing, userPause(true)),
		}},
		"the unit ended": {entry(1, flow.OriginQuestion, 1, unitA), []coretest.Option{
			unit(unitA, flow.UnitEnded, userPause(false)),
		}},
		"the user's words": {entry(1, flow.OriginUserMessage, 1, unitA), []coretest.Option{paused}},
		"no unit":          {entry(1, flow.OriginQuestion, 1), nil},
		"unit not loaded":  {entry(1, flow.OriginQuestion, 1, unitC), nil},
	}
	for name, c := range notHeld {
		t.Run(name, func(t *testing.T) {
			got := task.Order(snapshot([]core.QueueEntry{c.entry}, c.opts...), theTask)
			if got[0].HeldBack != nil {
				t.Errorf("HeldBack %+v, want none", got[0].HeldBack)
			}
		})
	}
	t.Run("a taken entry is not held for the pause", func(t *testing.T) {
		e := entry(1, flow.OriginQuestion, 1, unitA)
		e.Taken = "0190a0b2-0000-7000-8000-0000000000c1"
		if got := task.Order(snapshot([]core.QueueEntry{e}, paused), theTask); got[0].HeldBack != nil {
			t.Errorf("HeldBack %+v, want none", got[0].HeldBack)
		}
	})
}

// TestTaskEnqueueOnce checks that an entry is queued unless one with the same
// origin, units, reference and dependency is queued or being handled.
func TestTaskEnqueueOnce(t *testing.T) {
	dep := &port.Dependency{Waiting: unitA, Counterpart: unitB}
	base := entry(1, flow.OriginNeverMet, 1, unitA)
	base.Ref, base.Dependency = "ref-1", dep
	s := snapshot([]core.QueueEntry{base})

	next := func(change func(e *core.QueueEntry)) core.QueueEntry {
		e := entry(2, flow.OriginNeverMet, 2, unitA)
		e.Ref, e.Dependency = "ref-1", &port.Dependency{Waiting: unitA, Counterpart: unitB}
		change(&e)
		return e
	}
	cases := []struct {
		name   string
		e      core.QueueEntry
		queued bool
	}{
		{"same matter", next(func(*core.QueueEntry) {}), false},
		{"units in another order", next(func(e *core.QueueEntry) { e.Units = []ids.ItemID{unitA} }), false},
		{"another origin", next(func(e *core.QueueEntry) { e.Origin = flow.OriginUrgentWaitsRegular }), true},
		{"another unit", next(func(e *core.QueueEntry) { e.Units = []ids.ItemID{unitB} }), true},
		{"more units", next(func(e *core.QueueEntry) { e.Units = []ids.ItemID{unitA, unitB} }), true},
		{"another reference", next(func(e *core.QueueEntry) { e.Ref = "ref-2" }), true},
		{"no dependency", next(func(e *core.QueueEntry) { e.Dependency = nil }), true},
		{"another dependency", next(func(e *core.QueueEntry) { e.Dependency = &port.Dependency{Waiting: unitA, Counterpart: unitC} }), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w, ok := task.Enqueue(s, theTask, c.e)
			if ok != c.queued {
				t.Fatalf("Enqueue = %v, want %v", ok, c.queued)
			}
			if ok && (w.Task != theTask || w.Removed || w.Entry.No != c.e.No || w.Entry.Origin != c.e.Origin) {
				t.Errorf("write %+v", w)
			}
			if !ok && (w.Task != "" || w.Entry.No != 0) {
				t.Errorf("a refused Enqueue returned %+v", w)
			}
		})
	}

	t.Run("an entry being handled counts", func(t *testing.T) {
		taken := base
		taken.Taken = "0190a0b2-0000-7000-8000-0000000000c1"
		if _, ok := task.Enqueue(snapshot([]core.QueueEntry{taken}), theTask, next(func(*core.QueueEntry) {})); ok {
			t.Error("queued again while being handled")
		}
	})
	t.Run("another task's queue does not count", func(t *testing.T) {
		other := ids.ItemID("0190a0b2-0000-7000-8000-000000000020")
		if _, ok := task.Enqueue(s, other, next(func(*core.QueueEntry) {})); !ok {
			t.Error("refused for a task with no queue")
		}
	})
	t.Run("without dependency or units", func(t *testing.T) {
		plain := entry(1, flow.OriginVerify, 1)
		s := snapshot([]core.QueueEntry{plain})
		if _, ok := task.Enqueue(s, theTask, entry(2, flow.OriginVerify, 2)); ok {
			t.Error("queued again")
		}
	})
}

// TestTaskWithdraw checks that Withdraw removes exactly the entry it names.
func TestTaskWithdraw(t *testing.T) {
	e := entry(4, flow.OriginQuestion, 1, unitA)
	w := task.Withdraw(theTask, e)
	if w.Task != theTask || !w.Removed || w.Entry.No != 4 || w.Entry.Origin != flow.OriginQuestion {
		t.Errorf("Withdraw = %+v", w)
	}
}
