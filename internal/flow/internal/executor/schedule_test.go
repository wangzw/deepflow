package executor

import (
	"cmp"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	schedProject = ids.ProjectID("p1")
	schedPending = "pending"
)

var schedNow = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func schedUnit(id string) store.Object {
	return store.Object{Kind: string(core.ObjectUnit), ID: id}
}

var schedProjectObject = store.Object{Kind: string(core.ObjectProject)}

func schedRec(seq int64, kind core.ActionKind, obj store.Object, status string) store.Action {
	return store.Action{
		Key:     ids.IdempotencyKey(fmt.Sprintf("act-%d", seq)),
		Seq:     seq,
		Project: schedProject,
		Kind:    string(kind),
		Object:  obj,
		Status:  status,
	}
}

func retryAt(a store.Action, d time.Duration) store.Action {
	t := schedNow.Add(d)
	a.NextTryAt = &t
	return a
}

func waiter(a store.Action, since, next time.Duration) store.Action {
	a.Status = string(core.StatusNoSandboxPlace)
	s := schedNow.Add(since)
	a.FirstFailureAt = &s
	return retryAt(a, next)
}

func ofProject(a store.Action, p ids.ProjectID) store.Action {
	a.Project = p
	return a
}

func launched(s scheduled) []int64 {
	seqs := []int64{}
	for _, a := range s.launch {
		seqs = append(seqs, a.Seq)
	}
	return seqs
}

func checkLaunch(t *testing.T, got scheduled, want ...int64) {
	t.Helper()
	if !slices.Equal(launched(got), want) {
		t.Errorf("launched %v, want %v", launched(got), want)
	}
}

// TestOneExecutionPerAction checks that an action executing now, or one
// whose latest outcome ended its automatic execution, is not launched.
func TestOneExecutionPerAction(t *testing.T) {
	acts := []store.Action{
		schedRec(1, core.ActionOpenUnitIssue, schedUnit("u1"), schedPending),
		schedRec(2, core.ActionOpenUnitIssue, schedUnit("u2"), schedPending),
		schedRec(3, core.ActionCloseUnitIssue, schedUnit("u3"), string(core.StatusDone)),
		schedRec(4, core.ActionCloseUnitIssue, schedUnit("u4"), string(core.StatusNotExecuted)),
		schedRec(5, core.ActionCloseUnitIssue, schedUnit("u5"), string(core.StatusRetryLimit)),
		retryAt(schedRec(6, core.ActionOpenUnitIssue, schedUnit("u6"), string(core.StatusFailed)), 0),
	}
	got := schedule(scheduleInput{
		actions:   acts,
		executing: map[ids.IdempotencyKey]bool{acts[1].Key: true},
		now:       schedNow,
		free:      10,
	})
	checkLaunch(t, got, 1, 6)
}

// TestTrainLaneRecordedOrder checks that a train operation on a unit waits
// until the earlier operation on that unit has an outcome that ends it,
// while operations on other units and other kinds on the unit run.
func TestTrainLaneRecordedOrder(t *testing.T) {
	tests := []struct {
		name      string
		hold      store.Action
		executing bool
		want      []int64
		next      time.Time
	}{
		{
			name: "hold retries later",
			hold: retryAt(schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), string(core.StatusFailed)), time.Minute),
			want: []int64{3, 4},
			next: schedNow.Add(time.Minute),
		},
		{
			name: "hold due again",
			hold: retryAt(schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), string(core.StatusFailed)), 0),
			want: []int64{1, 3, 4},
		},
		{
			name:      "hold executing",
			hold:      schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), schedPending),
			executing: true,
			want:      []int64{3, 4},
		},
		{
			name: "hold at its retry limit",
			hold: schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), string(core.StatusRetryLimit)),
			want: []int64{3, 4},
		},
		{
			name: "hold done",
			hold: schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), string(core.StatusDone)),
			want: []int64{2, 3, 4},
		},
		{
			name: "hold not executed",
			hold: schedRec(1, core.ActionHoldOnTrain, schedUnit("u1"), string(core.StatusNotExecuted)),
			want: []int64{2, 3, 4},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			acts := []store.Action{
				tt.hold,
				schedRec(2, core.ActionReleaseOnTrain, schedUnit("u1"), schedPending),
				schedRec(3, core.ActionReleaseOnTrain, schedUnit("u2"), schedPending),
				schedRec(4, core.ActionCloseUnitIssue, schedUnit("u1"), schedPending),
			}
			executing := map[ids.IdempotencyKey]bool{}
			if tt.executing {
				executing[tt.hold.Key] = true
			}
			got := schedule(scheduleInput{actions: acts, executing: executing, now: schedNow, free: 10})
			checkLaunch(t, got, tt.want...)
			if !got.next.Equal(tt.next) {
				t.Errorf("next %v, want %v", got.next, tt.next)
			}
		})
	}
}

// TestTrainLaneProjectOperations checks that the train operations on one
// project run one at a time, apart from those on another project and on
// the project's units.
func TestTrainLaneProjectOperations(t *testing.T) {
	acts := []store.Action{
		retryAt(schedRec(1, core.ActionPauseProjectOnTrain, schedProjectObject, string(core.StatusFailed)), time.Minute),
		schedRec(2, core.ActionSetTrainParams, schedProjectObject, schedPending),
		ofProject(schedRec(3, core.ActionResumeProjectOnTrain, schedProjectObject, schedPending), "p2"),
		schedRec(4, core.ActionHoldOnTrain, schedUnit("u1"), schedPending),
		ofProject(schedRec(5, core.ActionSetTrainParams, schedProjectObject, schedPending), "p2"),
	}
	got := schedule(scheduleInput{actions: acts, now: schedNow, free: 10})
	checkLaunch(t, got, 3, 4)
}

// TestPlaceQueueOrder checks the order of the actions waiting for a sandbox
// place: script steps and sandbox operations before sessions, then units of
// high priority, then the earlier wait, then the recording order.
func TestPlaceQueueOrder(t *testing.T) {
	tests := []struct {
		name          string
		first, second store.Action
		priority      map[ids.ItemID]port.Priority
	}{
		{
			name:     "step before session",
			first:    waiter(schedRec(2, core.ActionCheckSubmission, schedUnit("u2"), ""), -time.Minute, time.Minute),
			second:   waiter(schedRec(1, core.ActionStartEngineer, schedUnit("u1"), ""), -10*time.Minute, time.Minute),
			priority: map[ids.ItemID]port.Priority{"u1": port.PriorityHigh},
		},
		{
			name:   "sandbox operation before session",
			first:  waiter(schedRec(2, core.ActionResumeProjectSandbox, schedProjectObject, ""), -time.Minute, time.Minute),
			second: waiter(schedRec(1, core.ActionStartDispatcher, schedProjectObject, ""), -10*time.Minute, time.Minute),
		},
		{
			name:   "session in the sandbox counts as a session",
			first:  waiter(schedRec(2, core.ActionCheckSubmission, schedUnit("u2"), ""), -time.Minute, time.Minute),
			second: waiter(schedRec(1, core.ActionExportAndCheckFix, schedUnit("u1"), ""), -10*time.Minute, time.Minute),
		},
		{
			name:     "priority unit before normal",
			first:    waiter(schedRec(2, core.ActionStartEngineer, schedUnit("u2"), ""), -time.Minute, time.Minute),
			second:   waiter(schedRec(1, core.ActionStartEngineer, schedUnit("u1"), ""), -10*time.Minute, time.Minute),
			priority: map[ids.ItemID]port.Priority{"u1": port.PriorityNormal, "u2": port.PriorityHigh},
		},
		{
			name:     "priority only for units",
			first:    waiter(schedRec(2, core.ActionStartEngineer, schedUnit("u1"), ""), -5*time.Minute, time.Minute),
			second:   waiter(schedRec(1, core.ActionStartArchitect, store.Object{Kind: string(core.ObjectTask), ID: "t1"}, ""), -time.Minute, time.Minute),
			priority: map[ids.ItemID]port.Priority{"t1": port.PriorityHigh},
		},
		{
			name:   "earlier wait first",
			first:  waiter(schedRec(2, core.ActionStartEngineer, schedUnit("u2"), ""), -5*time.Minute, time.Minute),
			second: waiter(schedRec(1, core.ActionStartEngineer, schedUnit("u1"), ""), -time.Minute, time.Minute),
		},
		{
			name:   "recording order last",
			first:  waiter(schedRec(1, core.ActionStartEngineer, schedUnit("u1"), ""), -time.Minute, time.Minute),
			second: waiter(schedRec(2, core.ActionStartEngineer, schedUnit("u2"), ""), -time.Minute, time.Minute),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			acts := []store.Action{tt.first, tt.second}
			slices.SortFunc(acts, func(a, b store.Action) int { return cmp.Compare(a.Seq, b.Seq) })
			got := schedule(scheduleInput{actions: acts, now: schedNow, free: 10, release: true, priority: tt.priority})
			checkLaunch(t, got, tt.first.Seq)
			if !got.released {
				t.Error("the release is not consumed")
			}
		})
	}
}

// TestPlaceQueueOnlyHead checks that only the head of the place queue may
// launch, when it is due or a release is pending, and that actions not
// waiting for a place are not held back.
func TestPlaceQueueOnlyHead(t *testing.T) {
	tests := []struct {
		name          string
		headNext      time.Duration
		headExecuting bool
		release       bool
		want          []int64
		released      bool
		next          time.Time
	}{
		{name: "later waiter stays though due", headNext: 5 * time.Minute, want: []int64{3}, next: schedNow.Add(5 * time.Minute)},
		{name: "release launches the head early", headNext: 5 * time.Minute, release: true, want: []int64{1, 3}, released: true},
		{name: "due head launches", want: []int64{1, 3}},
		{name: "due head takes the release", release: true, want: []int64{1, 3}, released: true},
		{name: "executing head holds the queue", headExecuting: true, release: true, want: []int64{3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			acts := []store.Action{
				waiter(schedRec(1, core.ActionStartEngineer, schedUnit("u1"), ""), -10*time.Minute, tt.headNext),
				waiter(schedRec(2, core.ActionStartEngineer, schedUnit("u2"), ""), -5*time.Minute, -time.Minute),
				schedRec(3, core.ActionStartEngineer, schedUnit("u3"), schedPending),
			}
			executing := map[ids.IdempotencyKey]bool{}
			if tt.headExecuting {
				executing[acts[0].Key] = true
			}
			got := schedule(scheduleInput{actions: acts, executing: executing, now: schedNow, free: 10, release: tt.release})
			checkLaunch(t, got, tt.want...)
			if got.released != tt.released {
				t.Errorf("released %v, want %v", got.released, tt.released)
			}
			if !got.next.Equal(tt.next) {
				t.Errorf("next %v, want %v", got.next, tt.next)
			}
		})
	}

	got := schedule(scheduleInput{
		actions: []store.Action{schedRec(3, core.ActionStartEngineer, schedUnit("u3"), schedPending)},
		now:     schedNow,
		free:    10,
		release: true,
	})
	if !got.released {
		t.Error("a release is kept while no action waits for a place")
	}
}

// TestParallelBound checks that at most the free slots are launched, the
// oldest first, the head of the place queue among them.
func TestParallelBound(t *testing.T) {
	pending := func(seq int64) store.Action {
		return schedRec(seq, core.ActionOpenUnitIssue, schedUnit(fmt.Sprintf("u%d", seq)), schedPending)
	}
	head := func(seq int64) store.Action {
		return waiter(schedRec(seq, core.ActionCheckSubmission, schedUnit(fmt.Sprintf("u%d", seq)), ""), -time.Minute, time.Minute)
	}
	later := retryAt(pending(9), time.Hour)
	tests := []struct {
		name     string
		acts     []store.Action
		free     int
		want     []int64
		released bool
	}{
		{name: "oldest first", acts: []store.Action{pending(1), pending(2), pending(3), pending(4), later}, free: 2, want: []int64{1, 2}, released: true},
		{name: "no free slot", acts: []store.Action{pending(1), pending(2), later}, free: 0, want: []int64{}, released: true},
		{name: "room for all", acts: []store.Action{pending(1), pending(2), pending(3), later}, free: 10, want: []int64{1, 2, 3}, released: true},
		{name: "released head among the oldest", acts: []store.Action{head(1), pending(2), pending(3), later}, free: 2, want: []int64{1, 2}, released: true},
		{name: "released head past the bound", acts: []store.Action{pending(1), pending(2), head(3), later}, free: 2, want: []int64{1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := schedule(scheduleInput{actions: tt.acts, now: schedNow, free: tt.free, release: true})
			checkLaunch(t, got, tt.want...)
			if got.released != tt.released {
				t.Errorf("released %v, want %v", got.released, tt.released)
			}
			if want := schedNow.Add(time.Hour); !got.next.Equal(want) {
				t.Errorf("next %v, want %v", got.next, want)
			}
		})
	}
}

// TestNextEligible checks that the next time is the earliest retry time of
// the actions that may launch once it comes, and zero when there is none.
func TestNextEligible(t *testing.T) {
	failed := func(seq int64, kind core.ActionKind, unit string, d time.Duration) store.Action {
		return retryAt(schedRec(seq, kind, schedUnit(unit), string(core.StatusFailed)), d)
	}
	acts := []store.Action{
		schedRec(1, core.ActionOpenUnitIssue, schedUnit("u1"), schedPending),
		failed(2, core.ActionOpenUnitIssue, "u2", 3*time.Minute),
		failed(3, core.ActionOpenUnitIssue, "u3", 2*time.Minute),
		failed(4, core.ActionOpenUnitIssue, "u4", 10*time.Second),
		failed(5, core.ActionHoldOnTrain, "u5", 4*time.Minute),
		failed(6, core.ActionReleaseOnTrain, "u5", 20*time.Second),
		waiter(schedRec(7, core.ActionStartEngineer, schedUnit("u7"), ""), -10*time.Minute, 5*time.Minute),
		waiter(schedRec(8, core.ActionStartEngineer, schedUnit("u8"), ""), -5*time.Minute, 30*time.Second),
		retryAt(schedRec(9, core.ActionOpenUnitIssue, schedUnit("u9"), string(core.StatusRetryLimit)), 40*time.Second),
	}
	got := schedule(scheduleInput{
		actions:   acts,
		executing: map[ids.IdempotencyKey]bool{acts[3].Key: true},
		now:       schedNow,
		free:      10,
	})
	checkLaunch(t, got, 1)
	if want := schedNow.Add(2 * time.Minute); !got.next.Equal(want) {
		t.Errorf("next %v, want %v", got.next, want)
	}

	got = schedule(scheduleInput{actions: acts[:1], now: schedNow, free: 10})
	if !got.next.IsZero() {
		t.Errorf("next %v with nothing to wait for, want zero", got.next)
	}
}
