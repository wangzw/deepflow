package reconcile

import (
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func timedMismatchAt(h, m int) time.Time { return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC) }

func timedMismatchSnapshot(now time.Time, limit time.Duration) Snapshot {
	return Snapshot{Now: now, Limits: LimitSet{Default: Limits{Resolved: ResolvedLimits{Mismatch: limit}}}}
}

func timedMismatchUnit(id string, onTrain bool, since time.Time) FlowItem {
	return FlowItem{
		Object:  Object{Project: "p", Kind: ObjectItem, ID: id},
		OnTrain: onTrain,
		Since:   since,
		Waits:   []WaitFact{{}},
	}
}

func timedMismatchEntry(id, unit string, state EntryState, since time.Time) TrainEntryFact {
	return TrainEntryFact{
		Object: Object{Project: "p", Kind: ObjectTrainEntry, ID: id},
		Unit:   ids.ItemID(unit),
		State:  state,
		Since:  since,
	}
}

func timedMismatchRun(t *testing.T, s Snapshot, periods ...Period) TimedResult {
	t.Helper()
	res, err := timedJudgeMismatch(s, NewElapsed(s.Now, periods))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Candidates)+len(res.Propose)+len(res.Clear) != 0 {
		t.Errorf("mismatch row gave more than Found: %+v", res)
	}
	return res
}

// timedMismatchWant checks that res found exactly the anomalies of the units,
// in order, each waiting since the matching time.
func timedMismatchWant(t *testing.T, res TimedResult, units []string, since []time.Time) {
	t.Helper()
	if len(res.Found) != len(units) {
		t.Fatalf("Found = %+v, want units %v", res.Found, units)
	}
	for i, u := range units {
		got := res.Found[i]
		if string(got.Key) != "entry-mismatch:"+u || !got.Since.Equal(since[i]) {
			t.Errorf("Found[%d] = %s since %v, want entry-mismatch:%s since %v", i, got.Key, got.Since, u, since[i])
		}
		if got.Source != SourceReconcile || got.StopsDispatch || len(got.Affected) != 1 ||
			got.Affected[0].Object.ID != u || !got.Affected[0].Since.Equal(since[i]) {
			t.Errorf("Found[%d] shape = %+v", i, got)
		}
	}
}

// TestJudgeEntryMismatch checks which units disagree with their train
// entries, the hand-over exemption, and when their wait starts.
func TestJudgeEntryMismatch(t *testing.T) {
	t.Run("a unit on the train without an open entry disagrees", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		u := timedMismatchUnit("u1", true, timedMismatchAt(10, 0))
		s.Flow.Items = []FlowItem{u}
		res := timedMismatchRun(t, s)
		timedMismatchWant(t, res, []string{"u1"}, []time.Time{timedMismatchAt(10, 0)})
		if a := res.Found[0].Affected[0]; a.Object != u.Object || len(a.Waiting) != 1 {
			t.Errorf("affected = %+v, want the unit with its waits", a)
		}

		s.Train.Entries = []TrainEntryFact{timedMismatchEntry("e1", "u1", EntryAlighted, timedMismatchAt(9, 0))}
		timedMismatchWant(t, timedMismatchRun(t, s), []string{"u1"}, []time.Time{timedMismatchAt(10, 0)})
	})

	t.Run("a unit not on the train with an open entry disagrees", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		s.Flow.Items = []FlowItem{timedMismatchUnit("u1", false, timedMismatchAt(10, 10))}
		s.Train.Entries = []TrainEntryFact{timedMismatchEntry("e1", "u1", EntryOnTrain, timedMismatchAt(10, 0))}
		timedMismatchWant(t, timedMismatchRun(t, s), []string{"u1"}, []time.Time{timedMismatchAt(10, 10)})
	})

	t.Run("a unit missing from flow counts as not on the train", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		s.Train.Entries = []TrainEntryFact{
			timedMismatchEntry("e0", "u2", EntryLanded, timedMismatchAt(9, 0)),
			timedMismatchEntry("e1", "u2", EntryBuilding, timedMismatchAt(10, 5)),
		}
		res := timedMismatchRun(t, s)
		timedMismatchWant(t, res, []string{"u2"}, []time.Time{timedMismatchAt(10, 5)})
		a := res.Found[0].Affected[0]
		if want := (Object{Project: "p", Kind: ObjectItem, ID: "u2"}); a.Object != want || a.Waiting != nil {
			t.Errorf("affected = %+v, want the unit %+v without waits", a, want)
		}

		s.Limits.Projects = map[ids.ProjectID]Limits{"p": {Resolved: ResolvedLimits{Mismatch: 90 * time.Minute}}}
		timedMismatchWant(t, timedMismatchRun(t, s), nil, nil)
	})

	t.Run("a unit and entries that agree are not judged", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 0)
		s.Flow.Items = []FlowItem{
			timedMismatchUnit("u1", true, timedMismatchAt(9, 0)),
			timedMismatchUnit("u2", false, timedMismatchAt(9, 0)),
			timedMismatchUnit("u3", false, timedMismatchAt(9, 0)),
		}
		s.Train.Entries = []TrainEntryFact{
			timedMismatchEntry("e0", "u1", EntryLanded, timedMismatchAt(9, 0)),
			timedMismatchEntry("e1", "u1", EntryAwaitingAnswer, timedMismatchAt(9, 0)),
			timedMismatchEntry("e2", "u2", EntryAlighted, timedMismatchAt(9, 0)),
		}
		timedMismatchWant(t, timedMismatchRun(t, s), nil, nil)
	})

	t.Run("a unit that flow is handing over is judged by the action", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 0)
		s.Flow.Items = []FlowItem{
			timedMismatchUnit("u1", true, timedMismatchAt(9, 0)),
			timedMismatchUnit("u2", false, timedMismatchAt(9, 0)),
		}
		s.Train.Entries = []TrainEntryFact{timedMismatchEntry("e2", "u2", EntryQueued, timedMismatchAt(9, 0))}
		for _, u := range s.Flow.Items {
			s.Flow.Actions = append(s.Flow.Actions, FlowAction{ID: "a-" + u.Object.ID, HandsToTrain: true, Item: u.Object})
		}
		timedMismatchWant(t, timedMismatchRun(t, s), nil, nil)

		s.Flow.Actions[0].HandsToTrain = false
		s.Limits.Default.Resolved.Mismatch = 30 * time.Minute
		timedMismatchWant(t, timedMismatchRun(t, s), []string{"u1"}, []time.Time{timedMismatchAt(9, 0)})
	})

	t.Run("the wait starts at the latest change of either side", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 1), 10*time.Minute)
		s.Flow.Items = []FlowItem{timedMismatchUnit("u1", true, timedMismatchAt(10, 0))}
		s.Train.Entries = []TrainEntryFact{timedMismatchEntry("e1", "u1", EntryLanded, timedMismatchAt(11, 0))}
		timedMismatchWant(t, timedMismatchRun(t, s), nil, nil)
		s.Now = timedMismatchAt(11, 11)
		timedMismatchWant(t, timedMismatchRun(t, s), []string{"u1"}, []time.Time{timedMismatchAt(11, 0)})

		s = timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		s.Flow.Items = []FlowItem{timedMismatchUnit("u1", false, timedMismatchAt(10, 0))}
		s.Train.Entries = []TrainEntryFact{
			timedMismatchEntry("e1", "u1", EntryAlighted, timedMismatchAt(10, 20)),
			timedMismatchEntry("e2", "u1", EntryOnTrain, timedMismatchAt(10, 5)),
		}
		timedMismatchWant(t, timedMismatchRun(t, s), []string{"u1"}, []time.Time{timedMismatchAt(10, 20)})
		s.Limits.Default.Resolved.Mismatch = 45 * time.Minute
		timedMismatchWant(t, timedMismatchRun(t, s), nil, nil)
	})

	t.Run("only service-down time is not counted", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		s.Flow.Items = []FlowItem{timedMismatchUnit("u1", true, timedMismatchAt(10, 0))}
		end := timedMismatchAt(10, 45)
		others := []Period{
			{Kind: PeriodProjectPaused, Scope: Object{Project: "p", Kind: ObjectProject}, Start: timedMismatchAt(10, 0), End: &end},
			{Kind: PeriodPlatformUnreadable, Scope: Object{Project: "p", Kind: ObjectProject}, Start: timedMismatchAt(10, 0), End: &end},
			{Kind: PeriodDispatchStopped, Scope: Object{Project: "p", Kind: ObjectProject}, Start: timedMismatchAt(10, 0), End: &end},
			{Kind: PeriodSandboxBackendUnreachable, Start: timedMismatchAt(10, 0), End: &end},
			{Kind: PeriodHold, Scope: Object{Project: "p", Kind: ObjectItem, ID: "u1"}, Start: timedMismatchAt(10, 0), End: &end},
		}
		timedMismatchWant(t, timedMismatchRun(t, s, others...), []string{"u1"}, []time.Time{timedMismatchAt(10, 0)})
		down := Period{Kind: PeriodServiceNotRunning, Start: timedMismatchAt(10, 0), End: &end}
		timedMismatchWant(t, timedMismatchRun(t, s, down), nil, nil)
	})

	t.Run("an unresolved limit or an entry without a unit is an error", func(t *testing.T) {
		s := timedMismatchSnapshot(timedMismatchAt(11, 0), 0)
		s.Flow.Items = []FlowItem{timedMismatchUnit("u1", true, timedMismatchAt(10, 0))}
		if _, err := timedJudgeMismatch(s, NewElapsed(s.Now, nil)); err == nil {
			t.Error("unresolved Mismatch limit gave no error")
		}

		s = timedMismatchSnapshot(timedMismatchAt(11, 0), 30*time.Minute)
		s.Train.Entries = []TrainEntryFact{timedMismatchEntry("e1", "", EntryQueued, timedMismatchAt(10, 0))}
		res, err := timedJudgeMismatch(s, NewElapsed(s.Now, nil))
		if !errors.Is(err, ErrInvalidCauseKey) || len(res.Found) != 0 {
			t.Errorf("entry without a unit: res %+v, err %v", res, err)
		}
	})
}
