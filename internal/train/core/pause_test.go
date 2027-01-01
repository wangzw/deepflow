package core

import (
	"reflect"
	"testing"
	"time"
)

// TestPauseReplies covers pause and resume from either state and with entries in several states, and their
// repeats.
func TestPauseReplies(t *testing.T) {
	accepted := func(t *testing.T, d Decision) {
		t.Helper()
		if d.Reply == nil || d.Reply.Err != nil || d.Reply.Outcome != "" || len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("decision %+v", d)
		}
	}
	unchanged := func(t *testing.T, h *harness, in Input) {
		t.Helper()
		before := h.state.Clone()
		accepted(t, h.apply(in))
		if !reflect.DeepEqual(h.state, before) {
			t.Fatalf("%T changed the state: %+v", in, h.state)
		}
	}
	for _, c := range []struct {
		name  string
		setup func(t *testing.T) *harness
	}{
		{"no entry", func(t *testing.T) *harness { return newHarness(t, baseState()) }},
		{"two segments checking", twoOnTrain},
		{"a held building entry", func(t *testing.T) *harness {
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			h.fetched(only[Fetch](t, h.round()).Key())
			h.apply(Hold{Unit: "U"})
			return h
		}},
		{"an entry awaiting an answer", func(t *testing.T) *harness {
			h := twoOnTrain(t)
			failAt(h, 1, "a.go")
			return h
		}},
		{"an alighted entry", func(t *testing.T) *harness {
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			h.apply(Alight{Unit: "U"})
			return h
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := c.setup(t)
			unchanged(t, h, Resume{})
			accepted(t, h.apply(Pause{}))
			if !h.state.Paused || !h.state.PausedAt.Equal(h.now) {
				t.Fatalf("paused %t at %v, want at %v", h.state.Paused, h.state.PausedAt, h.now)
			}
			unchanged(t, h, Pause{})
			accepted(t, h.apply(Resume{}))
			if h.state.Paused || !h.state.PausedAt.IsZero() {
				t.Fatalf("paused %t at %v after the resume", h.state.Paused, h.state.PausedAt)
			}
			unchanged(t, h, Resume{})
		})
	}
}

// TestPausedTrainStops covers each row of the pause table for queued, building, awaiting check, checking and passed,
// the observation and breakage going on while paused, resuming with the base changed and unchanged, and a hold and a
// pause both set.
func TestPausedTrainStops(t *testing.T) {
	idle := func(t *testing.T, h *harness) {
		t.Helper()
		for range 2 {
			if d := h.round(); len(d.Actions) != 0 || len(d.Events) != 0 {
				t.Fatalf("a round while paused: %+v", d)
			}
		}
	}
	t.Run("queued: no build until the resume", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(Pause{})
		h.apply(submit("U"))
		idle(t, h)
		wantEntry(t, h.entry(1), EntryQueued, 1)
		h.apply(Resume{})
		only[Fetch](t, h.round())
	})
	t.Run("building: the running step ends and the next one waits for the resume", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		fetch := only[Fetch](t, h.round())
		h.apply(Pause{})
		h.fetched(fetch.Key())
		idle(t, h)
		wantEntry(t, h.entry(1), EntryBuilding, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if d := h.apply(Resume{}); len(d.Actions) != 0 {
			t.Fatalf("resume: %+v", d)
		}
		only[Replay](t, h.round())
	})
	t.Run("building: a step that ends in a report still reports", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		h.apply(Pause{})
		d := h.apply(ReplayConflict{Key: replay.Key(), Files: []string{"a.go"}})
		if len(d.Events) != 1 || h.entry(1).Status != EntryAwaitingAnswer {
			t.Fatalf("decision %+v", d)
		}
		if _, ok := d.Events[0].(AuthorNeeded); !ok {
			t.Fatalf("event %+v", d.Events[0])
		}
	})
	t.Run("building: no yield to a priority entry while paused", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		h.apply(Pause{})
		idle(t, h)
		wantEntry(t, h.entry(1), EntryBuilding, 1)
		h.apply(Resume{})
		wantEntry(t, h.entry(1), EntryBuilding, 1)
		if f := find[Fetch](t, h.round()); f.Location != location("P") {
			t.Fatalf("fetch %+v", f)
		}
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})
	t.Run("on the train: a held segment is not voided for a priority entry while paused", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Hold{Unit: "U"})
		h.apply(Pause{})
		h.apply(submit("P", priority))
		idle(t, h)
		if g := h.segment(1); g.Status != SegmentAwaitingCheck {
			t.Fatalf("segment %+v", g)
		}
		h.apply(Resume{})
		resume := only[ResumeSandbox](t, h.round())
		h.apply(SandboxResumed{Key: resume.Key()})
		if got := voidedEvents(h.round()); len(got) != 1 || got[0].Reason != VoidYieldedToPriority {
			t.Fatalf("voided %+v", got)
		}
	})
	t.Run("awaiting check: no check starts until the resume", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Pause{})
		idle(t, h)
		if g := h.segment(1); g.Status != SegmentAwaitingCheck {
			t.Fatalf("segment %+v", g)
		}
		h.apply(Resume{})
		only[StartCheck](t, h.round())
	})
	t.Run("checking: the conclusion is read and a failure reported", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(Pause{})
		only[ReadConclusion](t, h.round())
		d := failAt(h, 1, "a.go")
		if len(d.Events) != 1 || h.entry(1).Status != EntryAwaitingAnswer || h.segment(1).Status != SegmentFailed {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("passed: no landing until the resume; an intent from before lands", func(t *testing.T) {
		h, ff := passedHead(t)
		h.apply(Pause{})
		if d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded}); h.entry(1).Status != EntryLanded {
			t.Fatalf("decision %+v", d)
		}

		h = newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		h.apply(Pause{})
		idle(t, h)
		h.apply(Resume{})
		if ff := only[FastForward](t, h.round()); ff.From != "T0" || ff.To != "U1" {
			t.Fatalf("fast-forward %+v", ff)
		}
	})
	t.Run("the observation, external changes, breakage and recovery go on", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Pause{})
		d := h.apply(readResult(h, "X1", []CommitRef{"T0"}))
		if got := voidedEvents(d); len(got) != 1 || got[0].Reason != VoidExternalChange || h.state.Branch.RecordedTip != "X1" {
			t.Fatalf("decision %+v", d)
		}
		find[ReadTip](t, d)
		wantEntry(t, h.entry(1), EntryQueued, 1)
		d = h.apply(concluded(h, false, codeFailure))
		wantBroken(t, h, "X1", "ci")
		find[ReadTip](t, d)
		h.apply(concluded(h, true))
		if h.state.Branch.Broken {
			t.Fatalf("branch %+v", h.state.Branch)
		}
		idle(t, h)
		h.apply(Resume{})
		if b := h.entry(1).Build; b != nil {
			t.Fatalf("build %+v before the round", b)
		}
		find[Fetch](t, h.round())
		if b := h.entry(1).Build; b.Base != "X1" {
			t.Fatalf("build %+v", b)
		}
	})
	t.Run("resume: a build whose base is unchanged goes on, one whose base changed queues again", func(t *testing.T) {
		pushed := func(t *testing.T) *harness {
			t.Helper()
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			pushBuild(t, h, only[Fetch](t, h.round()), "U1")
			h.apply(Pause{})
			idle(t, h)
			return h
		}
		h := pushed(t)
		if d := h.apply(Resume{}); len(d.Actions) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("resume: %+v", d)
		}
		if d := h.round(); len(d.Events) != 1 {
			t.Fatalf("boarding: %+v", d)
		}

		h = pushed(t)
		h.state.Branch.RecordedTip = "T1"
		d := h.apply(Resume{})
		wantEntry(t, h.entry(1), EntryQueued, 1)
		if c := only[Cleanup](t, d); c.Branch != "train/1" {
			t.Fatalf("cleanup %+v", c)
		}
	})
	t.Run("resume: the build behind a segment that alighted while paused queues again", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.build("U1")
		d := h.round()
		fetch := find[Fetch](t, d)
		h.apply(Pause{})
		h.fetched(fetch.Key())
		if got := voidedEvents(h.apply(Alight{Unit: "U"})); len(got) != 1 || got[0].Reason != VoidAlight {
			t.Fatalf("voided %+v", got)
		}
		wantEntry(t, h.entry(2), EntryBuilding, 2)
		h.apply(Resume{})
		wantEntry(t, h.entry(2), EntryQueued, 2)
	})
	t.Run("resume: an urgent build goes on while the recorded tip it builds on is unchanged", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 2, "X", "T0", true)
		h.apply(Pause{})
		h.fetched(fetch.Key())
		if d := h.apply(Resume{}); len(d.Actions) != 0 {
			t.Fatalf("resume: %+v", d)
		}
		wantEntry(t, h.entry(2), EntryBuilding, 2)
		find[Replay](t, h.round())
	})
	t.Run("resume: an urgent build queues again once the recorded tip has moved", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 1, "X", "T0", true)
		h.apply(Pause{})
		h.fetched(fetch.Key())
		h.state.Branch.RecordedTip = "T1"
		h.apply(Resume{})
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})
	t.Run("awaiting an answer: the deadline stands still and an answer waits for the resume", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Pause{})
		h.now = h.now.Add(time.Hour)
		if d := h.round(); len(voidedEvents(d)) != 0 {
			t.Fatalf("voided while paused: %+v", d.Events)
		}
		h.apply(RebuildAnswer{Report: 1})
		if d := h.round(); len(voidedEvents(d)) != 0 || h.segment(1).Status != SegmentFailed {
			t.Fatalf("the answer was carried out while paused: %+v", d.Events)
		}
		h.apply(Resume{})
		if got := voidedEvents(h.round()); len(got) != 2 || got[0].Reason != VoidAnswer || got[1].Reason != VoidCascaded {
			t.Fatalf("voided after the resume %+v", got)
		}
	})
	t.Run("a hold and a pause both set: the build goes on once both are lifted", func(t *testing.T) {
		for _, lift := range [][]Input{{Resume{}, Release{Unit: "U"}}, {Release{Unit: "U"}, Resume{}}} {
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			h.fetched(only[Fetch](t, h.round()).Key())
			h.apply(Hold{Unit: "U"})
			h.apply(Pause{})
			h.apply(lift[0])
			idle(t, h)
			h.apply(lift[1])
			only[Replay](t, h.round())
		}
	})
}
