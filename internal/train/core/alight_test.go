package core

import (
	"errors"
	"reflect"
	"testing"
)

func yielded(d Decision) []Yielded {
	var out []Yielded
	for _, ev := range d.Events {
		if y, ok := ev.(Yielded); ok {
			out = append(out, y)
		}
	}
	return out
}

// TestAlightReplies covers every row of the table of "下车", when "已让出" is emitted, a submit before and after
// it, and that nothing else builds while an alighted entry's step runs.
func TestAlightReplies(t *testing.T) {
	wantYield := Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight}

	t.Run("a unit never submitted", func(t *testing.T) {
		h := newHarness(t, baseState())
		if d := h.apply(Alight{Unit: "U"}); !errors.Is(d.Reply.Err, ErrUnitNotSubmitted) {
			t.Fatalf("reply %+v", d.Reply)
		}
	})
	t.Run("queued leaves the queue and yields at once", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		d := h.apply(Alight{Unit: "U"})
		wantEntry(t, h.entry(1), EntryAlighted, 1)
		if d.Reply.Err != nil || !reflect.DeepEqual(d.Events, []Event{wantYield}) || len(d.Actions) != 0 {
			t.Fatalf("decision %+v", d)
		}
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("round %+v", d.Actions)
		}
	})
	t.Run("building finishes its step, then yields, and nothing builds meanwhile", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		fetch := only[Fetch](t, h.round())
		d := h.apply(Alight{Unit: "U"})
		if len(d.Events) != 0 || h.entry(1).Build == nil || h.entry(1).Status != EntryAlighted {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(1))
		}
		if idle := h.round(); len(idle.Actions) != 0 {
			t.Fatalf("a build started while the step runs: %+v", idle.Actions)
		}
		if early := h.apply(submit("U")); !errors.Is(early.Reply.Err, ErrLocationNotYielded) {
			t.Fatalf("submit before the yield: %+v", early.Reply)
		}
		d = h.apply(FetchDone{Key: fetch.Key()})
		if !reflect.DeepEqual(d.Events, []Event{wantYield}) || h.entry(1).Build != nil || len(d.Actions) != 0 {
			t.Fatalf("decision %+v", d)
		}
		if d := h.apply(submit("U")); d.Reply.Err != nil || h.entry(3).Status != EntryQueued || h.entry(3).Sequence != 3 {
			t.Fatalf("submit after the yield: %+v", d)
		}
		if f := find[Fetch](t, h.round()); f.Location != "loc-V" {
			t.Fatalf("fetch %+v", f)
		}
	})
	t.Run("building deletes a pushed branch", func(t *testing.T) {
		for _, inFlight := range []bool{false, true} {
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			h.apply(FetchDone{Key: only[Fetch](t, h.round()).Key()})
			h.apply(ReplayDone{Key: only[Replay](t, h.round()).Key(), Tip: "U1"})
			h.apply(BasicCheckDone{Key: only[RunBasicCheck](t, h.round()).Key()})
			push := only[Push](t, h.round())
			var d Decision
			if inFlight {
				h.apply(Alight{Unit: "U"})
				d = h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
			} else {
				h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
				d = h.apply(Alight{Unit: "U"})
			}
			if c := only[Cleanup](t, d); c.Branch != push.Branch || !reflect.DeepEqual(d.Events, []Event{wantYield}) {
				t.Fatalf("in flight %v: %+v", inFlight, d)
			}
			if h.entry(1).Build != nil || len(h.state.Segments) != 0 {
				t.Fatalf("state %+v", h.state)
			}
		}
	})
	t.Run("on the train voids the segment and the ones behind it, and yields last", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(Alight{Unit: "U"})
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidAlight, Next: NextEnd},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
		}
		if !reflect.DeepEqual(voidedEvents(d), want) || len(d.Events) != 3 || !reflect.DeepEqual(d.Events[2], wantYield) {
			t.Fatalf("events %+v", d.Events)
		}
		if len(find0[CancelCheck](d)) != 2 || len(find0[Cleanup](d)) != 2 {
			t.Fatalf("actions %+v", d.Actions)
		}
		wantEntry(t, h.entry(1), EntryAlighted, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if again := h.apply(Alight{Unit: "U"}); again.Reply.Outcome != EntryAlighted || len(again.Events)+len(again.Actions) != 0 {
			t.Fatalf("repeat %+v", again)
		}
	})
	t.Run("awaiting an answer voids the failed segment and invalidates the wait", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		d := h.apply(Alight{Unit: "U"})
		wantEntry(t, h.entry(1), EntryAlighted, 1)
		if len(voidedEvents(d)) != 2 || len(yielded(d)) != 1 {
			t.Fatalf("events %+v", d.Events)
		}
		if d := h.apply(RebuildAnswer{Report: 1}); d.Reply.Outcome != EntryAlighted {
			t.Fatalf("answer %+v", d.Reply)
		}
	})
	t.Run("landing in progress does not take effect, landed returns landed", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		start := only[StartCheck](t, h.round())
		h.apply(CheckStartDone{Key: start.Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		before := h.state.Clone()
		d := h.apply(Alight{Unit: "U"})
		if !errors.Is(d.Reply.Err, ErrLandingInProgress) || !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("decision %+v", d)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		if d := h.apply(Alight{Unit: "U"}); d.Reply.Err != nil || d.Reply.Outcome != EntryLanded || h.entry(1).Status != EntryLanded {
			t.Fatalf("decision %+v", d)
		}
	})
}
