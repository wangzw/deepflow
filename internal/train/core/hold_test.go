package core

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func passBoth(h *harness) {
	h.apply(CheckConcluded{Key: h.segment(1).CheckKey, Conclusion: ConclusionPassed})
	h.apply(CheckConcluded{Key: h.segment(2).CheckKey, Conclusion: ConclusionPassed})
}

// TestWalkthroughHold follows the third table of the design's walkthrough: U is held while both segments check,
// both pass, U blocks the landing until it is released.
func TestWalkthroughHold(t *testing.T) {
	h := twoOnTrain(t)

	d := h.apply(Hold{Unit: "U"})
	e := h.entry(1)
	if !e.Held || !e.HeldAt.Equal(h.now) || !e.BlockingSince.Equal(h.now) || e.Status != EntryOnTrain {
		t.Fatalf("entry %+v", e)
	}
	if want := []Event{Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold}}; d.Reply.Err != nil || !reflect.DeepEqual(d.Events, want) {
		t.Fatalf("decision %+v", d)
	}
	heldAt := e.HeldAt

	passBoth(h)
	if h.segment(1).Status != SegmentPassed || h.segment(2).Status != SegmentPassed {
		t.Fatalf("segments %+v", h.state.Segments)
	}
	if idle := h.round(); len(idle.Actions) != 0 || len(idle.Events) != 0 {
		t.Fatalf("a held head landed or moved: %+v", idle)
	}
	if got := h.entry(1).BlockingSince; !got.Equal(heldAt) {
		t.Fatalf("blocking since %v, want %v", got, heldAt)
	}

	d = h.apply(Release{Unit: "U"})
	e = h.entry(1)
	if d.Reply.Err != nil || len(d.Events) != 0 || e.Held || !e.HeldAt.IsZero() || !e.BlockingSince.IsZero() {
		t.Fatalf("decision %+v, entry %+v", d, e)
	}
	ff := only[FastForward](t, h.round())
	if ff.From != "T0" || ff.To != "U1" {
		t.Fatalf("fast-forward %+v", ff)
	}
	h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
	ff = only[FastForward](t, h.round())
	if ff.From != "U1" || ff.To != "V1" {
		t.Fatalf("fast-forward %+v", ff)
	}
}

// TestHoldReplies covers hold and release in each state, repeats, a release before the yield, a hold while
// building, and an answer while held.
func TestHoldReplies(t *testing.T) {
	wantYield := Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold}

	t.Run("a unit never submitted", func(t *testing.T) {
		h := newHarness(t, baseState())
		for _, in := range []Input{Hold{Unit: "U"}, Release{Unit: "U"}} {
			if d := h.apply(in); !errors.Is(d.Reply.Err, ErrUnitNotSubmitted) {
				t.Fatalf("%T: reply %+v", in, d.Reply)
			}
		}
	})
	t.Run("queued yields at once and repeats change nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		if d := h.apply(Release{Unit: "U"}); d.Reply.Err != nil || len(d.Events) != 0 || h.entry(1).Held {
			t.Fatalf("release of an entry not held: %+v", d)
		}
		d := h.apply(Hold{Unit: "U"})
		if !reflect.DeepEqual(d.Events, []Event{wantYield}) || !h.entry(1).Held {
			t.Fatalf("decision %+v", d)
		}
		before := h.state.Clone()
		d = h.apply(Hold{Unit: "U"})
		if d.Reply.Err != nil || len(d.Events) != 0 || !reflect.DeepEqual(h.state, before) {
			t.Fatalf("repeated hold: %+v", d)
		}
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryQueued {
			t.Fatalf("a held entry started: %+v", d)
		}
		if d := h.apply(Release{Unit: "U"}); d.Reply.Err != nil || h.entry(1).Held {
			t.Fatalf("release: %+v", d)
		}
		only[Fetch](t, h.round())
	})
	t.Run("a held regular head blocks the regular entries behind it", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.apply(Hold{Unit: "U"})
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		if h.entry(1).BlockingSince.IsZero() || !h.entry(2).BlockingSince.IsZero() {
			t.Fatalf("blocking times %v %v", h.entry(1).BlockingSince, h.entry(2).BlockingSince)
		}
	})
	t.Run("building: the step finishes, then the yield, then no next step", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		d := h.apply(Hold{Unit: "U"})
		if len(d.Events) != 0 || !h.entry(1).HoldYieldPending || d.Reply.Err != nil {
			t.Fatalf("decision %+v", d)
		}
		if early := h.apply(Release{Unit: "U"}); !errors.Is(early.Reply.Err, ErrLocationNotYielded) || !h.entry(1).Held {
			t.Fatalf("release before the yield: %+v", early)
		}
		d = h.fetched(fetch.Key())
		if !reflect.DeepEqual(d.Events, []Event{wantYield}) || h.entry(1).HoldYieldPending {
			t.Fatalf("decision %+v", d)
		}
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("the build went on: %+v", d)
		}
		h.apply(Release{Unit: "U"})
		only[Replay](t, h.round())
	})
	t.Run("a released urgent build goes on while the recorded tip it builds on is unchanged", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 2, "X", "T0", true)
		h.fetched(fetch.Key())
		h.apply(Hold{Unit: "X"})
		if d := h.apply(Release{Unit: "X"}); d.Reply.Err != nil || len(d.Actions) != 0 {
			t.Fatalf("release: %+v", d)
		}
		wantEntry(t, h.entry(2), EntryBuilding, 2)
		find[Replay](t, h.round())
	})
	t.Run("a released urgent build queues again once the recorded tip has moved", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 1, "X", "T0", true)
		h.fetched(fetch.Key())
		h.apply(Hold{Unit: "X"})
		h.state.Branch.RecordedTip = "T1"
		h.apply(Release{Unit: "X"})
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})
	t.Run("a replay conflict is still reported while held", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		h.apply(Hold{Unit: "U"})
		d := h.apply(ReplayConflict{Key: replay.Key(), Files: []string{"a.go"}})
		if len(d.Events) != 2 || h.entry(1).Status != EntryAwaitingAnswer || h.entry(1).HoldYieldPending {
			t.Fatalf("decision %+v", d)
		}
		if _, ok := d.Events[1].(Yielded); !ok {
			t.Fatalf("events %+v", d.Events)
		}
	})
	t.Run("an alight before the yield emits only the alight's yield", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		h.apply(Hold{Unit: "U"})
		if d := h.apply(Alight{Unit: "U"}); len(d.Events) != 0 {
			t.Fatalf("events %+v", d.Events)
		}
		d := h.fetched(fetch.Key())
		if want := []Event{(Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight})}; !reflect.DeepEqual(d.Events, want) {
			t.Fatalf("events %+v", d.Events)
		}
		if e := h.entry(1); e.Held || e.HoldYieldPending || !e.BlockingSince.IsZero() {
			t.Fatalf("entry %+v", e)
		}
	})
	t.Run("an ended entry returns its outcome", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(Alight{Unit: "U"})
		for _, in := range []Input{Hold{Unit: "U"}, Release{Unit: "U"}} {
			d := h.apply(in)
			if d.Reply.Err != nil || d.Reply.Outcome != EntryAlighted || len(d.Events) != 0 {
				t.Fatalf("%T: %+v", in, d)
			}
		}
	})
	t.Run("an answer while held is recorded and carried out at the release", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "U"})
		fix := FixedSegment{Base: "T0", Tip: "U2", Fixes: []CommitRef{"fix1"}}
		d := h.apply(FixAnswer{Report: 1, Fix: fix})
		e := h.entry(1)
		if d.Reply.Err != nil || len(d.Events) != 0 || len(d.Actions) != 0 || e.Status != EntryOnTrain || e.Report != 1 || e.Fix != nil {
			t.Fatalf("decision %+v, entry %+v", d, e)
		}
		if h.segment(1).Status != SegmentFailed || h.segment(2).Status == SegmentVoided || h.state.Reports[0].Answer == nil {
			t.Fatalf("segments %+v, reports %+v", h.state.Segments, h.state.Reports)
		}
		if again := h.apply(FixAnswer{Report: 1, Fix: fix}); again.Reply.Err != nil || len(again.Events) != 0 {
			t.Fatalf("repeat: %+v", again)
		}
		if other := h.apply(RebuildAnswer{Report: 1}); !errors.Is(other.Reply.Err, ErrReportMismatch) {
			t.Fatalf("different answer: %+v", other.Reply)
		}

		d = h.apply(Release{Unit: "U"})
		e = h.entry(1)
		if got := voidedEvents(d); len(got) != 2 || got[0].Reason != VoidAnswer || got[1].Reason != VoidCascaded {
			t.Fatalf("events %+v", d.Events)
		}
		if e.Status != EntryQueued || e.Report != 0 || e.Fix == nil || e.Fix.Tip != "U2" || e.Sequence != 1 {
			t.Fatalf("entry %+v", e)
		}
	})
	t.Run("the failure deadline stops while held", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		issued := h.now
		h.apply(Hold{Unit: "U"})
		h.now = issued.Add(10 * time.Minute)
		if d := h.round(); len(voidedEvents(d)) != 0 {
			t.Fatalf("voided while held: %+v", d.Events)
		}
		h.now = h.now.Add(-time.Second)
		h.apply(Release{Unit: "U"})
		if got := h.state.Reports[0].Stopped; got < 9*time.Minute {
			t.Fatalf("stopped %v", got)
		}
		if d := h.round(); len(voidedEvents(d)) != 0 {
			t.Fatalf("voided right after the release: %+v", d.Events)
		}
		h.now = h.now.Add(2 * time.Minute)
		if d := h.round(); len(voidedEvents(d)) != 2 {
			t.Fatalf("not voided after the deadline: %+v", d.Events)
		}
	})
}

// finishBuild drives the build whose fetch action is fetch to boarding, replaying to tip.
func finishBuild(h *harness, fetch Fetch, tip CommitRef) {
	h.t.Helper()
	h.fetched(fetch.Key())
	h.apply(ReplayDone{Key: find[Replay](h.t, h.round()).Key(), Tip: tip})
	h.apply(BasicCheckDone{Key: find[RunBasicCheck](h.t, h.round()).Key()})
	push := find[Push](h.t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	h.round()
}

// TestHeldYieldsToPriority covers a held entry queued, building and on the train against a priority entry that
// is not held.
func TestHeldYieldsToPriority(t *testing.T) {
	t.Run("queued: the priority entry goes first", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		if fetch := only[Fetch](t, h.round()); fetch.Location != "loc-P" {
			t.Fatalf("fetch %+v", fetch)
		}
	})
	t.Run("a held priority entry does not block a priority entry that is not held", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U", priority))
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		if fetch := only[Fetch](t, h.round()); fetch.Location != "loc-P" {
			t.Fatalf("fetch %+v", fetch)
		}
	})
	t.Run("building: the slot is given up after the step", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("the slot was given up while the step ran: %+v", d)
		}
		h.fetched(fetch.Key())
		d := h.round()
		if p := only[Fetch](t, d); p.Location != "loc-P" {
			t.Fatalf("fetch %+v", p)
		}
		if e := h.entry(1); e.Status != EntryQueued || e.Build != nil || e.Sequence != 1 {
			t.Fatalf("entry %+v", e)
		}
		if e := h.entry(2); e.Status != EntryBuilding {
			t.Fatalf("entry %+v", e)
		}
	})
	t.Run("building: without a priority entry the slot stays", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.fetched(only[Fetch](t, h.round()).Key())
		h.apply(Hold{Unit: "U"})
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("on the train: voided for the priority entry after the sandbox is resumed, rebuilt after the release", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		resume := only[ResumeSandbox](t, h.round())
		quiet(t, h.apply(SandboxResumed{Key: resume.Key()}))
		d := h.round()
		got := voidedEvents(d)
		if len(got) != 1 || got[0].Reason != VoidYieldedToPriority || got[0].Next != NextRequeue {
			t.Fatalf("events %+v", d.Events)
		}
		if e := h.entry(1); e.Status != EntryQueued || !e.Held {
			t.Fatalf("entry %+v", e)
		}
		if h.segment(1).Status != SegmentVoided || len(find0[StartCheck](d)) != 0 {
			t.Fatalf("segment %+v, actions %+v", h.segment(1), d.Actions)
		}
		fetch := find[Fetch](t, d)
		if fetch.Location != "loc-P" || h.entry(2).Build.Base != "T0" {
			t.Fatalf("fetch %+v, build %+v", fetch, h.entry(2).Build)
		}
		h.apply(Release{Unit: "U"})
		finishBuild(h, fetch, "P1")
		wantEntry(t, h.entry(2), EntryOnTrain, 2)
		rebuild := find[Fetch](t, h.round())
		if e := h.entry(1); rebuild.Location != "loc-U" || e.Sequence != 1 || e.Build.Base != "P1" {
			t.Fatalf("fetch %+v, entry %+v", rebuild, e)
		}
	})
	t.Run("on the train: a priority entry that depends on the held one triggers nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority, dependsOn("U", DependencyBoarded)))
		d := h.round()
		if len(voidedEvents(d)) != 0 || h.segment(1).Status == SegmentVoided || h.state.YieldPreparation != nil {
			t.Fatalf("voided or prepared: %+v", d)
		}
	})
	t.Run("on the train: a landing intent prevents the void", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		poll := only[ReadConclusion](t, h.round())
		h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPassed})
		only[FastForward](t, h.round())
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		d := h.round()
		if len(voidedEvents(d)) != 0 || h.segment(1).Status != SegmentPassed || h.segment(1).Landing == "" ||
			len(find0[ResumeSandbox](d)) != 0 {
			t.Fatalf("decision %+v, segment %+v", d, h.segment(1))
		}
	})
	t.Run("on the train: a full train or a failed segment ahead prevents the void", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "V"})
		h.apply(submit("P", priority))
		if d := h.round(); len(voidedEvents(d)) != 0 || len(find0[ResumeSandbox](d)) != 0 {
			t.Fatalf("voided or prepared: %+v", d)
		}
	})
}
