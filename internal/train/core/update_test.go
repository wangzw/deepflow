package core

import (
	"reflect"
	"slices"
	"testing"
)

func dep(unit UnitRef, step DependencyStep) Dependency { return Dependency{Unit: unit, Step: step} }

func upd(unit UnitRef, deps ...Dependency) Update {
	return Update{Unit: unit, Priority: PriorityRegular, Dependencies: deps}
}

// boardEach submits the units and builds each onto the train in turn, replayed to "<unit>1".
func boardEach(t *testing.T, s State, units ...UnitRef) *harness {
	t.Helper()
	h := newHarness(t, s)
	for _, u := range units {
		h.apply(submit(u))
	}
	for _, u := range units {
		finishBuild(h, find[Fetch](t, h.round()), CommitRef(u)+"1")
	}
	for i := range units {
		wantEntry(t, h.entry(SequenceNumber(i+1)), EntryOnTrain, SequenceNumber(i+1))
	}
	return h
}

func quiet(t *testing.T, d Decision) {
	t.Helper()
	if len(d.Events)+len(d.Actions) != 0 {
		t.Fatalf("events %+v, actions %+v", d.Events, d.Actions)
	}
}

func wantVoided(t *testing.T, d Decision, want ...Voided) {
	t.Helper()
	if got := voidedEvents(d); !reflect.DeepEqual(got, want) {
		t.Fatalf("voided %+v, want %+v", got, want)
	}
}

func headOf(h *harness) SequenceNumber {
	if e := h.state.queueHead(); e != nil {
		return e.Sequence
	}
	return 0
}

// TestUpdateByState checks an update in each state of the boarding entry against the table of "更新单元" and the
// row 更新单元 of the operations table.
func TestUpdateByState(t *testing.T) {
	t.Run("never submitted is rejected", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.wantReply(upd("U"), Reply{Err: ErrUnitNotSubmitted})
	})

	t.Run("queued: the new values take effect, an unmet dependency waits", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("A"))
		h.apply(submit("B"))
		quiet(t, h.wantReply(Update{Unit: "B", Priority: PriorityHigh}, Reply{}))
		if got := headOf(h); got != 2 {
			t.Fatalf("head %d, want 2 after the priority change", got)
		}
		quiet(t, h.wantReply(Update{Unit: "B", Priority: PriorityHigh, Dependencies: []Dependency{dep("Z", DependencyLanded)}}, Reply{}))
		if got := headOf(h); got != 1 {
			t.Fatalf("head %d, want 1 while B waits for Z", got)
		}
		quiet(t, h.wantReply(Update{Unit: "A", Urgent: true, Priority: PriorityRegular}, Reply{}))
		if e := h.entry(1); !e.Urgent || e.Status != EntryQueued || e.Location != "loc-A" {
			t.Fatalf("entry %+v", e)
		}
		wantEntry(t, h.entry(2), EntryQueued, 2)
	})

	t.Run("repeats and equal sets of dependencies change nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("A", dependsOn("X", DependencyBoarded), dependsOn("Y", DependencyLanded)))
		h.wantReply(upd("A", dep("X", DependencyBoarded), dep("Y", DependencyLanded)), Reply{Unchanged: true})
		h.wantReply(upd("A", dep("Y", DependencyLanded), dep("X", DependencyBoarded), dep("X", DependencyBoarded)), Reply{Unchanged: true})
		quiet(t, h.wantReply(upd("A", dep("X", DependencyLanded), dep("Y", DependencyLanded)), Reply{}))
		if got, want := h.entry(1).Dependencies, []Dependency{dep("X", DependencyLanded), dep("Y", DependencyLanded)}; !slices.Equal(got, want) {
			t.Fatalf("dependencies %+v", got)
		}
	})

	t.Run("building: the boarding recheck sends it back to the queue", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		quiet(t, h.wantReply(upd("U", dep("Z", DependencyBoarded)), Reply{}))
		wantEntry(t, h.entry(1), EntryBuilding, 1)
		h.apply(FetchDone{Key: fetch.Key()})
		h.apply(ReplayDone{Key: only[Replay](t, h.round()).Key(), Tip: "U1"})
		h.apply(BasicCheckDone{Key: only[RunBasicCheck](t, h.round()).Key()})
		push := only[Push](t, h.round())
		h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
		d := h.round()
		if len(d.Events) != 0 || only[Cleanup](t, d).Branch != push.Branch {
			t.Fatalf("decision %+v", d)
		}
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})

	t.Run("on the train: a boarded target ahead is met", func(t *testing.T) {
		h := boardEach(t, baseState(), "A", "B", "C")
		in := upd("B", dep("A", DependencyBoarded))
		in.Urgent = true
		quiet(t, h.wantReply(in, Reply{}))
		wantEntry(t, h.entry(2), EntryOnTrain, 2)
		if e, g := h.entry(2), h.segment(2); !e.Urgent || g.Urgent || g.Status == SegmentVoided {
			t.Fatalf("entry %+v, segment %+v", e, g)
		}
	})

	t.Run("on the train: a boarded target behind voids it and the segments behind", func(t *testing.T) {
		h := boardEach(t, baseState(), "A", "B", "C")
		d := h.wantReply(upd("B", dep("C", DependencyBoarded)), Reply{})
		wantVoided(t, d,
			Voided{Unit: "B", Approval: "ap-B", Segment: 2, Reason: VoidDependencyUnmet, Next: NextRequeue},
			Voided{Unit: "C", Approval: "ap-C", Segment: 3, Reason: VoidCascaded, Next: NextRequeue})
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		wantEntry(t, h.entry(3), EntryQueued, 3)
		if e := h.entry(2); e.Location != "loc-B" {
			t.Fatalf("entry %+v", e)
		}
		if got := headOf(h); got != 3 {
			t.Fatalf("head %d, want 3: B now waits for C", got)
		}
	})

	t.Run("on the train: a landed dependency needs the target landed", func(t *testing.T) {
		h := boardEach(t, baseState(), "A", "B")
		d := h.wantReply(upd("B", dep("A", DependencyLanded)), Reply{})
		wantVoided(t, d, Voided{Unit: "B", Approval: "ap-B", Segment: 2, Reason: VoidDependencyUnmet, Next: NextRequeue})

		h = newHarness(t, baseState())
		h.apply(submit("A"))
		h.land("A1")
		h.apply(submit("B"))
		h.build("B1")
		for _, step := range []DependencyStep{DependencyLanded, DependencyBoarded} {
			quiet(t, h.wantReply(upd("B", dep("A", step)), Reply{}))
			wantEntry(t, h.entry(2), EntryOnTrain, 2)
		}
	})

	t.Run("on the train: a target on another branch counts only when landed", func(t *testing.T) {
		for _, landed := range []bool{false, true} {
			s := baseState()
			s.ForeignLanded = map[UnitRef]bool{"F": landed}
			h := boardEach(t, s, "A")
			d := h.wantReply(upd("A", dep("F", DependencyBoarded)), Reply{})
			if landed {
				quiet(t, d)
				wantEntry(t, h.entry(1), EntryOnTrain, 1)
				continue
			}
			wantVoided(t, d, Voided{Unit: "A", Approval: "ap-A", Segment: 1, Reason: VoidDependencyUnmet, Next: NextRequeue})
			wantEntry(t, h.entry(1), EntryQueued, 1)
		}
	})

	t.Run("awaiting an answer with a segment on the train: voided and still waiting", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		d := h.wantReply(upd("U", dep("Z", DependencyBoarded)), Reply{})
		wantVoided(t, d,
			Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDependencyUnmet, Next: NextAwaitAnswer},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue})
		if e := h.entry(1); e.Status != EntryAwaitingAnswer || e.Report != 1 {
			t.Fatalf("entry %+v", e)
		}
		wantEntry(t, h.entry(2), EntryQueued, 2)
		h.wantReply(RebuildAnswer{Report: 1}, Reply{})
	})

	t.Run("awaiting an answer without a segment on the train keeps waiting", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(FetchDone{Key: only[Fetch](t, h.round()).Key()})
		h.apply(ReplayConflict{Key: only[Replay](t, h.round()).Key(), Files: []string{"a.go"}})
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		quiet(t, h.wantReply(upd("U", dep("Z", DependencyBoarded)), Reply{}))
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	})

	t.Run("landing in progress rejects only a change of the dependencies", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		h.wantReply(upd("U", dep("Z", DependencyBoarded)), Reply{Err: ErrLandingInProgress})
		quiet(t, h.wantReply(Update{Unit: "U", Urgent: true, Priority: PriorityHigh}, Reply{}))
		if e, g := h.entry(1), h.segment(1); e.Priority != PriorityHigh || !e.Urgent || g.Landing != ff.Key() {
			t.Fatalf("entry %+v, segment %+v", e, g)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		h.wantReply(upd("U", dep("Z", DependencyBoarded)), Reply{Outcome: EntryLanded, Unchanged: true})
	})

	t.Run("an alighted entry returns its outcome", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(Alight{Unit: "U"})
		h.wantReply(Update{Unit: "U", Priority: PriorityHigh}, Reply{Outcome: EntryAlighted, Unchanged: true})
	})

	t.Run("a held entry on the train is voided and stays held in the queue", func(t *testing.T) {
		h := boardEach(t, baseState(), "A", "B")
		h.apply(Hold{Unit: "B"})
		if h.entry(2).BlockingSince.IsZero() {
			t.Fatalf("setup: held B on the train does not block")
		}
		d := h.wantReply(upd("B", dep("Z", DependencyBoarded)), Reply{})
		wantVoided(t, d, Voided{Unit: "B", Approval: "ap-B", Segment: 2, Reason: VoidDependencyUnmet, Next: NextRequeue})
		if len(yielded(d)) != 0 {
			t.Fatalf("events %+v", d.Events)
		}
		if e := h.entry(2); e.Status != EntryQueued || !e.Held || !e.BlockingSince.IsZero() {
			t.Fatalf("entry %+v", e)
		}
	})
}
