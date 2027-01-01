package core

import (
	"reflect"
	"testing"
	"time"
)

func markUrgent(in *Submit) { in.Urgent = true }

// breakTip breaks the target branch of h at the recorded tip through the observation in flight.
func breakTip(t *testing.T, h *harness) {
	t.Helper()
	h.apply(concluded(h, false, codeFailure))
	if !h.state.Branch.Broken {
		t.Fatalf("branch %+v, want broken", h.state.Branch)
	}
}

// pushBuild takes the build whose fetch is in flight in h through its push, replaying onto tip.
func pushBuild(t *testing.T, h *harness, fetch Fetch, tip CommitRef) {
	t.Helper()
	h.fetched(fetch.Key())
	h.apply(ReplayDone{Key: find[Replay](t, h.round()).Key(), Tip: tip})
	h.apply(BasicCheckDone{Key: find[RunBasicCheck](t, h.round()).Key()})
	push := find[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
}

// runBuild takes the build whose fetch is in flight in h to the round after its push and returns that round's
// decision, the boarding one unless the build waits or queues again.
func runBuild(t *testing.T, h *harness, fetch Fetch, tip CommitRef) Decision {
	t.Helper()
	pushBuild(t, h, fetch, tip)
	return h.round()
}

// boardSubmits submits ins and puts them on the train one after another; unit u's segment gets tip u1.
func boardSubmits(t *testing.T, h *harness, ins ...Submit) {
	t.Helper()
	for _, in := range ins {
		h.apply(in)
	}
	for _, in := range ins {
		d := runBuild(t, h, h.nextFetch(), CommitRef(in.Unit)+"1")
		if len(d.Events) != 1 {
			t.Fatalf("boarding %s: events %+v", in.Unit, d.Events)
		}
		if _, ok := d.Events[0].(Boarded); !ok {
			t.Fatalf("boarding %s: event %+v", in.Unit, d.Events[0])
		}
	}
}

// wantUrgentBuild fails unless d starts the build of entry seq of unit u, urgent or not, on base.
func wantUrgentBuild(t *testing.T, h *harness, d Decision, seq SequenceNumber, u UnitRef, base CommitRef, urgent bool) Fetch {
	t.Helper()
	fetch := find[Fetch](t, d)
	if b := h.entry(seq).Build; fetch.Location != location(u) || b == nil || b.Base != base || b.Urgent != urgent {
		t.Fatalf("fetch %+v, build %+v; want %s's build on %s, urgent %t", fetch, b, u, base, urgent)
	}
	return fetch
}

// landHeadSegment starts the check of the head segment, passes it and lands it, starting from a round that issues
// its check.
func landHeadSegment(t *testing.T, h *harness, d Decision, request CheckRequestRef) {
	t.Helper()
	h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: request})
	h.apply(CheckConcluded{Key: find[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
	h.apply(FastForwardDone{Key: find[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded})
}

// TestUrgentBuildDuringBreakage covers when an urgent build starts: during a breakage, whatever the segment count, a
// failed segment and the regular entries ahead; on the recorded tip; once every dependency has landed; not while the
// project is paused; and, without a breakage, as a regular build.
func TestUrgentBuildDuringBreakage(t *testing.T) {
	t.Run("the count, a failed segment and regular entries ahead do not hold it up; its base is the recorded tip", func(t *testing.T) {
		h := twoOnTrain(t)
		h.state.Params.MaxSegments = 2
		failAt(h, 2, "a.go")
		h.apply(submit("W"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		wantUrgentBuild(t, h, h.round(), 4, "X", "T0", true)
		wantEntry(t, h.entry(3), EntryQueued, 3)
	})
	t.Run("every dependency must have landed, whatever step it waits for", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent, dependsOn("U", DependencyBoarded)))
		breakTip(t, h)
		if d := h.round(); len(find0[Fetch](d)) != 0 {
			t.Fatalf("an urgent build started before its dependency landed: %+v", d)
		}
		h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"}))
		wantEntry(t, h.entry(1), EntryLanded, 1)
		wantUrgentBuild(t, h, h.round(), 2, "X", "U1", true)
	})
	t.Run("an urgent entry ended as landed waits for its base only outside a breakage", func(t *testing.T) {
		s := contentOnBase()
		s.Entries[1].Urgent = true
		h := newHarness(t, s)
		h.apply(LandAsLandedAnswer{Report: 1})
		if e := h.entry(2); e.Status != EntryQueued || e.LandAsLandedBase != "V1" {
			t.Fatalf("entry %+v, want waiting for its base", e)
		}
		breakTip(t, h)
		d := h.round()
		if e := h.entry(2); e.LandAsLandedBase != "" {
			t.Fatalf("entry %+v still waits for its base during a breakage", e)
		}
		wantUrgentBuild(t, h, d, 2, "U", "T0", true)
	})
	t.Run("a fetch away from the recorded tip sends it back to the queue until the observation", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 2, "X", "T0", true)
		if d := h.apply(FetchDone{Key: fetch.Key(), Tip: "T9"}); len(find0[Replay](d)) != 0 {
			t.Fatalf("replayed after a fetch away from the recorded tip: %+v", d)
		}
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if b := h.state.Branch; b.FetchedTip != "T9" || b.FetchedAgainst != "T0" {
			t.Fatalf("branch %+v", b)
		}
		if d := h.round(); len(find0[Fetch](d)) != 0 {
			t.Fatalf("the urgent build started again before the observation: %+v", d)
		}
		h.apply(readResult(h, "T9", []CommitRef{"T0"}))
		wantUrgentBuild(t, h, h.round(), 2, "X", "T9", true)
	})
	t.Run("a paused project starts none", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		h.state.Paused = true
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("round while paused %+v", d)
		}
		h.state.Paused = false
		wantUrgentBuild(t, h, h.round(), 1, "X", "T0", true)
	})
	t.Run("without a breakage an urgent entry builds and boards as a regular one", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		fetch := wantUrgentBuild(t, h, h.round(), 2, "X", "U1", false)
		runBuild(t, h, fetch, "X1")
		if g := h.segment(2); g.Urgent || g.Base != "U1" || g.Status != SegmentAwaitingCheck {
			t.Fatalf("segment %+v", g)
		}
	})
}

// TestUrgentBoardingVoidsTrain covers the boarding of an urgent segment: every segment on the train displaced in the
// boarding decision; a landing intent making it wait; a conflict leaving the train as it is; a recorded tip moved
// during the build, and a breakage cleared, sending it back to the queue.
func TestUrgentBoardingVoidsTrain(t *testing.T) {
	t.Run("every segment on the train is displaced as it boards, and it becomes the head", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "V"})
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		d := runBuild(t, h, wantUrgentBuild(t, h, h.round(), 3, "X", "T0", true), "X1")
		wantEvents(t, d,
			Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDisplacedByUrgent, Next: NextAwaitAnswer},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidDisplacedByUrgent, Next: NextRequeue},
			Boarded{Unit: "X", Approval: "ap-X", Segment: 3, Base: "T0", Tip: "X1", Branch: "train/3"},
		)
		if g := h.segment(3); !g.Urgent || h.state.headSegment().ID != 3 || len(h.state.trainOrder()) != 1 {
			t.Fatalf("segment %+v, train %v", g, h.state.trainOrder())
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if e := h.entry(2); e.Status != EntryQueued || !e.Held {
			t.Fatalf("entry %+v", e)
		}
		if c := find[CancelCheck](t, d); c.CheckRequest != "cr2" {
			t.Fatalf("cancel %+v", c)
		}
	})
	t.Run("a landing intent keeps it at its pushed build; a recorded tip moved meanwhile builds it again on it", func(t *testing.T) {
		h, ff := passedHead(t)
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		d := runBuild(t, h, wantUrgentBuild(t, h, h.round(), 2, "X", "T0", true), "X1")
		if b := h.entry(2).Build; len(d.Events) != 0 || b == nil || b.Branch != "train/2" || h.segment(1).Status != SegmentPassed {
			t.Fatalf("decision %+v, build %+v", d, b)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		wantEntry(t, h.entry(1), EntryLanded, 1)
		d = h.round()
		if c := find[Cleanup](t, d); c.Branch != "train/2" || len(d.Events) != 0 {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		wantUrgentBuild(t, h, d, 2, "X", "U1", true)
	})
	t.Run("a conflict leaves the train as it is", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		h.fetched(find[Fetch](t, h.round()).Key())
		before := h.segment(1)
		d := h.apply(ReplayConflict{Key: find[Replay](t, h.round()).Key(), Commits: []CommitRef{"X-head"}, Files: []string{"a.go"}})
		if len(voidedEvents(d)) != 0 || !reflect.DeepEqual(h.segment(1), before) || h.entry(2).Status != EntryAwaitingAnswer {
			t.Fatalf("decision %+v, segment %+v", d, h.segment(1))
		}
	})
	t.Run("a breakage cleared before it boards sends it back to build as a regular one", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"))
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		pushBuild(t, h, wantUrgentBuild(t, h, h.round(), 2, "X", "T0", true), "X1")
		h.apply(concluded(h, true))
		d := h.round()
		if c := find[Cleanup](t, d); c.Branch != "train/2" || len(d.Events) != 0 {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		if len(h.state.trainOrder()) != 1 || h.segment(1).Status == SegmentVoided {
			t.Fatalf("segment %+v", h.segment(1))
		}
		wantUrgentBuild(t, h, d, 2, "X", "U1", false)
	})
}

// TestUrgentOrderAndSkips covers the order of urgent entries: priority, then sequence number, one at a time; an
// entry whose dependency has not landed, that awaits an answer or is held is passed over; a held urgent build gives
// up the slot; the earlier entry's segment is voided when the later boards, and it builds again only after that.
func TestUrgentOrderAndSkips(t *testing.T) {
	t.Run("priority first, then sequence number; the next waits while the one before has a segment on the train", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		h.apply(submit("Y", markUrgent, priority))
		h.apply(submit("Z", markUrgent))
		breakTip(t, h)
		runBuild(t, h, wantUrgentBuild(t, h, h.round(), 2, "Y", "T0", true), "Y1")
		d := h.round()
		if len(find0[Fetch](d)) != 0 {
			t.Fatalf("a build started while Y is on the train: %+v", d)
		}
		landHeadSegment(t, h, d, "cr1")
		wantEntry(t, h.entry(2), EntryLanded, 2)
		wantUrgentBuild(t, h, h.round(), 1, "X", "Y1", true)
	})
	for _, c := range []struct {
		name  string
		opts  []func(*Submit)
		setup func(t *testing.T, h *harness)
	}{
		{"a dependency not landed", []func(*Submit){dependsOn("F", DependencyLanded)}, func(*testing.T, *harness) {}},
		{"an answer awaited", nil, func(t *testing.T, h *harness) {
			h.fetched(find[Fetch](t, h.round()).Key())
			h.apply(ReplayConflict{Key: find[Replay](t, h.round()).Key(), Commits: []CommitRef{"X-head"}})
			wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		}},
		{"a hold", nil, func(_ *testing.T, h *harness) { h.apply(Hold{Unit: "X"}) }},
	} {
		t.Run("passed over for "+c.name, func(t *testing.T) {
			h := newHarness(t, baseState())
			h.apply(submit("X", append([]func(*Submit){markUrgent, priority}, c.opts...)...))
			h.apply(submit("Y", markUrgent))
			breakTip(t, h)
			c.setup(t, h)
			wantUrgentBuild(t, h, h.round(), 2, "Y", "T0", true)
		})
	}
	t.Run("a held urgent build keeps the slot until its step ends and another can start", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		breakTip(t, h)
		fetch := wantUrgentBuild(t, h, h.round(), 1, "X", "T0", true)
		h.apply(Hold{Unit: "X"})
		h.fetched(fetch.Key())
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("round with no other urgent entry %+v", d)
		}
		h.apply(submit("Y", markUrgent))
		wantUrgentBuild(t, h, h.round(), 2, "Y", "T0", true)
		if e := h.entry(1); e.Status != EntryQueued || e.Build != nil || !e.Held {
			t.Fatalf("entry %+v", e)
		}
	})
	t.Run("the earlier one's segment is voided when the later boards; it builds again after the later lands", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("X", markUrgent))
		h.apply(submit("Y", markUrgent))
		breakTip(t, h)
		runBuild(t, h, wantUrgentBuild(t, h, h.round(), 1, "X", "T0", true), "X1")
		h.apply(Hold{Unit: "X"})
		d := runBuild(t, h, wantUrgentBuild(t, h, h.round(), 2, "Y", "T0", true), "Y1")
		wantEvents(t, d,
			Voided{Unit: "X", Approval: "ap-X", Segment: 1, Reason: VoidDisplacedByUrgent, Next: NextRequeue},
			Boarded{Unit: "Y", Approval: "ap-Y", Segment: 2, Base: "T0", Tip: "Y1", Branch: "train/2"},
		)
		h.apply(Release{Unit: "X"})
		d = h.round()
		if len(find0[Fetch](d)) != 0 || h.entry(1).Sequence != 1 {
			t.Fatalf("X built again while Y is on the train: %+v", d)
		}
		landHeadSegment(t, h, d, "cr2")
		wantEntry(t, h.entry(2), EntryLanded, 2)
		wantUrgentBuild(t, h, h.round(), 1, "X", "Y1", true)
	})
}

// TestUrgentInPlaceAndRebuild covers an urgent entry whose regular segment is on the train during a breakage: at the
// head it becomes urgent in place; elsewhere it is voided with rebuild_as_urgent with the segments behind it; a
// landing intent, an answer awaited, a hold and a pause leave it alone until they end.
// TestUrgentHeadLandsInSameRound follows the shortest trace of the quick tier in which a round turned the passed head
// segment of an urgent entry into an urgent segment during a breakage and left it able to land: the same round
// records its landing intent.
func TestUrgentHeadLandsInSameRound(t *testing.T) {
	sc := scenario{params: quickParams()}
	h := newHarness(t, sc.initial().State)
	h.apply(submit("b", markUrgent, priority))
	fetch := find[Fetch](t, h.round())
	h.apply(FetchDone{Key: fetch.Key(), Tip: "T0"})
	h.apply(ReplayDone{Key: find[Replay](t, h.round()).Key(), Tip: "T0+b", ChangedFiles: []string{"changed"}})
	h.apply(BasicCheckDone{Key: find[RunBasicCheck](t, h.round()).Key()})
	push := find[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	if d := h.round(); len(d.Events) != 1 || h.segment(1).Urgent {
		t.Fatalf("events %+v, segments %+v; want b boarded as a regular segment", d.Events, h.state.Segments)
	}
	start := find[StartCheck](t, h.round())
	h.apply(CheckStartDone{Key: start.Key(), Request: "req/train/1"})
	conclusion := find[ReadConclusion](t, h.round())
	if start.Key() != "check/1" || conclusion.Key() != "conclude/1" {
		t.Fatalf("check keys %s, %s", start.Key(), conclusion.Key())
	}
	breakTip(t, h)
	h.apply(CheckConcluded{Key: conclusion.Key(), Conclusion: ConclusionPassed, Checks: []Check{{Ref: "ci"}}})
	d := h.round()
	ff := find0[FastForward](d)
	if g := h.segment(1); !g.Urgent || len(ff) != 1 || g.Landing != ff[0].Key() || ff[0].From != "T0" || ff[0].To != "T0+b" {
		t.Fatalf("segment %+v, fast-forwards %+v; want b's urgent segment landing", g, ff)
	}
}

func TestUrgentInPlaceAndRebuild(t *testing.T) {
	t.Run("at the head it becomes an urgent segment in place and lands during the breakage", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U", markUrgent), submit("V"))
		if h.segment(1).Urgent {
			t.Fatalf("segment %+v boarded as urgent without a breakage", h.segment(1))
		}
		breakTip(t, h)
		if d := h.round(); len(d.Events) != 0 || !h.segment(1).Urgent || h.segment(2).Urgent || len(h.state.trainOrder()) != 2 {
			t.Fatalf("decision %+v, segments %+v", d, h.state.Segments)
		}
		h.apply(CheckStartDone{Key: h.segment(1).CheckKey, Request: "cr1"})
		h.apply(CheckConcluded{Key: find[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		if ff := find[FastForward](t, h.round()); ff.To != "U1" {
			t.Fatalf("fast-forward %+v", ff)
		}
	})
	t.Run("elsewhere it is voided with the segments behind it and built again as urgent", func(t *testing.T) {
		h := newHarness(t, baseState())
		boardSubmits(t, h, submit("U"), submit("V", markUrgent), submit("W"))
		breakTip(t, h)
		d := h.round()
		wantEvents(t, d,
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidRebuildAsUrgent, Next: NextRequeue},
			Voided{Unit: "W", Approval: "ap-W", Segment: 3, Reason: VoidCascaded, Next: NextRequeue},
		)
		wantUrgentBuild(t, h, d, 2, "V", "T0", true)
		if g := h.segment(1); g.Status == SegmentVoided || g.Urgent {
			t.Fatalf("segment %+v", g)
		}
	})
	t.Run("a landing intent leaves it regular while the landing finishes", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U", markUrgent))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		breakTip(t, h)
		if d := h.round(); len(d.Actions)+len(d.Events) != 0 || h.segment(1).Urgent {
			t.Fatalf("decision %+v, segment %+v", d, h.segment(1))
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		wantEntry(t, h.entry(1), EntryLanded, 1)
	})
	t.Run("an answer awaited leaves it until the answer, which builds it again as urgent", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.state.Params.FailureDeadline = time.Hour
		boardSubmits(t, h, submit("U"), submit("V", markUrgent))
		h.apply(CheckStartDone{Key: find[StartCheck](t, h.round()).Key(), Request: "cr2"})
		h.apply(CheckFailed{Key: find[ReadConclusion](t, h.round()).Key(), Failures: []CheckFailure{codeFailure}})
		wantEntry(t, h.entry(2), EntryAwaitingAnswer, 2)
		breakTip(t, h)
		if d := h.round(); len(voidedEvents(d)) != 0 || h.segment(2).Status != SegmentFailed {
			t.Fatalf("decision %+v, segment %+v", d, h.segment(2))
		}
		h.apply(RebuildAnswer{Report: h.entry(2).Report})
		wantUrgentBuild(t, h, h.round(), 2, "V", "T0", true)
	})
	for _, c := range []struct {
		name       string
		set, clear func(h *harness)
	}{
		{"a hold", func(h *harness) { h.apply(Hold{Unit: "V"}) }, func(h *harness) { h.apply(Release{Unit: "V"}) }},
		{"a pause", func(h *harness) { h.state.Paused = true }, func(h *harness) { h.state.Paused = false }},
	} {
		t.Run(c.name+" leaves it until it is lifted", func(t *testing.T) {
			h := newHarness(t, baseState())
			boardSubmits(t, h, submit("U"), submit("V", markUrgent))
			c.set(h)
			breakTip(t, h)
			if d := h.round(); len(voidedEvents(d)) != 0 || len(find0[Fetch](d)) != 0 || h.segment(2).Status == SegmentVoided {
				t.Fatalf("decision %+v, segment %+v", d, h.segment(2))
			}
			c.clear(h)
			d := h.round()
			wantEvents(t, d, Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidRebuildAsUrgent, Next: NextRequeue})
			wantUrgentBuild(t, h, d, 2, "V", "T0", true)
		})
	}
}
