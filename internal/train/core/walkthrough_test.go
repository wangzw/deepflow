package core

import (
	"reflect"
	"testing"
)

func wantEntry(t *testing.T, e BoardingEntry, status EntryStatus, seq SequenceNumber) {
	t.Helper()
	if e.Status != status || e.Sequence != seq {
		t.Fatalf("entry %+v, want status %s sequence %d", e, status, seq)
	}
}

// TestWalkthroughBasic follows the first table of the design's walkthrough row by row.
func TestWalkthroughBasic(t *testing.T) {
	h := newHarness(t, baseState())

	// flow hands U in.
	d := h.apply(submit("U"))
	wantEntry(t, h.entry(1), EntryQueued, 1)
	if d.Reply == nil || d.Reply.Err != nil || h.state.NextSequence != 2 || len(d.Actions)+len(d.Events) != 0 {
		t.Fatalf("submit: %+v", d)
	}

	// U is the head, the train has room, main is normal.
	d = h.round()
	fetch := only[Fetch](t, d)
	e := h.entry(1)
	wantEntry(t, e, EntryBuilding, 1)
	if e.Build.Base != "T0" || e.Build.Step != StepFetch || e.Build.StepKey != fetch.Key() || fetch.Target != "main" {
		t.Fatalf("build %+v, fetch %+v", e.Build, fetch)
	}
	if idle := h.round(); len(idle.Actions) != 0 {
		t.Fatalf("a round while a step runs emitted %+v", idle.Actions)
	}

	// Fetched, then replayed onto T0 with tip U1.
	h.fetched(fetch.Key())
	replay := only[Replay](t, h.round())
	if replay.Base != "T0" || replay.Commits != (CommitRange{From: "base", To: "U-head"}) {
		t.Fatalf("replay %+v", replay)
	}
	h.apply(ReplayDone{Key: replay.Key(), Tip: "U1"})
	if h.entry(1).Build.Tip != "U1" {
		t.Fatalf("build %+v", h.entry(1).Build)
	}

	// Basic check on U1, then push to a branch made for this build.
	check := only[RunBasicCheck](t, h.round())
	if check.Tip != "U1" || check.Command != "make check" {
		t.Fatalf("basic check %+v", check)
	}
	h.apply(BasicCheckDone{Key: check.Key()})
	push := only[Push](t, h.round())
	if push.Tip != "U1" || push.Branch != "train/1" {
		t.Fatalf("push %+v", push)
	}
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})

	// Pushed, the next base is still T0: on the train, segment awaiting check, event boarded.
	d = h.round()
	wantEntry(t, h.entry(1), EntryOnTrain, 1)
	g := h.segment(1)
	if g.Entry != 1 || g.Base != "T0" || g.Tip != "U1" || g.Status != SegmentAwaitingCheck || g.Branch != push.Branch {
		t.Fatalf("segment %+v", g)
	}
	if want := []Event{Boarded{Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", Branch: push.Branch}}; !reflect.DeepEqual(d.Events, want) {
		t.Fatalf("events %+v", d.Events)
	}
	if h.state.nextBase() != "U1" || h.entry(1).Build != nil {
		t.Fatalf("next base %q, build %+v", h.state.nextBase(), h.entry(1).Build)
	}

	// The platform has capacity: checking, start the check.
	start := only[StartCheck](t, h.round())
	if h.segment(1).Status != SegmentChecking || start.Branch != push.Branch {
		t.Fatalf("segment %+v, start %+v", h.segment(1), start)
	}
	h.apply(CheckStartDone{Key: start.Key(), Request: "cr1", Link: "https://example.test/cr1"})
	if g := h.segment(1); g.CheckRequest != "cr1" || g.CheckRequestLink != "https://example.test/cr1" || g.CheckKey != "" {
		t.Fatalf("segment %+v", g)
	}

	// Polled while running, then passed.
	poll := only[ReadConclusion](t, h.round())
	if poll.Request != "cr1" {
		t.Fatalf("poll %+v", poll)
	}
	h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPending})
	poll = only[ReadConclusion](t, h.round())
	checks := []Check{{Ref: "c1", Link: "https://example.test/c1"}}
	h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPassed, Checks: checks})
	if g := h.segment(1); g.Status != SegmentPassed || !reflect.DeepEqual(g.Checks, checks) {
		t.Fatalf("segment %+v", g)
	}

	// At the head, its base equals the tip of main: fast-forward main from T0 to U1.
	ff := only[FastForward](t, h.round())
	if ff.From != "T0" || ff.To != "U1" || ff.Target != "main" || h.segment(1).Landing != ff.Key() {
		t.Fatalf("fast-forward %+v, segment %+v", ff, h.segment(1))
	}
	if idle := h.round(); len(idle.Actions) != 0 {
		t.Fatalf("a round during the landing emitted %+v", idle.Actions)
	}

	// Fast-forward succeeded.
	d = h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
	wantEntry(t, h.entry(1), EntryLanded, 1)
	if g := h.segment(1); g.Status != SegmentLanded || g.Landing != "" {
		t.Fatalf("segment %+v", g)
	}
	if h.state.Branch.RecordedTip != "U1" {
		t.Fatalf("recorded tip %q", h.state.Branch.RecordedTip)
	}
	wantEvent := Landed{
		Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1",
		CheckRequest: "cr1", CheckRequestLink: "https://example.test/cr1", Checks: checks,
	}
	if !reflect.DeepEqual(d.Events, []Event{wantEvent}) {
		t.Fatalf("events %+v", d.Events)
	}
	// The observation in flight read main before the landing; a new one replaces it.
	if len(d.Actions) != 2 {
		t.Fatalf("actions %+v", d.Actions)
	}
	if c, ok := d.Actions[0].(Cleanup); !ok || c.CheckRequest != "cr1" || c.Branch != push.Branch {
		t.Fatalf("cleanup %+v", d.Actions[0])
	}
	if r, ok := d.Actions[1].(ReadTip); !ok || r.Key() != observeKey("main", "U1") || h.state.Branch.TipRead != r.Key() {
		t.Fatalf("observation %+v, in flight %q", d.Actions[1], h.state.Branch.TipRead)
	}
	if d := h.round(); len(d.Actions) != 0 || len(d.Events) != 0 {
		t.Fatalf("an idle round produced %+v", d)
	}
}

// TestWalkthroughSecondUnit follows the second table's opening: V is handed in during U's check and its
// segment sits on U's.
func TestWalkthroughSecondUnit(t *testing.T) {
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	h.build("U1")
	h.apply(submit("V"))
	wantEntry(t, h.entry(2), EntryQueued, 2)

	// Step 6 runs before step 7: U's check starts and V's build starts in the same round.
	d := h.round()
	if len(d.Actions) != 2 {
		t.Fatalf("actions %+v", d.Actions)
	}
	if _, ok := d.Actions[0].(StartCheck); !ok {
		t.Fatalf("first action %T", d.Actions[0])
	}
	if _, ok := d.Actions[1].(Fetch); !ok {
		t.Fatalf("second action %T", d.Actions[1])
	}
	if e := h.entry(2); e.Status != EntryBuilding || e.Build.Base != "U1" {
		t.Fatalf("V %+v, build %+v", e, e.Build)
	}
}

// TestWalkthroughUnknownLanding follows a fast-forward whose result is unknown: the observation in flight settles
// it.
func TestWalkthroughUnknownLanding(t *testing.T) {
	setup := func(t *testing.T) (*harness, FastForward) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		start := only[StartCheck](t, h.round())
		h.apply(CheckStartDone{Key: start.Key(), Request: "cr1"})
		poll := only[ReadConclusion](t, h.round())
		h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardUnknown})
		if g := h.segment(1); len(d.Actions) != 0 || g.Landing != ff.Key() || !g.LandingUnknown ||
			h.state.Branch.TipRead != observeKey("main", "T0") {
			t.Fatalf("decision %+v, segment %+v, observation in flight %q", d, g, h.state.Branch.TipRead)
		}
		return h, ff
	}
	t.Run("tip equal to the segment's tip is a success", func(t *testing.T) {
		h, _ := setup(t)
		d := h.apply(TipReadDone{Key: h.state.Branch.TipRead, Tip: "U1", Exists: true})
		wantEntry(t, h.entry(1), EntryLanded, 1)
		if len(d.Events) != 1 || h.state.Branch.RecordedTip != "U1" || h.state.Branch.TipRead != observeKey("main", "U1") {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("tip equal to the base fast-forwards again", func(t *testing.T) {
		h, ff := setup(t)
		d := h.apply(TipReadDone{Key: h.state.Branch.TipRead, Tip: "T0", Exists: true})
		again, ok := d.Actions[0].(FastForward)
		if len(d.Actions) != 2 || !ok || again.Key() != ff.Key() || again.From != "T0" || again.To != "U1" {
			t.Fatalf("actions %+v", d.Actions)
		}
		if _, ok := d.Actions[1].(ReadTip); !ok || h.segment(1).LandingUnknown {
			t.Fatalf("actions %+v, segment %+v", d.Actions, h.segment(1))
		}
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
	})
	t.Run("any other tip is an external change", func(t *testing.T) {
		h, _ := setup(t)
		d := h.apply(TipReadDone{
			Key: h.state.Branch.TipRead, Tip: "X", Exists: true,
			Commits: []CommitOnBranch{{Commit: "U1"}, {Commit: "T0", On: true}},
		})
		want := []Event{Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidExternalChange, Next: NextRequeue}}
		if !reflect.DeepEqual(d.Events, want) || h.segment(1).Landing != "" || h.state.Branch.RecordedTip != "X" {
			t.Fatalf("decision %+v", d)
		}
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})
}

// TestBoardingRechecks covers the decision that boards: a changed base, an unmet dependency or breakage deletes
// the pushed branch and requeues the entry, which builds again in the same round when it can, and a pause keeps the
// entry building until the project resumes.
func TestBoardingRechecks(t *testing.T) {
	pushed := func(t *testing.T, ins ...Submit) *harness {
		s := baseState()
		s.ForeignLanded = map[UnitRef]bool{"F": true}
		h := newHarness(t, s)
		for _, in := range ins {
			h.apply(in)
		}
		fetch := only[Fetch](t, h.round())
		h.fetched(fetch.Key())
		replay := only[Replay](t, h.round())
		h.apply(ReplayDone{Key: replay.Key(), Tip: "U1"})
		check := only[RunBasicCheck](t, h.round())
		h.apply(BasicCheckDone{Key: check.Key()})
		push := only[Push](t, h.round())
		h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
		return h
	}
	// requeued runs the round that would board U and checks that U queues again; again tells that U, the queue
	// head on a changed base, builds again on it in the same round.
	requeued := func(t *testing.T, h *harness, again bool) {
		t.Helper()
		d := h.round()
		actions := 1
		if again {
			actions = 2
		}
		if c := find[Cleanup](t, d); c.Branch != "train/1" || len(h.state.Segments) != 0 || len(d.Events) != 0 ||
			len(d.Actions) != actions {
			t.Fatalf("decision %+v", d)
		}
		if !again {
			wantEntry(t, h.entry(1), EntryQueued, 1)
			return
		}
		wantEntry(t, h.entry(1), EntryBuilding, 1)
		if b, f := h.entry(1).Build, find[Fetch](t, d); b.Base != "T1" || b.Branch != "" || f.Location != "loc-U" {
			t.Fatalf("build %+v, fetch %+v; want U building again on T1", b, f)
		}
	}
	t.Run("changed base", func(t *testing.T) {
		h := pushed(t, submit("U"))
		h.state.Branch.RecordedTip = "T1"
		requeued(t, h, true)
	})
	t.Run("dependency no longer met", func(t *testing.T) {
		h := pushed(t, submit("U", dependsOn("F", DependencyLanded)))
		h.state.ForeignLanded["F"] = false
		requeued(t, h, false)
	})
	t.Run("breakage", func(t *testing.T) {
		h := pushed(t, submit("U"))
		h.state.Branch.Broken = true
		requeued(t, h, false)
	})
	t.Run("a paused project keeps the entry building until it resumes", func(t *testing.T) {
		paused := func(t *testing.T) *harness {
			t.Helper()
			h := pushed(t, submit("U"), submit("V"))
			h.state.Paused = true
			for range 2 {
				d := h.round()
				if len(d.Actions) != 0 || len(d.Events) != 0 || len(h.state.Segments) != 0 {
					t.Fatalf("decision while paused %+v", d)
				}
				if e := h.entry(1); e.Status != EntryBuilding || e.Build == nil || e.Build.Branch != "train/1" {
					t.Fatalf("entry while paused %+v, build %+v", e, e.Build)
				}
				wantEntry(t, h.entry(2), EntryQueued, 2)
			}
			h.state.Paused = false
			return h
		}
		t.Run("unchanged base boards", func(t *testing.T) {
			h := paused(t)
			if d := h.round(); len(d.Events) != 1 {
				t.Fatalf("decision %+v", d)
			}
			wantEntry(t, h.entry(1), EntryOnTrain, 1)
		})
		t.Run("changed base builds again", func(t *testing.T) {
			h := paused(t)
			h.state.Branch.RecordedTip = "T1"
			requeued(t, h, true)
		})
	})
	t.Run("a held entry does not board until it is released", func(t *testing.T) {
		h := pushed(t, submit("U"))
		h.apply(Hold{Unit: "U"})
		if d := h.round(); len(d.Actions) != 0 || len(d.Events) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("decision %+v", d)
		}
		h.apply(Release{Unit: "U"})
		if d := h.round(); len(d.Events) != 1 {
			t.Fatalf("decision %+v", d)
		}
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
	})
}
