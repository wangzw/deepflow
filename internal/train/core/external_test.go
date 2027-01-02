package core

import (
	"reflect"
	"slices"
	"testing"
	"time"
)

// readResult is the result of the observation in flight in h: the target branch at tip, with the candidates in on
// on it and every other candidate not, and the segment branches found changed.
func readResult(h *harness, tip CommitRef, on []CommitRef, changed ...BranchTip) TipReadDone {
	in := TipReadDone{Key: h.state.Branch.TipRead, Tip: tip, Exists: true, Branches: changed}
	for _, c := range h.state.observation().Candidates {
		in.Commits = append(in.Commits, CommitOnBranch{Commit: c, On: slices.Contains(on, c)})
	}
	return in
}

// withoutObservation is d without the observation: no observation in flight in the state, no ReadTip action.
func withoutObservation(d Decision) Decision {
	d.State.Branch.TipRead = ""
	d.Actions = slices.DeleteFunc(slices.Clone(d.Actions), func(a Action) bool {
		_, ok := a.(ReadTip)
		return ok
	})
	if len(d.Actions) == 0 {
		d.Actions = nil
	}
	return d
}

// passedHead puts U on the train, passed, with its fast-forward in flight.
func passedHead(t *testing.T) (*harness, FastForward) {
	t.Helper()
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	h.build("U1")
	h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
	h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
	return h, only[FastForward](t, h.round())
}

// TestTipObservation covers the observation of the target branch: when it is issued and what it asks, a result
// that changes nothing, a result that misses a commit, the rows of an unknown landing, a landing seen before its
// fast-forward result, and the handling of the other inputs, which does not depend on whether an observation is in
// flight.
func TestTipObservation(t *testing.T) {
	t.Run("one observation per round while none is in flight", func(t *testing.T) {
		s := baseState()
		s.Branch.TipRead = ""
		h := newHarness(t, s)
		r := only[ReadTip](t, h.round())
		if r.Key() != observeKey("main", "T0") || h.state.Branch.TipRead != r.Key() || r.Target != "main" ||
			!reflect.DeepEqual(r.Candidates, []CommitRef{"T0"}) || len(r.Branches) != 0 {
			t.Fatalf("observation %+v, in flight %q", r, h.state.Branch.TipRead)
		}
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("a round with an observation in flight emitted %+v", d.Actions)
		}
	})
	t.Run("it names the recorded tip it was issued against, the tip its key names", func(t *testing.T) {
		h, ff := passedHead(t)
		if r := h.state.observation(); r.Recorded != "T0" || r.Key() != observeKey("main", r.Recorded) {
			t.Fatalf("observation %+v", r)
		}
		d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		if r := find[ReadTip](t, d); r.Recorded != "U1" || r.Key() != observeKey("main", r.Recorded) {
			t.Fatalf("observation after the landing %+v", r)
		}
	})
	t.Run("it asks for the train, the voided tips of unfinished entries and the recorded tip", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(submit("W"))
		h.state.Segments = append(h.state.Segments,
			Segment{ID: 8, Entry: 2, Status: SegmentVoided, Tip: "V0"},
			Segment{ID: 9, Entry: 3, Status: SegmentVoided, Tip: "W0"},
		)
		h.apply(Alight{Unit: "W"})
		r := h.state.observation()
		if want := []CommitRef{"U1", "V1", "V0", "T0"}; !reflect.DeepEqual(r.Candidates, want) {
			t.Fatalf("candidates %v, want %v", r.Candidates, want)
		}
		if want := []BranchTip{{"train/1", "U1"}, {"train/2", "V1"}}; !reflect.DeepEqual(r.Branches, want) {
			t.Fatalf("branches %v, want %v", r.Branches, want)
		}
	})
	t.Run("a result with nothing changed leaves the state equal after the result and a round", func(t *testing.T) {
		h := twoOnTrain(t)
		before := h.state.Clone()
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}))
		if r := only[ReadTip](t, d); len(d.Events) != 0 || r.Key() != before.Branch.TipRead {
			t.Fatalf("decision %+v", d)
		}
		if idle := h.round(); len(idle.Actions)+len(idle.Events) != 0 {
			t.Fatalf("round %+v", idle)
		}
		if !reflect.DeepEqual(h.state, before) {
			t.Fatalf("state %+v, before %+v", h.state, before)
		}
	})
	t.Run("a result that misses a needed commit is dropped and observed again", func(t *testing.T) {
		h := twoOnTrain(t)
		before := h.state.Clone()
		in := readResult(h, "W", []CommitRef{"U1"})
		in.Commits = slices.DeleteFunc(in.Commits, func(c CommitOnBranch) bool { return c.Commit == "V1" })
		d := h.apply(in)
		if r := only[ReadTip](t, d); len(d.Events) != 0 || r.Key() != before.Branch.TipRead || !reflect.DeepEqual(h.state, before) {
			t.Fatalf("decision %+v", d)
		}
	})
	for _, outcome := range []FastForwardOutcome{FastForwardUnknown, FastForwardTipMoved} {
		settled := func(t *testing.T) *harness {
			h, ff := passedHead(t)
			d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: outcome})
			if g := h.segment(1); len(d.Actions)+len(d.Events) != 0 || g.Landing != ff.Key() || !g.LandingUnknown {
				t.Fatalf("decision %+v, segment %+v", d, g)
			}
			return h
		}
		t.Run(string(outcome)+": the segment's tip lands it", func(t *testing.T) {
			h := settled(t)
			d := h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"}))
			wantEvents(t, d, Landed{Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", CheckRequest: "cr1"})
			if h.state.Branch.RecordedTip != "U1" || h.segment(1).LandingUnknown {
				t.Fatalf("state %+v", h.state)
			}
		})
		t.Run(string(outcome)+": the base fast-forwards again", func(t *testing.T) {
			h := settled(t)
			d := h.apply(readResult(h, "T0", []CommitRef{"T0"}))
			if ff := find[FastForward](t, d); ff.From != "T0" || ff.To != "U1" || h.segment(1).LandingUnknown {
				t.Fatalf("fast-forward %+v, segment %+v", ff, h.segment(1))
			}
		})
		t.Run(string(outcome)+": another tip settles it as not landed", func(t *testing.T) {
			h := settled(t)
			d := h.apply(readResult(h, "X", []CommitRef{"T0"}))
			wantEvents(t, d, Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidExternalChange, Next: NextRequeue})
			if h.state.Branch.RecordedTip != "X" || h.segment(1).Landing != "" {
				t.Fatalf("state %+v", h.state)
			}
		})
	}
	t.Run("a landing seen on the branch before its fast-forward result", func(t *testing.T) {
		h, ff := passedHead(t)
		d := h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"}))
		if len(d.Events) != 1 || h.entry(1).Status != EntryLanded || h.state.Branch.RecordedTip != "U1" {
			t.Fatalf("decision %+v", d)
		}
		before := h.state.Clone()
		if d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded}); len(d.Events)+len(d.Actions) != 0 ||
			!reflect.DeepEqual(h.state, before) {
			t.Fatalf("the later fast-forward result changed something: %+v", d)
		}
	})
	t.Run("the handling of other inputs does not depend on the observation in flight", func(t *testing.T) {
		h := newHarness(t, baseState())
		compare := func(what string, call func(State) Decision) {
			t.Helper()
			without := h.state.Clone()
			without.Branch.TipRead = ""
			if a, b := withoutObservation(call(h.state.Clone())), withoutObservation(call(without)); !sameDecision(a, b) {
				t.Fatalf("%s: with an observation in flight %+v\nwithout %+v", what, a, b)
			}
		}
		compareAll := func(ins ...Input) {
			t.Helper()
			now := h.now.Add(time.Second)
			compare("round", func(s State) Decision { return Round(s, now) })
			for _, in := range ins {
				compare(reflect.TypeOf(in).Name(), func(s State) Decision { return Apply(s, in, now) })
			}
		}
		var pending []Action
		take := func(d Decision) {
			for _, a := range d.Actions {
				switch a.(type) {
				case ReadTip, Cleanup, CancelCheck:
				default:
					pending = append(pending, a)
				}
			}
		}
		operations := []Input{
			submit("U"), submit("V"), Hold{Unit: "U"}, Release{Unit: "U"}, Alight{Unit: "V"}, RebuildAnswer{Report: 1},
		}
		h.apply(submit("U"))
		h.apply(submit("V"))
		for range 40 {
			ins := slices.Clone(operations)
			for _, a := range pending {
				switch a := a.(type) {
				case Replay:
					ins = append(ins, ReplayConflict{Key: a.Key(), Commits: []CommitRef{a.Commits.To}})
				case ReadConclusion:
					ins = append(ins, CheckConcluded{Key: a.Key(), Conclusion: ConclusionPending},
						CheckFailed{Key: a.Key(), Failures: []CheckFailure{{Check: "ci"}}})
				case FastForward:
					ins = append(ins, FastForwardDone{Key: a.Key(), Outcome: FastForwardUnknown},
						FastForwardDone{Key: a.Key(), Outcome: FastForwardTipMoved})
				}
			}
			compareAll(ins...)
			take(h.round())
			if len(pending) == 0 {
				continue
			}
			a := pending[0]
			pending = pending[1:]
			var in Input
			switch a := a.(type) {
			case Fetch:
				in = FetchDone{Key: a.Key(), Tip: h.state.Branch.RecordedTip}
			case Replay:
				in = ReplayDone{Key: a.Key(), Tip: a.Base + "+" + a.Commits.To}
			case RunBasicCheck:
				in = BasicCheckDone{Key: a.Key()}
			case Push:
				in = PushDone{Key: a.Key(), Branch: a.Branch}
			case StartCheck:
				in = CheckStartDone{Key: a.Key(), Request: CheckRequestRef("req/" + a.Branch)}
			case ReadConclusion:
				in = CheckConcluded{Key: a.Key(), Conclusion: ConclusionPassed}
			case FastForward:
				in = FastForwardDone{Key: a.Key(), Outcome: FastForwardSucceeded}
			}
			compareAll(in)
			take(h.apply(in))
		}
		if h.entry(1).Status != EntryLanded || h.entry(2).Status != EntryLanded {
			t.Fatalf("the walk did not land both: %+v", h.state.Entries)
		}
	})
}

// TestExternalAdvance covers an external change of the target branch: the part of the train on the branch lands
// and the rest is voided, an entry awaiting an answer keeps waiting, a voided segment on the branch lands its
// entry, a fast-forward or a script step in flight defers the handling, and a held entry requeues without
// rebuilding.
func TestExternalAdvance(t *testing.T) {
	landedU := Landed{Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", CheckRequest: "cr1"}
	t.Run("the present prefix lands in order and the rest is voided", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(readResult(h, "W", []CommitRef{"U1", "T0"}))
		wantEvents(t, d, landedU,
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidExternalChange, Next: NextRequeue})
		wantEntry(t, h.entry(1), EntryLanded, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if h.state.Branch.RecordedTip != "W" || find[CancelCheck](t, d).CheckRequest != "cr2" ||
			find[ReadTip](t, d).Key() != observeKey("main", "W") {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("the whole train on the branch lands", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(readResult(h, "W", []CommitRef{"U1", "V1", "T0"}))
		wantEvents(t, d, landedU, Landed{Unit: "V", Approval: "ap-V", Segment: 2, Base: "U1", Tip: "V1", CheckRequest: "cr2"})
		if h.state.Branch.RecordedTip != "W" || h.entry(2).Status != EntryLanded {
			t.Fatalf("state %+v", h.state)
		}
	})
	t.Run("an entry awaiting an answer keeps waiting", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		d := h.apply(readResult(h, "W", []CommitRef{"U1", "T0"}))
		wantEvents(t, d, landedU,
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidExternalChange, Next: NextAwaitAnswer})
		if e := h.entry(2); e.Status != EntryAwaitingAnswer || e.Report != 1 || len(h.state.Reports) != 1 {
			t.Fatalf("entry %+v, reports %+v", e, h.state.Reports)
		}
	})
	t.Run("a voided segment's tip on the branch ends its entry as landed with that segment", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1"}))
		d := h.apply(readResult(h, "V1", []CommitRef{"U1", "V1", "T0"}))
		wantEvents(t, d, landedU, Landed{Unit: "V", Approval: "ap-V", Segment: 2, Base: "U1", Tip: "V1", CheckRequest: "cr2"})
		if g := h.segment(1); g.Status != SegmentLanded || g.VoidReason != "" || h.state.Branch.RecordedTip != "V1" {
			t.Fatalf("segment %+v, recorded tip %q", g, h.state.Branch.RecordedTip)
		}
		wantEntry(t, h.entry(2), EntryLanded, 2)
	})
	t.Run("a script step running for an entry to land defers the handling until it ends", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1"}))
		fetch := only[Fetch](t, h.round())
		before := h.state.Clone()
		if d := h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"})); len(d.Events) != 0 || !reflect.DeepEqual(h.state, before) {
			t.Fatalf("decision while the step runs %+v", d)
		}
		h.fetched(fetch.Key())
		d := h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"}))
		wantEvents(t, d, landedU)
		if e := h.entry(1); e.Status != EntryLanded || e.Build != nil || h.state.Branch.RecordedTip != "U1" {
			t.Fatalf("entry %+v, recorded tip %q", e, h.state.Branch.RecordedTip)
		}
		wantEntry(t, h.entry(2), EntryQueued, 2)
	})
	t.Run("a fast-forward in flight defers the handling", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		before := h.state.Clone()
		if d := h.apply(readResult(h, "W", []CommitRef{"T0"})); len(d.Events) != 0 || !reflect.DeepEqual(h.state, before) {
			t.Fatalf("decision with the fast-forward in flight %+v", d)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardTipMoved})
		d := h.apply(readResult(h, "W", []CommitRef{"T0"}))
		wantEvents(t, d, Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidExternalChange, Next: NextRequeue})
	})
	t.Run("a held entry's segment voided requeues without rebuilding", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(Hold{Unit: "U"})
		d := h.apply(readResult(h, "W", []CommitRef{"T0"}))
		wantEvents(t, d, Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidExternalChange, Next: NextRequeue},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue})
		if e := h.entry(1); e.Status != EntryQueued || !e.Held {
			t.Fatalf("entry %+v", e)
		}
		if d := h.round(); len(find0[Fetch](d)) != 0 || h.entry(1).Build != nil {
			t.Fatalf("round %+v", d)
		}
	})
}

// TestSegmentBranchChanged covers step 2 of a round: a segment whose branch is missing or at another tip is voided
// with the segments behind it, unless it has a landing intent; an entry awaiting an answer keeps waiting.
func TestSegmentBranchChanged(t *testing.T) {
	t.Run("the segment and those behind it are voided", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1"}))
		wantEvents(t, d, Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidBranchChanged, Next: NextRequeue},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue})
		if len(find0[CancelCheck](d)) != 2 || h.entry(1).Status != EntryQueued || h.entry(2).Status != EntryQueued {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("a branch behind the head at another tip", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/2", Tip: "V9"}))
		wantEvents(t, d, Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidBranchChanged, Next: NextRequeue})
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
	})
	t.Run("a branch at its tip is no change", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1", Tip: "U1"}))
		if len(d.Events) != 0 {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("a landing intent defers the void", func(t *testing.T) {
		h, _ := passedHead(t)
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1"}))
		if len(d.Events) != 0 || h.segment(1).Status != SegmentPassed {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("an entry awaiting an answer keeps waiting without a second report", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		d := h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/2"}))
		wantEvents(t, d, Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidBranchChanged, Next: NextAwaitAnswer})
		if e := h.entry(2); e.Status != EntryAwaitingAnswer || len(h.state.Reports) != 1 {
			t.Fatalf("entry %+v", e)
		}
	})
}

// TestTargetBranchActionKeys checks that two target branches of one project at the same tip, whose actions share
// the project's keys, get distinct keys for the actions of each branch: the observation, the retry of the tip's
// checks and the page of the rollback walk.
func TestTargetBranchActionKeys(t *testing.T) {
	keys := func(name BranchRef) []ActionKey {
		s := baseState()
		s.Branch.Name, s.Branch.TipRead, s.Params.MaxCheckRetries = name, "", 1
		h := newHarness(t, s)
		read := only[ReadTip](t, h.round())
		retry := find[RetryTipCheck](t, h.apply(concluded(h, false, infraFailure)))
		h.round()
		page := find[CheckLandedPage](t, h.apply(readResult(h, "X1", nil)))
		return []ActionKey{read.Key(), retry.Key(), page.Key()}
	}
	main, release := keys("main"), keys("release/1")
	for i, k := range main {
		if k == release[i] || k == "" {
			t.Errorf("key %q on main and %q on release/1; want distinct keys", k, release[i])
		}
	}
}
