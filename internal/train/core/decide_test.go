package core

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// baseState is the state the tests start from. An observation of the target branch is in flight, so a round issues
// none until a test answers it.
func baseState() State {
	return State{
		Branch:       TargetBranch{Name: "main", RecordedTip: "T0", TipRead: observeKey("main", "T0")},
		Params:       TrainParams{MaxSegments: 3, BasicCheckCommand: "make check"},
		NextSequence: 1,
		NextSegment:  1,
	}
}

// harness drives Apply and Round and checks, on every call, that two clones of the state give deep-equal
// decisions and that the argument is left unchanged.
type harness struct {
	t       *testing.T
	state   State
	now     time.Time
	checked int
	last    Decision
}

func newHarness(t *testing.T, s State) *harness {
	return &harness{t: t, state: s, now: epoch}
}

func (h *harness) run(call func(State) Decision) Decision {
	h.t.Helper()
	h.now = h.now.Add(time.Second)
	before := h.state.Clone()
	a, b := call(h.state.Clone()), call(h.state.Clone())
	if !sameDecision(a, b) {
		h.t.Fatalf("decisions differ between two runs:\n%+v\n%+v", a, b)
	}
	if got := call(h.state); !sameDecision(got, a) {
		h.t.Fatalf("decision differs when run on the original argument")
	}
	if !reflect.DeepEqual(h.state, before) {
		h.t.Fatalf("the argument state was modified")
	}
	h.checked++
	h.state, h.last = a.State, a
	return a
}

func sameDecision(a, b Decision) bool {
	if !reflect.DeepEqual(a.State, b.State) || !reflect.DeepEqual(a.Events, b.Events) || !reflect.DeepEqual(a.Actions, b.Actions) {
		return false
	}
	if a.Reply == nil || b.Reply == nil {
		return a.Reply == b.Reply
	}
	return errors.Is(a.Reply.Err, b.Reply.Err) && errors.Is(b.Reply.Err, a.Reply.Err) && a.Reply.Outcome == b.Reply.Outcome &&
		a.Reply.Unchanged == b.Reply.Unchanged && a.Reply.Sequence == b.Reply.Sequence
}

func (h *harness) apply(in Input) Decision {
	h.t.Helper()
	return h.run(func(s State) Decision { return Apply(s, in, h.now) })
}

func (h *harness) round() Decision {
	h.t.Helper()
	return h.run(func(s State) Decision { return Round(s, h.now) })
}

// fetched answers the fetch under key with the recorded tip, as nothing outside the train moved the target branch.
func (h *harness) fetched(key ActionKey) Decision {
	h.t.Helper()
	return h.apply(FetchDone{Key: key, Tip: h.state.Branch.RecordedTip})
}

func (h *harness) entry(seq SequenceNumber) BoardingEntry {
	h.t.Helper()
	e := h.state.entryBySequence(seq)
	if e == nil {
		h.t.Fatalf("no entry %d", seq)
	}
	return *e
}

func (h *harness) segment(id SegmentID) Segment {
	h.t.Helper()
	for _, g := range h.state.Segments {
		if g.ID == id {
			return g
		}
	}
	h.t.Fatalf("no segment %d", id)
	return Segment{}
}

func only[T Action](t *testing.T, d Decision) T {
	t.Helper()
	if len(d.Actions) != 1 {
		t.Fatalf("want exactly one action, got %+v", d.Actions)
	}
	a, ok := d.Actions[0].(T)
	if !ok {
		t.Fatalf("action is %T, want %T", d.Actions[0], a)
	}
	return a
}

func submit(unit UnitRef, opts ...func(*Submit)) Submit {
	in := Submit{
		Unit: unit, Approval: ApprovalRef("ap-" + string(unit)), Priority: PriorityRegular,
		Commits: CommitRange{From: "base", To: CommitRef(unit) + "-head"}, Location: BuildLocationRef("loc-" + string(unit)),
	}
	for _, o := range opts {
		o(&in)
	}
	return in
}

func priority(in *Submit) { in.Priority = PriorityHigh }

func dependsOn(unit UnitRef, step DependencyStep) func(*Submit) {
	return func(in *Submit) { in.Dependencies = append(in.Dependencies, Dependency{Unit: unit, Step: step}) }
}

// nextFetch returns the fetch that starts the next build: the one the last call issued, as the round in which a
// build ends starts the next, or else the one a new round issues.
func (h *harness) nextFetch() Fetch {
	h.t.Helper()
	if f := find0[Fetch](h.last); len(f) == 1 {
		return f[0]
	}
	return find[Fetch](h.t, h.round())
}

// build runs the build of the queue head from its fetch to boarding, replaying onto the tip reported for the
// replay, and returns the segment identifier. The fetch is the one the last call issued, as the round that ended
// the build before it starts this one, or else the only action of a new round.
func (h *harness) build(tip CommitRef) SegmentID {
	h.t.Helper()
	fetch := find0[Fetch](h.last)
	if len(fetch) != 1 {
		fetch = []Fetch{only[Fetch](h.t, h.round())}
	}
	h.fetched(fetch[0].Key())
	replay := only[Replay](h.t, h.round())
	h.apply(ReplayDone{Key: replay.Key(), Tip: tip})
	check := only[RunBasicCheck](h.t, h.round())
	h.apply(BasicCheckDone{Key: check.Key()})
	push := only[Push](h.t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	d := h.round()
	if len(d.Events) != 1 {
		h.t.Fatalf("boarding events: %+v", d.Events)
	}
	ev, ok := d.Events[0].(Boarded)
	if !ok {
		h.t.Fatalf("event is %T", d.Events[0])
	}
	return ev.Segment
}

// land builds the queue head onto tip, passes its check, lands it and returns the segment identifier.
func (h *harness) land(tip CommitRef) SegmentID {
	h.t.Helper()
	seg := h.build(tip)
	h.apply(CheckStartDone{Key: find[StartCheck](h.t, h.round()).Key(), Request: CheckRequestRef("cr-" + tip)})
	h.apply(CheckConcluded{Key: find[ReadConclusion](h.t, h.round()).Key(), Conclusion: ConclusionPassed})
	h.apply(FastForwardDone{Key: find[FastForward](h.t, h.round()).Key(), Outcome: FastForwardSucceeded})
	if g := h.segment(seg); g.Status != SegmentLanded {
		h.t.Fatalf("segment %+v did not land", g)
	}
	return seg
}

// wantReply applies in and fails unless the reply is exactly want and, when want is a rejection or says nothing
// changed, the state stays as before with no event or action.
func (h *harness) wantReply(in Input, want Reply) Decision {
	h.t.Helper()
	before := h.state.Clone()
	d := h.apply(in)
	if d.Reply == nil || !errors.Is(d.Reply.Err, want.Err) || d.Reply.Outcome != want.Outcome ||
		d.Reply.Unchanged != want.Unchanged || d.Reply.Sequence != want.Sequence {
		h.t.Fatalf("%T: reply %+v, want %+v", in, d.Reply, want)
	}
	if (want.Err != nil || want.Unchanged) && (!reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0) {
		h.t.Fatalf("%T with reply %+v changed something: %+v", in, want, d)
	}
	return d
}

func TestDecisionIsDeterministic(t *testing.T) {
	h := newHarness(t, baseState())
	if r := h.apply(submit("U")).Reply; r == nil || r.Err != nil {
		t.Fatalf("submit reply %+v", r)
	}
	seg := h.build("U1")
	start := only[StartCheck](t, h.round())
	h.apply(CheckStartDone{Key: start.Key(), Request: "cr1", Link: "link1"})
	poll := only[ReadConclusion](t, h.round())
	h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPassed})
	ff := only[FastForward](t, h.round())
	h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardUnknown})
	h.apply(TipReadDone{Key: h.state.Branch.TipRead, Tip: "T0", Exists: true})
	h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
	if h.segment(seg).Status != SegmentLanded {
		t.Fatalf("segment %+v", h.segment(seg))
	}
	if h.checked < 15 {
		t.Fatalf("only %d decisions were checked", h.checked)
	}
}

func TestStaleResultsDiscarded(t *testing.T) {
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	fetch := only[Fetch](t, h.round())
	h.fetched(fetch.Key())
	replay := only[Replay](t, h.round())

	cases := []struct {
		name string
		in   Input
	}{
		{"replay with an outdated key", ReplayDone{Key: "replay/1/0", Tip: "X"}},
		{"replay with an empty key", ReplayDone{Tip: "X"}},
		{"conclusion for a segment not checking", CheckConcluded{Key: "conclude/1", Conclusion: ConclusionPassed}},
		{"fast-forward without intent", FastForwardDone{Key: "ff/1", Outcome: FastForwardSucceeded}},
		{"observation nobody waits for", TipReadDone{Key: "tip/main/U1", Tip: "U1", Exists: true}},
		{"observation issued before the recorded tip moved", TipReadDone{Key: observeKey("main", "T-1"), Tip: "X", Exists: true}},
		{"check start nobody waits for", CheckStartDone{Key: "check/1", Request: "cr"}},
	}
	for _, c := range cases {
		before := h.state.Clone()
		d := h.apply(c.in)
		if !reflect.DeepEqual(d.State, before) || len(d.Actions) != 0 || len(d.Events) != 0 {
			t.Errorf("%s changed something: %+v", c.name, d)
		}
	}
	if h.entry(1).Build.StepKey != replay.Key() {
		t.Fatalf("the build no longer waits for its replay")
	}

	// A push result for an abandoned build deletes the pushed branch and nothing else.
	d := h.apply(PushDone{Key: "push/9/9", Branch: "train/9"})
	c := only[Cleanup](t, d)
	if c.Branch != "train/9" || !reflect.DeepEqual(d.State, h.state) {
		t.Fatalf("cleanup %+v", c)
	}
}

func TestQueueHeadPriorityAndDependencies(t *testing.T) {
	head := func(t *testing.T, s State) SequenceNumber {
		t.Helper()
		c := s.Clone()
		e := c.queueHead()
		if e == nil {
			return 0
		}
		return e.Sequence
	}
	submitAll := func(t *testing.T, s State, ins ...Submit) State {
		t.Helper()
		h := newHarness(t, s)
		for _, in := range ins {
			h.apply(in)
		}
		return h.state
	}

	t.Run("priority before regular, then sequence", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A"), submit("B", priority), submit("C", priority), submit("D"))
		if got := head(t, s); got != 2 {
			t.Fatalf("head %d, want 2", got)
		}
		s.Entries[1].Status = EntryOnTrain
		if got := head(t, s); got != 3 {
			t.Fatalf("head %d, want 3", got)
		}
		s.Entries[2].Status = EntryOnTrain
		if got := head(t, s); got != 1 {
			t.Fatalf("head %d, want 1", got)
		}
	})

	t.Run("boarded dependency on the same branch", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A", dependsOn("B", DependencyBoarded)), submit("B"))
		if got := head(t, s); got != 2 {
			t.Fatalf("head %d, want 2: A waits for B", got)
		}
		s.Entries[1].Status = EntryOnTrain
		if got := head(t, s); got != 0 {
			t.Fatalf("head %d, want none: an entry on the train without a segment has not boarded", got)
		}
		s.Segments = []Segment{{ID: 1, Entry: 2, Position: 1, Status: SegmentChecking}}
		if got := head(t, s); got != 1 {
			t.Fatalf("head %d, want 1: B is on the train", got)
		}
	})

	t.Run("landed dependency on the same branch", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A", dependsOn("B", DependencyLanded)), submit("B"))
		s.Entries[1].Status = EntryOnTrain
		s.Segments = []Segment{{ID: 1, Entry: 2, Position: 1, Status: SegmentPassed}}
		if got := head(t, s); got != 0 {
			t.Fatalf("head %d, want none: B is not landed", got)
		}
		s.Entries[1].Status = EntryLanded
		s.Segments[0].Status = SegmentLanded
		if got := head(t, s); got != 1 {
			t.Fatalf("head %d, want 1", got)
		}
	})

	t.Run("dependency on another target branch counts only when landed", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A", dependsOn("F", DependencyBoarded)))
		if got := head(t, s); got != 0 {
			t.Fatalf("head %d, want none", got)
		}
		s.ForeignLanded = map[UnitRef]bool{"F": false}
		if got := head(t, s); got != 0 {
			t.Fatalf("head %d, want none: F has not landed", got)
		}
		s.ForeignLanded["F"] = true
		if got := head(t, s); got != 1 {
			t.Fatalf("head %d, want 1", got)
		}
	})

	t.Run("dependency on a unit never submitted is unmet", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A", dependsOn("Z", DependencyLanded)), submit("B", priority, dependsOn("Z", DependencyBoarded)))
		if got := head(t, s); got != 0 {
			t.Fatalf("head %d, want none", got)
		}
	})

	t.Run("an unmet head does not let a later entry build past the start conditions", func(t *testing.T) {
		s := submitAll(t, baseState(), submit("A"))
		s.Paused = true
		h := newHarness(t, s)
		if d := h.round(); len(d.Actions) != 0 || h.entry(1).Status != EntryQueued {
			t.Fatalf("a paused project started a build: %+v", d)
		}
	})
}

// TestQueueHeadSelection checks that an entry waiting for its base after an answer to end as landed is not the
// queue head, does not occupy it and does not make a held segment yield to it.
func TestQueueHeadSelection(t *testing.T) {
	awaiting := func(h *harness, seq SequenceNumber, base CommitRef) {
		h.state.entryBySequence(seq).LandAsLandedBase = base
	}

	for _, first := range []Submit{submit("A"), submit("A", priority)} {
		t.Run("skipped, the regular entry behind it builds ("+string(first.Priority)+")", func(t *testing.T) {
			h := newHarness(t, baseState())
			h.apply(first)
			h.apply(submit("B"))
			h.apply(submit("W"))
			h.state.entryBySequence(3).Status = EntryOnTrain
			h.state.Segments = []Segment{{
				ID: 1, Entry: 3, Position: 1, Base: "T0", Tip: "W1", Branch: "train/1", Status: SegmentChecking, CheckKey: "check/1",
			}}
			h.state.NextSegment = 2
			awaiting(h, 1, "W1")
			if fetch := only[Fetch](t, h.round()); fetch.Location != "loc-B" {
				t.Fatalf("fetch %+v", fetch)
			}
			wantEntry(t, h.entry(1), EntryQueued, 1)
		})
	}

	t.Run("does not occupy the head", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("A"))
		h.apply(submit("B"))
		awaiting(h, 1, "B1")
		h.apply(Hold{Unit: "A"})
		h.apply(Hold{Unit: "B"})
		if !h.entry(1).BlockingSince.IsZero() || h.entry(2).BlockingSince.IsZero() {
			t.Fatalf("blocking since %v and %v", h.entry(1).BlockingSince, h.entry(2).BlockingSince)
		}
	})

	t.Run("a held segment does not yield to it", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		awaiting(h, 2, "U1")
		if d := h.round(); len(voidedEvents(d)) != 0 || h.segment(1).Status == SegmentVoided || len(find0[ResumeSandbox](d)) != 0 {
			t.Fatalf("voided or prepared: %+v", d)
		}
	})
}

func TestSubmitRules(t *testing.T) {
	h := newHarness(t, baseState())
	for _, r := range []CommitRange{{From: "a", To: "a"}, {From: "a", To: ""}} {
		in := submit("U")
		in.Commits = r
		d := h.apply(in)
		if d.Reply == nil || !errors.Is(d.Reply.Err, ErrEmptyCommitRange) || len(h.state.Entries) != 0 || h.state.NextSequence != 1 {
			t.Fatalf("empty range %+v: %+v", r, d)
		}
	}
	h.apply(submit("U"))
	before := h.state.Clone()
	if d := h.apply(submit("U")); d.Reply == nil || d.Reply.Err != nil || !reflect.DeepEqual(d.State, before) {
		t.Fatalf("repeat of the same approval: %+v", d)
	}
	other := submit("U")
	other.Approval = "ap-other"
	if d := h.apply(other); d.Reply == nil || !errors.Is(d.Reply.Err, ErrOtherUnfinishedEntry) || !reflect.DeepEqual(d.State, before) {
		t.Fatalf("another approval: %+v", d)
	}
	h.apply(submit("V"))
	if e := h.entry(2); e.Sequence != 2 || h.state.NextSequence != 3 {
		t.Fatalf("second entry %+v, next %d", e, h.state.NextSequence)
	}
}

// TestSubmitIdempotency checks the replies of submit: a landed unit gets its outcome whatever the approval, an
// unfinished entry is met again, and a new entry, also after an alight, reports its sequence number.
func TestSubmitIdempotency(t *testing.T) {
	t.Run("a new entry", func(t *testing.T) {
		s := baseState()
		s.NextSequence = 7
		h := newHarness(t, s)
		h.wantReply(submit("U"), Reply{Sequence: 7})
		wantEntry(t, h.entry(7), EntryQueued, 7)
	})

	t.Run("an unfinished entry is met again", func(t *testing.T) {
		s := baseState()
		s.NextSequence = 4
		h := newHarness(t, s)
		h.apply(submit("U"))
		h.wantReply(submit("U"), Reply{Unchanged: true, Sequence: 4})
		h.build("U1")
		wantEntry(t, h.entry(4), EntryOnTrain, 4)
		h.wantReply(submit("U"), Reply{Unchanged: true, Sequence: 4})
	})

	t.Run("a landed unit returns landed and creates no entry", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.land("U1")
		wantEntry(t, h.entry(1), EntryLanded, 1)
		other := submit("U")
		other.Approval = "ap-other"
		for _, in := range []Submit{submit("U"), other} {
			h.wantReply(in, Reply{Outcome: EntryLanded, Unchanged: true})
		}
		if len(h.state.Entries) != 1 || h.state.NextSequence != 2 {
			t.Fatalf("entries %+v, next %d", h.state.Entries, h.state.NextSequence)
		}
	})

	t.Run("an alighted unit gets a new entry with a new sequence number", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.wantReply(Alight{Unit: "U"}, Reply{})
		h.wantReply(Alight{Unit: "U"}, Reply{Outcome: EntryAlighted, Unchanged: true})
		h.wantReply(submit("U"), Reply{Sequence: 2})
		wantEntry(t, h.entry(1), EntryAlighted, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
	})
}
