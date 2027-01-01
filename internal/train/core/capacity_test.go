package core

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"
)

// awaiting is a boarding entry on the train whose segment awaits its check.
type awaiting struct {
	seq      SequenceNumber
	priority Priority
	urgent   bool
	held     bool
}

// awaitingState returns a state of target branch name whose train holds one segment awaiting check for each of
// entries, front first; segment identifiers count from 1 in that order.
func awaitingState(name BranchRef, entries ...awaiting) State {
	s := baseState()
	s.Branch.Name = name
	for i, a := range entries {
		id := SegmentID(i + 1)
		s.Entries = append(s.Entries, BoardingEntry{
			Sequence: a.seq, Unit: UnitRef(fmt.Sprintf("u%d", a.seq)), Priority: a.priority, Urgent: a.urgent,
			Status: EntryOnTrain, Held: a.held,
		})
		s.Segments = append(s.Segments, Segment{
			ID: id, Entry: a.seq, Position: i + 1, Tip: CommitRef(fmt.Sprintf("tip%d", a.seq)),
			Branch: segmentBranch(name, id), Status: SegmentAwaitingCheck, Urgent: a.urgent,
		})
		s.NextSequence = max(s.NextSequence, a.seq+1)
	}
	s.NextSegment = SegmentID(len(entries) + 1)
	return s
}

func claimedSegments(claims []CapacityClaim) []SegmentID {
	ids := []SegmentID{}
	for _, c := range claims {
		ids = append(ids, c.Segment)
	}
	return ids
}

// startedSegments returns the segments whose checks d starts, in order, and fails on any other action.
func startedSegments(t *testing.T, s State, d Decision) []SegmentID {
	t.Helper()
	ids := []SegmentID{}
	for _, a := range d.Actions {
		start, ok := a.(StartCheck)
		if !ok {
			t.Fatalf("action %T%+v", a, a)
		}
		g := d.State.segmentByKey(start.Key(), func(g *Segment) ActionKey { return g.CheckKey })
		if g == nil || g.Status != SegmentChecking || start.Branch != g.Branch || start.Tip != g.Tip {
			t.Fatalf("start %+v for segment %+v", start, g)
		}
		ids = append(ids, g.ID)
	}
	for _, g := range d.State.Segments {
		if g.Status == SegmentChecking && !slices.Contains(ids, g.ID) && s.segmentByID(g.ID).Status != SegmentChecking {
			t.Fatalf("segment %d is checking without a start", g.ID)
		}
	}
	return ids
}

// TestCapacityOrdering checks that claims are ordered urgent first, then by priority, then by sequence number;
// that held entries, a paused project and segments that are not urgent during a breakage make no claim and block
// none; that a claim's usage is the latest conclusion's number of checks, at least 1; and that every claim starts
// when the platform gives no capacity.
func TestCapacityOrdering(t *testing.T) {
	regular, high := PriorityRegular, PriorityHigh
	mixed := func() State {
		return awaitingState("main",
			awaiting{seq: 1, priority: regular},
			awaiting{seq: 2, priority: high},
			awaiting{seq: 3, priority: regular, urgent: true},
			awaiting{seq: 4, priority: high},
			awaiting{seq: 5, priority: high, urgent: true, held: true},
		)
	}

	t.Run("order", func(t *testing.T) {
		claims := CapacityClaims(mixed())
		if got, want := claimedSegments(claims), []SegmentID{3, 2, 4, 1}; !slices.Equal(got, want) {
			t.Fatalf("claims %v, want %v", got, want)
		}
		want := CapacityClaim{Segment: 3, Urgent: true, Priority: regular, Sequence: 3, Usage: 1}
		if claims[0] != want {
			t.Fatalf("first claim %+v, want %+v", claims[0], want)
		}
	})

	t.Run("no capacity provided", func(t *testing.T) {
		s := mixed()
		d := newHarness(t, s).round()
		if got, want := startedSegments(t, s, d), []SegmentID{3, 2, 4, 1}; !slices.Equal(got, want) {
			t.Fatalf("started %v, want %v", got, want)
		}
		if g := d.State.segmentByID(5); g.Status != SegmentAwaitingCheck {
			t.Fatalf("held entry's segment %+v", g)
		}
	})

	t.Run("paused", func(t *testing.T) {
		s := mixed()
		s.Paused = true
		s.Capacity = CapacityGrant{Provided: true, Grant: 10}
		if claims := CapacityClaims(s); len(claims) != 0 {
			t.Fatalf("claims %+v", claims)
		}
		d := newHarness(t, s).round()
		if got := startedSegments(t, s, d); len(got) != 0 || d.State.Capacity != s.Capacity {
			t.Fatalf("started %v, capacity %+v", got, d.State.Capacity)
		}
	})

	t.Run("breakage", func(t *testing.T) {
		s := mixed()
		s.Branch.Broken = true
		if got, want := claimedSegments(CapacityClaims(s)), []SegmentID{3}; !slices.Equal(got, want) {
			t.Fatalf("claims %v, want %v", got, want)
		}
	})

	excluded := []struct {
		name  string
		state func() State
	}{
		{"held entry", func() State {
			return awaitingState("main", awaiting{seq: 1, priority: high, held: true}, awaiting{seq: 2, priority: regular})
		}},
		{"not urgent during a breakage", func() State {
			s := awaitingState("main", awaiting{seq: 1, priority: high}, awaiting{seq: 2, priority: regular, urgent: true})
			s.Branch.Broken = true
			return s
		}},
	}
	for _, c := range excluded {
		t.Run(c.name+" does not block", func(t *testing.T) {
			s := c.state()
			s.Capacity = CapacityGrant{Provided: true, Grant: 1}
			d := newHarness(t, s).round()
			if got, want := startedSegments(t, s, d), []SegmentID{2}; !slices.Equal(got, want) {
				t.Fatalf("started %v, want %v", got, want)
			}
			if d.State.Capacity.Grant != 0 || d.State.segmentByID(1).Status != SegmentAwaitingCheck {
				t.Fatalf("capacity %+v, segment 1 %+v", d.State.Capacity, d.State.segmentByID(1))
			}
		})
	}

	t.Run("usage", func(t *testing.T) {
		s := awaitingState("main", awaiting{seq: 1, priority: regular}, awaiting{seq: 2, priority: regular})
		if c := CapacityClaims(s); c[0].Usage != 1 {
			t.Fatalf("usage before any conclusion: %+v", c)
		}
		g := &s.Segments[0]
		g.Status, g.CheckRequest, g.CheckKey = SegmentChecking, "cr1", "conclude/1"
		checks := []Check{{Ref: "a"}, {Ref: "b"}, {Ref: "c"}}
		d := Apply(s, CheckConcluded{Key: "conclude/1", Conclusion: ConclusionPassed, Checks: checks}, epoch)
		want := []CapacityClaim{{Segment: 2, Priority: regular, Sequence: 2, Usage: 3}}
		if c := CapacityClaims(d.State); !reflect.DeepEqual(c, want) {
			t.Fatalf("claims after a conclusion with three checks %+v, want %+v", c, want)
		}
	})
}

// TestNoOvertaking checks that in a round the first claim that does not fit in the grant stops every claim behind
// it, and that the returned grant is lowered by what started.
func TestNoOvertaking(t *testing.T) {
	three := func(grant int) State {
		s := awaitingState("main",
			awaiting{seq: 1, priority: PriorityRegular},
			awaiting{seq: 2, priority: PriorityRegular},
			awaiting{seq: 3, priority: PriorityRegular},
		)
		s.Branch.CheckUsage = 2
		s.Capacity = CapacityGrant{Provided: true, Grant: grant}
		return s
	}
	cases := []struct {
		grant, left int
		started     []SegmentID
	}{
		{grant: 0, left: 0, started: []SegmentID{}},
		{grant: 1, left: 1, started: []SegmentID{}},
		{grant: 3, left: 1, started: []SegmentID{1}},
		{grant: 4, left: 0, started: []SegmentID{1, 2}},
		{grant: 7, left: 1, started: []SegmentID{1, 2, 3}},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("grant %d", c.grant), func(t *testing.T) {
			s := three(c.grant)
			d := newHarness(t, s).round()
			if got := startedSegments(t, s, d); !slices.Equal(got, c.started) {
				t.Fatalf("started %v, want %v", got, c.started)
			}
			if want := (CapacityGrant{Provided: true, Grant: c.left}); d.State.Capacity != want {
				t.Fatalf("capacity %+v, want %+v", d.State.Capacity, want)
			}
		})
	}

	t.Run("smaller claim behind", func(t *testing.T) {
		claims := []CapacityClaim{{Segment: 1, Usage: 1}, {Segment: 2, Usage: 3}, {Segment: 3, Usage: 1}}
		if got, want := AllocateCapacity(claims, 3, true), []bool{true, false, false}; !slices.Equal(got, want) {
			t.Fatalf("started %v, want %v", got, want)
		}
	})
}

// TestAllocateCapacity checks the allocation over the merged claims of a project: strict order, a first claim larger
// than the free capacity, zero free capacity starting nothing even with no check of the project running, and grants
// from the allocation that make each branch's round start exactly the claims allocated to it.
func TestAllocateCapacity(t *testing.T) {
	claim := func(usage int) CapacityClaim { return CapacityClaim{Usage: usage} }
	cases := []struct {
		name          string
		claims        []CapacityClaim
		free          int
		othersRunning bool
		want          []bool
	}{
		{"none", nil, 3, false, []bool{}},
		{"all fit", []CapacityClaim{claim(1), claim(2)}, 3, true, []bool{true, true}},
		{
			"stop at the first that does not fit",
			[]CapacityClaim{claim(2), claim(1), claim(1), claim(1)},
			3, true,
			[]bool{true, true, false, false},
		},
		{
			"larger than the whole capacity, first, nothing running",
			[]CapacityClaim{claim(5), claim(1)},
			3, false,
			[]bool{true, false},
		},
		{
			"larger than the whole capacity, first, others running",
			[]CapacityClaim{claim(5), claim(1)},
			3, true,
			[]bool{false, false},
		},
		{
			"larger than the whole capacity, not first",
			[]CapacityClaim{claim(1), claim(5), claim(1)},
			3, false,
			[]bool{true, false, false},
		},
		{"zero free, others running", []CapacityClaim{claim(1), claim(1)}, 0, true, []bool{false, false}},
		{"zero free, nothing running", []CapacityClaim{claim(1), claim(1)}, 0, false, []bool{false, false}},
		{"zero free, a larger claim first, nothing running", []CapacityClaim{claim(5)}, 0, false, []bool{false}},
		{"one free, a larger claim first, nothing running", []CapacityClaim{claim(5), claim(1)}, 1, false, []bool{true, false}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := AllocateCapacity(c.claims, c.free, c.othersRunning); !slices.Equal(got, c.want) {
				t.Fatalf("started %v, want %v", got, c.want)
			}
		})
	}

	t.Run("grants from the allocation", func(t *testing.T) {
		main := awaitingState("main", awaiting{seq: 1, priority: PriorityRegular}, awaiting{seq: 4, priority: PriorityHigh})
		main.Branch.CheckUsage = 2
		dev := awaitingState("dev", awaiting{seq: 2, priority: PriorityRegular}, awaiting{seq: 3, priority: PriorityHigh})
		type owned struct {
			branch int
			claim  CapacityClaim
		}
		var merged []owned
		for b, s := range []State{main, dev} {
			for _, c := range CapacityClaims(s) {
				merged = append(merged, owned{b, c})
			}
		}
		slices.SortStableFunc(merged, func(x, y owned) int {
			return cmp.Or(cmp.Compare(claimRank(x.claim), claimRank(y.claim)), cmp.Compare(x.claim.Sequence, y.claim.Sequence))
		})
		claims := make([]CapacityClaim, len(merged))
		for i, o := range merged {
			claims[i] = o.claim
		}
		start := AllocateCapacity(claims, 4, false)
		if want := []bool{true, true, false, false}; !slices.Equal(start, want) {
			t.Fatalf("started %v, want %v", start, want)
		}
		grants := make([]int, 2)
		want := make([][]SegmentID, 2)
		for i, o := range merged {
			if start[i] {
				grants[o.branch] += o.claim.Usage
				want[o.branch] = append(want[o.branch], o.claim.Segment)
			}
		}
		for b, s := range []State{main, dev} {
			s.Capacity = CapacityGrant{Provided: true, Grant: grants[b]}
			d := newHarness(t, s).round()
			if got := startedSegments(t, s, d); !slices.Equal(got, want[b]) || d.State.Capacity.Grant != 0 {
				t.Fatalf("branch %s started %v with capacity %+v left, want %v", s.Branch.Name, got, d.State.Capacity, want[b])
			}
		}
	})
}

// TestConclusionPollInterval checks that a checking segment's conclusion is read at once after its check starts,
// not again while a read is in flight, and after a pending result only once the poll interval has passed.
func TestConclusionPollInterval(t *testing.T) {
	s := baseState()
	s.Params.PollInterval = time.Minute
	h := newHarness(t, s)
	h.apply(submit("U"))
	seg := h.build("U1")
	start := only[StartCheck](t, h.round())
	h.apply(CheckStartDone{Key: start.Key(), Request: "cr1"})

	poll := only[ReadConclusion](t, h.round())
	if d := h.round(); len(d.Actions) != 0 {
		t.Fatalf("a round with a read in flight emitted %+v", d.Actions)
	}
	h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPending})
	pendingAt := h.now
	if g := h.segment(seg); !g.PolledAt.Equal(pendingAt) || g.CheckKey != "" {
		t.Fatalf("segment after a pending result %+v", g)
	}

	// The harness moves the clock one second before each call.
	h.now = pendingAt.Add(time.Minute - 2*time.Second)
	if d := h.round(); len(d.Actions) != 0 {
		t.Fatalf("a round before the interval emitted %+v", d.Actions)
	}
	poll = only[ReadConclusion](t, h.round())
	if h.now.Sub(pendingAt) != time.Minute || poll.Request != "cr1" {
		t.Fatalf("read %+v at %v after the pending result", poll, h.now.Sub(pendingAt))
	}
	if d := h.round(); len(d.Actions) != 0 {
		t.Fatalf("a second read while one is in flight: %+v", d.Actions)
	}
}
