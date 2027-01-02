package core

import (
	"reflect"
	"slices"
	"testing"
	"time"
)

func at(minute int) time.Time { return epoch.Add(time.Duration(minute) * time.Minute) }

// explainState is a target branch at T0 with room for two segments and an observation in flight.
func explainState() State {
	s := baseState()
	s.Params.MaxSegments = 2
	return s
}

func queuedEntry(seq SequenceNumber, u UnitRef, since int) BoardingEntry {
	return BoardingEntry{
		Sequence: seq, Unit: u, Priority: PriorityRegular, Location: location(u), Status: EntryQueued, Since: at(since),
	}
}

func entryIn(seq SequenceNumber, u UnitRef, st EntryStatus, since int) BoardingEntry {
	e := queuedEntry(seq, u, since)
	e.Status = st
	return e
}

// trainSegment is segment id of entry seq at position pos, based on the tip of the segment before it.
func trainSegment(id SegmentID, seq SequenceNumber, pos int, st SegmentStatus, since int) Segment {
	base := CommitRef("T0")
	if pos > 1 {
		base = CommitRef("t" + string(rune('0'+id-1)))
	}
	return Segment{
		ID: id, Entry: seq, Position: pos, Base: base, Tip: CommitRef("t" + string(rune('0'+id))),
		Branch: segmentBranch(id), Status: st, StatusTimes: map[SegmentStatus]time.Time{st: at(since)},
	}
}

func wantExplainedEntry(t *testing.T, x Explanation, seq SequenceNumber, want EntryExplanation) {
	t.Helper()
	got, ok := x.Entries[seq]
	if !ok {
		t.Fatalf("entry %d not explained; entries %+v", seq, x.Entries)
	}
	if got.Reason != want.Reason || got.Behind != want.Behind || !slices.Equal(got.Waits, want.Waits) ||
		!slices.Equal(got.Unmet, want.Unmet) || !slices.Equal(got.HeldInBase, want.HeldInBase) {
		t.Fatalf("entry %d:\n got %+v\nwant %+v", seq, got, want)
	}
}

func wantExplainedSegment(t *testing.T, x Explanation, id SegmentID, want ...Wait) {
	t.Helper()
	got, ok := x.Segments[id]
	if !ok {
		t.Fatalf("segment %d not explained; segments %+v", id, x.Segments)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("segment %d:\n got %+v\nwant %+v", id, got, want)
	}
}

// TestExplainEntryRows checks what each kind of boarding entry waits for, with its display reason.
func TestExplainEntryRows(t *testing.T) {
	type row struct {
		name  string
		state func() State
		seq   SequenceNumber
		want  EntryExplanation
	}
	rows := []row{
		{"held", func() State {
			s := explainState()
			e := queuedEntry(1, "a", 1)
			e.Held, e.HeldAt = true, at(5)
			s.Entries = []BoardingEntry{e}
			return s
		}, 1, EntryExplanation{Reason: WaitingHeld, Waits: []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(5)}}}},
		{"paused", func() State {
			s := explainState()
			s.Paused, s.PausedAt = true, at(7)
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1)}
			return s
		}, 1, EntryExplanation{Reason: WaitingPaused, Waits: []Wait{{On: WaitOnPaused, Since: at(7)}}}},
		{"land-as-landed base", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryOnTrain, 1)
			a.Held, a.HeldAt = true, at(2)
			c := queuedEntry(3, "c", 4)
			c.LandAsLandedBase = "t2"
			s.Entries = []BoardingEntry{a, entryIn(2, "b", EntryOnTrain, 1), c}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1), trainSegment(2, 2, 2, SegmentChecking, 1)}
			return s
		}, 3, EntryExplanation{Reason: WaitingBaseLanding, HeldInBase: []UnitRef{"a"}, Waits: []Wait{
			{On: WaitOnSegment, Segment: 1, Since: at(4)},
			{On: WaitOnSegment, Segment: 2, Since: at(4)},
			{On: WaitOnHeldInBase, Unit: "a", Since: at(4)},
		}}},
		{"dependency", func() State {
			s := explainState()
			b := queuedEntry(2, "b", 3)
			b.Dependencies = []Dependency{{Unit: "a", Step: DependencyLanded}}
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1), b}
			return s
		}, 2, EntryExplanation{
			Reason: WaitingDependency, Unmet: []Dependency{{Unit: "a", Step: DependencyLanded}},
			Waits: []Wait{{On: WaitOnDependency, Unit: "a", Until: DependencyLanded, Since: at(3)}},
		}},
		{"behind the unit ahead", func() State {
			s := explainState()
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1), queuedEntry(2, "b", 2)}
			return s
		}, 2, EntryExplanation{Reason: WaitingHead, Behind: "a", Waits: []Wait{{On: WaitOnUnitAhead, Unit: "a", Since: at(2)}}}},
		{"behind the build", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryBuilding, 1)
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepReplay, StepKey: "replay/1/1"}
			s.Entries = []BoardingEntry{a, queuedEntry(2, "b", 2)}
			return s
		}, 2, EntryExplanation{Reason: WaitingHead, Behind: "a", Waits: []Wait{{On: WaitOnUnitAhead, Unit: "a", Since: at(2)}}}},
		{"behind an alighted entry's step", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryAlighted, 1)
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepReplay, StepKey: "replay/1/1"}
			s.Entries = []BoardingEntry{a, queuedEntry(2, "b", 2)}
			return s
		}, 2, EntryExplanation{Waits: []Wait{{On: WaitOnAction, Action: "replay/1/1"}}}},
		{"alighted with a step in flight", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryAlighted, 1)
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepBasicCheck, StepKey: "basic_check/1/1"}
			s.Entries = []BoardingEntry{a}
			return s
		}, 1, EntryExplanation{Waits: []Wait{{On: WaitOnAction, Action: "basic_check/1/1"}}}},
		{"head during a breakage", func() State {
			s := explainState()
			s.Branch.Broken, s.Branch.FailingCommit = true, "T0"
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1)}
			return s
		}, 1, EntryExplanation{Reason: WaitingTargetBroken, Waits: []Wait{{On: WaitOnTargetBroken}}}},
		{"head of a full train", func() State {
			s := explainState()
			s.Entries = []BoardingEntry{
				entryIn(1, "a", EntryOnTrain, 1), entryIn(2, "b", EntryOnTrain, 1), queuedEntry(3, "c", 2),
			}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentChecking, 1), trainSegment(2, 2, 2, SegmentChecking, 1)}
			return s
		}, 3, EntryExplanation{Reason: WaitingTrainFull, Waits: []Wait{{On: WaitOnSegment, Segment: 1, Since: at(2)}}}},
		{"head behind a failed segment", func() State {
			s := explainState()
			g := trainSegment(1, 1, 1, SegmentFailed, 1)
			g.RetryDue = true
			s.Entries = []BoardingEntry{entryIn(1, "a", EntryOnTrain, 1), queuedEntry(2, "b", 2)}
			s.Segments = []Segment{g}
			return s
		}, 2, EntryExplanation{Reason: WaitingFailedSegment, Waits: []Wait{{On: WaitOnSegment, Segment: 1, Since: at(2)}}}},
		{"head after a fetch found another tip", func() State {
			s := explainState()
			s.Branch.FetchedTip, s.Branch.FetchedAgainst = "X1", "T0"
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1)}
			return s
		}, 1, EntryExplanation{Waits: []Wait{{On: WaitOnAction, Action: observeKey("main", "T0")}}}},
		{"head while a yield is prepared", func() State {
			s := explainState()
			s.Sandbox.RefusedMount = "/work"
			s.YieldPreparation = &YieldPreparation{Entry: 2, Segment: 1, ResumeKey: "yield_resume/2/1"}
			a := entryIn(1, "a", EntryOnTrain, 1)
			a.Held, a.HeldAt, a.BlockingSince = true, at(2), at(2)
			b := queuedEntry(2, "b", 3)
			b.Priority = PriorityHigh
			s.Entries = []BoardingEntry{a, b}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1)}
			return s
		}, 2, EntryExplanation{Reason: WaitingProjectSandbox, Waits: []Wait{
			{On: WaitOnAction, Action: "yield_resume/2/1"}, {On: WaitOnProjectSandbox},
		}}},
		{"head that can start", func() State {
			s := explainState()
			s.Entries = []BoardingEntry{queuedEntry(1, "a", 1)}
			return s
		}, 1, EntryExplanation{}},
		{"building", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryBuilding, 3)
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepFetch, StepKey: "fetch/1/1"}
			s.Entries = []BoardingEntry{a}
			return s
		}, 1, EntryExplanation{Waits: []Wait{{On: WaitOnBuild, Since: at(3)}}}},
		{"building and held with a step in flight", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryBuilding, 3)
			a.Held, a.HeldAt, a.HoldYieldPending = true, at(4), true
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepReplay, StepKey: "replay/1/1"}
			s.Entries = []BoardingEntry{a}
			return s
		}, 1, EntryExplanation{Reason: WaitingHeld, Waits: []Wait{
			{On: WaitOnOwnUnit, Unit: "a", Since: at(4)}, {On: WaitOnAction, Action: "replay/1/1"},
		}}},
		{"building in a paused project with a step in flight", func() State {
			s := explainState()
			s.Paused, s.PausedAt = true, at(6)
			a := entryIn(1, "a", EntryBuilding, 3)
			a.Build = &Build{Segment: 1, Base: "T0", Step: StepCredentials, CredentialsKey: "credentials/1/1"}
			s.Entries = []BoardingEntry{a}
			return s
		}, 1, EntryExplanation{Reason: WaitingPaused, Waits: []Wait{
			{On: WaitOnPaused, Since: at(6)}, {On: WaitOnAction, Action: "credentials/1/1"},
		}}},
		{"on the train", func() State {
			s := explainState()
			s.Entries = []BoardingEntry{entryIn(1, "a", EntryOnTrain, 3)}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentChecking, 3)}
			return s
		}, 1, EntryExplanation{Waits: []Wait{{On: WaitOnSegment, Segment: 1, Since: at(3)}}}},
		{"awaiting an answer", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryAwaitingAnswer, 3)
			a.Report = 1
			s.Entries = []BoardingEntry{a}
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonReplayConflict, IssuedAt: at(3)}}
			return s
		}, 1, EntryExplanation{Reason: WaitingAnswer, Waits: []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(3)}}}},
		{"awaiting an answer on a missing target", func() State {
			s := explainState()
			s.Branch.Missing = true
			a := entryIn(1, "a", EntryAwaitingAnswer, 3)
			a.Report = 1
			s.Entries = []BoardingEntry{a}
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonTargetMissing, IssuedAt: at(3)}}
			return s
		}, 1, EntryExplanation{Reason: WaitingTargetMissing, Waits: []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(3)}}}},
		{"head while the target branch is missing", func() State {
			s := explainState()
			s.Branch.Missing = true
			a := entryIn(1, "a", EntryAwaitingAnswer, 1)
			a.Report = 1
			s.Entries = []BoardingEntry{a, queuedEntry(2, "b", 2), queuedEntry(3, "c", 3)}
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonTargetMissing, IssuedAt: at(3)}}
			return s
		}, 2, EntryExplanation{Reason: WaitingTargetMissing, Waits: []Wait{{On: WaitOnTargetMissing}}}},
		{"behind the head while the target branch is missing", func() State {
			s := explainState()
			s.Branch.Missing = true
			s.Entries = []BoardingEntry{queuedEntry(2, "b", 2), queuedEntry(3, "c", 3)}
			return s
		}, 3, EntryExplanation{Reason: WaitingHead, Behind: "b", Waits: []Wait{{On: WaitOnUnitAhead, Unit: "b", Since: at(3)}}}},
		{"urgent head while the target branch is broken and missing", func() State {
			s := explainState()
			s.Branch.Broken, s.Branch.FailingCommit, s.Branch.Missing = true, "T0", true
			u := queuedEntry(1, "u", 1)
			u.Urgent = true
			s.Entries = []BoardingEntry{u, queuedEntry(2, "r", 2)}
			return s
		}, 1, EntryExplanation{Reason: WaitingTargetMissing, Waits: []Wait{{On: WaitOnTargetMissing}}}},
		{"held while awaiting an answer", func() State {
			s := explainState()
			a := entryIn(1, "a", EntryAwaitingAnswer, 3)
			a.Report, a.Held, a.HeldAt = 1, true, at(8)
			s.Entries = []BoardingEntry{a}
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonReplayConflict, IssuedAt: at(3)}}
			return s
		}, 1, EntryExplanation{Reason: WaitingHeld, Waits: []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(8)}}}},
		{"urgent behind urgent", func() State {
			s := explainState()
			s.Branch.Broken, s.Branch.FailingCommit = true, "T0"
			u, v := queuedEntry(1, "u", 1), queuedEntry(2, "v", 2)
			u.Urgent, v.Urgent = true, true
			s.Entries = []BoardingEntry{u, v}
			return s
		}, 2, EntryExplanation{Reason: WaitingHead, Behind: "u", Waits: []Wait{{On: WaitOnUnitAhead, Unit: "u", Since: at(2)}}}},
		{"urgent behind urgent on the train", func() State {
			s := explainState()
			s.Branch.Broken, s.Branch.FailingCommit = true, "T0"
			u, v := entryIn(1, "u", EntryOnTrain, 1), queuedEntry(2, "v", 2)
			u.Urgent, v.Urgent = true, true
			g := trainSegment(1, 1, 1, SegmentChecking, 1)
			g.Urgent = true
			s.Entries = []BoardingEntry{u, v}
			s.Segments = []Segment{g}
			return s
		}, 2, EntryExplanation{Reason: WaitingHead, Behind: "u", Waits: []Wait{{On: WaitOnUnitAhead, Unit: "u", Since: at(2)}}}},
		{"urgent with a dependency not landed", func() State {
			s := explainState()
			s.Branch.Broken, s.Branch.FailingCommit = true, "T0"
			u := queuedEntry(2, "u", 2)
			u.Urgent, u.Dependencies = true, []Dependency{{Unit: "r", Step: DependencyBoarded}}
			s.Entries = []BoardingEntry{entryIn(1, "r", EntryOnTrain, 1), u}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1)}
			return s
		}, 2, EntryExplanation{
			Reason: WaitingDependency, Unmet: []Dependency{{Unit: "r", Step: DependencyLanded}},
			Waits: []Wait{{On: WaitOnDependency, Unit: "r", Until: DependencyLanded, Since: at(2)}},
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) { wantExplainedEntry(t, Explain(r.state()), r.seq, r.want) })
	}
}

// TestExplainSegmentRows checks what each kind of segment on the train waits for.
func TestExplainSegmentRows(t *testing.T) {
	type row struct {
		name  string
		state func() State
		id    SegmentID
		want  []Wait
	}
	onTrain := func(segments ...Segment) State {
		s := explainState()
		s.Params.MaxSegments = 3
		for _, g := range segments {
			s.Entries = append(s.Entries, entryIn(g.Entry, UnitRef(rune('a'+g.Entry-1)), EntryOnTrain, 1))
		}
		s.Segments = segments
		return s
	}
	rows := []row{
		{"entry held", func() State {
			s := onTrain(trainSegment(1, 1, 1, SegmentAwaitingCheck, 1))
			s.Entries[0].Held, s.Entries[0].HeldAt = true, at(4)
			return s
		}, 1, []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(4)}}},
		{"project paused", func() State {
			s := onTrain(trainSegment(1, 1, 1, SegmentAwaitingCheck, 1))
			s.Paused, s.PausedAt = true, at(5)
			return s
		}, 1, []Wait{{On: WaitOnPaused, Since: at(5)}}},
		{"entry awaiting an answer", func() State {
			s := onTrain(trainSegment(1, 1, 1, SegmentFailed, 1))
			s.Entries[0].Status, s.Entries[0].Report = EntryAwaitingAnswer, 1
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonCheckFailedInChange, IssuedAt: at(2)}}
			return s
		}, 1, []Wait{{On: WaitOnOwnUnit, Unit: "a", Since: at(2)}}},
		{"awaiting check during a breakage", func() State {
			s := onTrain(trainSegment(1, 1, 1, SegmentAwaitingCheck, 1))
			s.Branch.Broken = true
			return s
		}, 1, []Wait{{On: WaitOnTargetBroken}}},
		{"claiming capacity", func() State {
			return onTrain(trainSegment(1, 1, 1, SegmentAwaitingCheck, 1))
		}, 1, nil},
		{"retry in flight", func() State {
			g := trainSegment(1, 1, 1, SegmentFailed, 1)
			g.Retries, g.CheckKey = 1, "retry/1/1"
			return onTrain(g)
		}, 1, []Wait{{On: WaitOnAction, Action: "retry/1/1"}}},
		{"checking", func() State {
			return onTrain(trainSegment(1, 1, 1, SegmentChecking, 3))
		}, 1, []Wait{{On: WaitOnCheck, Since: at(3)}}},
		{"passed behind another", func() State {
			return onTrain(trainSegment(1, 1, 1, SegmentChecking, 1), trainSegment(2, 2, 2, SegmentPassed, 4))
		}, 2, []Wait{{On: WaitOnSegment, Segment: 1, Since: at(4)}}},
		{"passed at the head with a landing intent", func() State {
			g := trainSegment(1, 1, 1, SegmentPassed, 1)
			g.Landing = forwardKey(&g)
			return onTrain(g)
		}, 1, []Wait{{On: WaitOnAction, Action: "ff/1"}}},
		{"passed at the head with a landing of unknown outcome", func() State {
			g := trainSegment(1, 1, 1, SegmentPassed, 1)
			g.Landing, g.LandingUnknown = forwardKey(&g), true
			return onTrain(g)
		}, 1, []Wait{{On: WaitOnAction, Action: observeKey("main", "T0")}}},
		{"failed and waiting for the segments ahead", func() State {
			g := trainSegment(2, 2, 2, SegmentFailed, 2)
			g.WaitingForAhead = true
			s := onTrain(trainSegment(1, 1, 1, SegmentPassed, 1), g)
			s.Entries[1].Since = at(6)
			return s
		}, 2, []Wait{{On: WaitOnSegment, Segment: 1, Since: at(6)}}},
		{"passed behind another during a breakage", func() State {
			s := onTrain(trainSegment(1, 1, 1, SegmentChecking, 1), trainSegment(2, 2, 2, SegmentPassed, 4))
			s.Branch.Broken = true
			return s
		}, 2, []Wait{{On: WaitOnSegment, Segment: 1, Since: at(4)}, {On: WaitOnTargetBroken}}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) { wantExplainedSegment(t, Explain(r.state()), r.id, r.want...) })
	}
}

// TestExplainQueueOrderAndBlockers checks the queue order, the next base, the three places a blocking entry stands
// with its counts, and the urgent entries waiting for dependencies during a breakage.
func TestExplainQueueOrderAndBlockers(t *testing.T) {
	t.Run("queue order", func(t *testing.T) {
		s := explainState()
		p2, p3, r4 := queuedEntry(2, "p2", 1), queuedEntry(3, "p3", 1), queuedEntry(4, "r4", 1)
		p2.Priority, p2.Held, p3.Priority, r4.Held = PriorityHigh, true, PriorityHigh, true
		s.Entries = []BoardingEntry{queuedEntry(1, "r1", 1), p2, p3, r4, entryIn(5, "b", EntryBuilding, 1)}
		s.Entries[4].Build = &Build{Segment: 1, Base: "T0", Step: StepFetch, StepKey: "fetch/5/1"}
		x := Explain(s)
		if want := []SequenceNumber{3, 2, 1, 4}; !slices.Equal(x.Queue, want) {
			t.Fatalf("queue %v, want %v", x.Queue, want)
		}
		if x.NextBase != "T0" {
			t.Fatalf("next base %s, want T0", x.NextBase)
		}
	})
	t.Run("on the train", func(t *testing.T) {
		s := explainState()
		a := entryIn(1, "a", EntryOnTrain, 1)
		a.Held, a.HeldAt, a.BlockingSince = true, at(2), at(3)
		d := queuedEntry(4, "d", 1)
		d.LandAsLandedBase = "t2"
		e := queuedEntry(5, "e", 1)
		e.LandAsLandedBase = "T0"
		s.Entries = []BoardingEntry{a, entryIn(2, "b", EntryOnTrain, 1), queuedEntry(3, "c", 1), d, e}
		s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1), trainSegment(2, 2, 2, SegmentPassed, 1)}
		x := Explain(s)
		want := Blocking{Place: BlockOnTrain, Since: at(3), SegmentsBehind: 1, EntriesBehind: 2}
		if got := x.Entries[1].Blocking; got == nil || *got != want {
			t.Fatalf("blocking %+v, want %+v", got, want)
		}
		if x.NextBase != "t2" {
			t.Fatalf("next base %s, want t2", x.NextBase)
		}
	})
	t.Run("build slot", func(t *testing.T) {
		s := explainState()
		a := entryIn(1, "a", EntryBuilding, 1)
		a.Held, a.HeldAt, a.BlockingSince = true, at(2), at(2)
		a.Build = &Build{Segment: 1, Base: "T0", Step: StepReplay}
		s.Entries = []BoardingEntry{a, queuedEntry(2, "b", 1), queuedEntry(3, "c", 1)}
		want := Blocking{Place: BlockBuildSlot, Since: at(2), EntriesBehind: 2}
		if got := Explain(s).Entries[1].Blocking; got == nil || *got != want {
			t.Fatalf("blocking %+v, want %+v", got, want)
		}
	})
	t.Run("queue head", func(t *testing.T) {
		s := explainState()
		b := queuedEntry(2, "b", 1)
		b.Held, b.HeldAt, b.BlockingSince = true, at(2), at(4)
		p := queuedEntry(1, "p", 1)
		p.Priority = PriorityHigh
		s.Entries = []BoardingEntry{p, b, queuedEntry(3, "c", 1)}
		x := Explain(s)
		want := Blocking{Place: BlockQueueHead, Since: at(4), EntriesBehind: 1}
		if got := x.Entries[2].Blocking; got == nil || *got != want {
			t.Fatalf("blocking %+v, want %+v", got, want)
		}
		if x.Entries[3].Blocking != nil || x.Entries[1].Blocking != nil {
			t.Fatalf("entries that do not block have a blocking: %+v", x.Entries)
		}
	})
	t.Run("urgent waits during a breakage", func(t *testing.T) {
		s := explainState()
		s.Branch.Broken, s.Branch.FailingCommit = true, "T0"
		u := queuedEntry(3, "u", 2)
		u.Urgent = true
		u.Dependencies = []Dependency{{Unit: "r", Step: DependencyBoarded}, {Unit: "l", Step: DependencyLanded}}
		s.Entries = []BoardingEntry{entryIn(1, "l", EntryLanded, 1), entryIn(2, "r", EntryOnTrain, 1), u}
		s.Segments = []Segment{trainSegment(1, 2, 1, SegmentPassed, 1)}
		x := Explain(s)
		if want := map[SequenceNumber][]UnitRef{3: {"r"}}; !reflect.DeepEqual(x.UrgentWaits, want) {
			t.Fatalf("urgent waits %v, want %v", x.UrgentWaits, want)
		}
		s.Branch.Broken = false
		if x := Explain(s); len(x.UrgentWaits) != 0 {
			t.Fatalf("urgent waits %v without a breakage", x.UrgentWaits)
		}
	})
}

// TestExplainClaimsOrder checks that CompareClaims orders urgent claims first, then priority, then sequence, and
// that the explanation's claims are CapacityClaims'.
func TestExplainClaimsOrder(t *testing.T) {
	ordered := []CapacityClaim{
		{Segment: 5, Urgent: true, Priority: PriorityHigh, Sequence: 9},
		{Segment: 4, Urgent: true, Priority: PriorityRegular, Sequence: 1},
		{Segment: 3, Priority: PriorityHigh, Sequence: 2},
		{Segment: 2, Priority: PriorityHigh, Sequence: 7},
		{Segment: 1, Priority: PriorityRegular, Sequence: 3},
	}
	for i := range ordered {
		for j := range ordered {
			got := CompareClaims(ordered[i], ordered[j])
			if i < j && got >= 0 || i > j && got <= 0 || i == j && got != 0 {
				t.Fatalf("CompareClaims(%+v, %+v) = %d", ordered[i], ordered[j], got)
			}
		}
	}
	shuffled := []CapacityClaim{ordered[3], ordered[1], ordered[4], ordered[0], ordered[2]}
	slices.SortFunc(shuffled, CompareClaims)
	if !slices.Equal(shuffled, ordered) {
		t.Fatalf("sorted %+v, want %+v", shuffled, ordered)
	}

	s := explainState()
	s.Params.MaxSegments = 3
	r, p := entryIn(1, "r", EntryOnTrain, 1), entryIn(2, "p", EntryOnTrain, 1)
	p.Priority = PriorityHigh
	s.Entries = []BoardingEntry{r, p}
	s.Segments = []Segment{trainSegment(1, 1, 1, SegmentAwaitingCheck, 1), trainSegment(2, 2, 2, SegmentAwaitingCheck, 1)}
	x := Explain(s)
	if want := CapacityClaims(s); len(want) != 2 || !slices.Equal(x.Claims, want) {
		t.Fatalf("claims %+v, want %+v", x.Claims, want)
	}
	if x.Claims[0].Segment != 2 {
		t.Fatalf("claims %+v: the priority entry's segment is not first", x.Claims)
	}
}

// TestExplainDoesNotChangeState checks that Explain leaves its argument unchanged and gives equal results for
// equal states.
func TestExplainDoesNotChangeState(t *testing.T) {
	s := explainState()
	s.Sandbox.MissingCredentials = []string{"token"}
	s.YieldPreparation = &YieldPreparation{Entry: 3, Segment: 1, CredentialsKey: "yield_credentials/3/1"}
	a := entryIn(1, "a", EntryOnTrain, 1)
	a.Held, a.HeldAt, a.BlockingSince = true, at(2), at(2)
	c := queuedEntry(3, "c", 3)
	c.Priority, c.Dependencies = PriorityHigh, []Dependency{{Unit: "b", Step: DependencyBoarded}}
	d := queuedEntry(4, "d", 4)
	d.LandAsLandedBase = "t2"
	s.Entries = []BoardingEntry{a, entryIn(2, "b", EntryOnTrain, 1), c, d}
	s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1), trainSegment(2, 2, 2, SegmentFailed, 2)}
	s.Reports = []TrainReport{{Number: 1, Entry: 2, Reason: ReasonCheckFailedUnclear, IssuedAt: at(2)}}
	before := s.Clone()
	first := Explain(s)
	if !reflect.DeepEqual(s, before) {
		t.Fatal("Explain modified its argument")
	}
	if second := Explain(s.Clone()); !reflect.DeepEqual(first, second) {
		t.Fatalf("two calls differ:\n%+v\n%+v", first, second)
	}
	if len(first.Entries) != 4 || len(first.Segments) != 2 {
		t.Fatalf("explanation %+v does not cover the state", first)
	}
}

// TestExplainProjectSandboxWaitComesWithAction checks the contract of train.Wait: a wait on the project sandbox
// comes with a wait on the action that restores it or checks the build credentials, whichever of the two is in flight.
func TestExplainProjectSandboxWaitComesWithAction(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep YieldPreparation
		want []Wait
	}{
		{
			"restoring",
			YieldPreparation{Entry: 2, Segment: 1, ResumeKey: "yield_resume/2/1"},
			[]Wait{{On: WaitOnAction, Action: "yield_resume/2/1"}, {On: WaitOnProjectSandbox}},
		},
		{
			"checking credentials",
			YieldPreparation{Entry: 2, Segment: 1, CredentialsKey: "yield_credentials/2/1"},
			[]Wait{{On: WaitOnAction, Action: "yield_credentials/2/1"}, {On: WaitOnProjectSandbox}},
		},
		{
			"both",
			YieldPreparation{Entry: 2, Segment: 1, ResumeKey: "yield_resume/2/1", CredentialsKey: "yield_credentials/2/1"},
			[]Wait{{On: WaitOnAction, Action: "yield_resume/2/1"}, {On: WaitOnAction, Action: "yield_credentials/2/1"}, {On: WaitOnProjectSandbox}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := explainState()
			s.Sandbox.RefusedMount = "/work"
			s.YieldPreparation = &tc.prep
			a := entryIn(1, "a", EntryOnTrain, 1)
			a.Held, a.HeldAt, a.BlockingSince = true, at(2), at(2)
			b := queuedEntry(2, "b", 3)
			b.Priority = PriorityHigh
			s.Entries = []BoardingEntry{a, b}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentPassed, 1)}
			x := Explain(s)
			if got := x.Entries[2].Waits; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("waits = %+v, want %+v", got, tc.want)
			}
			if err := checkExplanation(s); err != nil {
				t.Fatal(err)
			}
		})
	}
	if err := checkSandboxWaitHasAction([]Wait{{On: WaitOnProjectSandbox}}); err == nil {
		t.Fatal("a project-sandbox wait without an action wait passed the contract check")
	}
}
