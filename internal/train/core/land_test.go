package core

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// twoPassed puts U (segment 1, base T0, tip U1) and V (segment 2, base U1, tip V1) on the train, both passed and
// without a landing intent.
func twoPassed(t *testing.T) *harness {
	t.Helper()
	h := twoOnTrain(t)
	for _, id := range []SegmentID{1, 2} {
		h.apply(CheckConcluded{Key: h.segment(id).CheckKey, Conclusion: ConclusionPassed})
	}
	return h
}

func setHeld(s *State) {
	e := s.entryBySequence(1)
	e.Held, e.HeldAt = true, epoch
}

func setPaused(s *State) { s.Paused, s.PausedAt = true, epoch }

func setBroken(s *State) { s.Branch.Broken, s.Branch.FailingCommit = true, s.Branch.RecordedTip }

// TestLandingConditions covers the conditions of "落地" for the head segment, and a landing intent finishing through
// a hold, a pause and a breakage that come after it.
func TestLandingConditions(t *testing.T) {
	cases := []struct {
		name   string
		change func(*State)
		lands  bool
	}{
		{"a passed head on the recorded tip lands", func(*State) {}, true},
		{"a waived head lands", func(s *State) { segmentByID(s, 1).Waiver = &Waiver{Reason: "unrelated", By: "run-1"} }, true},
		{"a head still checking does not, nor the passed segment behind it", func(s *State) {
			segmentByID(s, 1).Status = SegmentChecking
		}, false},
		{"a failed head does not", func(s *State) { segmentByID(s, 1).Status = SegmentFailed }, false},
		{"a head on another base than the recorded tip does not", func(s *State) { s.Branch.RecordedTip = "T1" }, false},
		{"a head whose entry awaits an answer does not", func(s *State) { s.entryBySequence(1).Status = EntryAwaitingAnswer }, false},
		{"a held head does not", setHeld, false},
		{"a head of a paused project does not", setPaused, false},
		{"a regular head during a breakage does not", setBroken, false},
		{"an urgent head during a breakage lands", func(s *State) {
			setBroken(s)
			segmentByID(s, 1).Urgent, s.entryBySequence(1).Urgent = true, true
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := twoPassed(t)
			tc.change(&h.state)
			forwards := find0[FastForward](h.round())
			switch {
			case !tc.lands && len(forwards) != 0:
				t.Fatalf("fast-forwards %+v", forwards)
			case tc.lands && (len(forwards) != 1 || forwards[0].Target != "main" || forwards[0].From != "T0" || forwards[0].To != "U1"):
				t.Fatalf("fast-forwards %+v, want segment 1's from T0", forwards)
			case tc.lands && h.segment(1).Landing != forwards[0].Key():
				t.Fatalf("segment %+v, want its landing intent recorded", h.segment(1))
			}
		})
	}
	t.Run("the segment behind lands after the head, from the head's tip", func(t *testing.T) {
		h := twoPassed(t)
		h.apply(FastForwardDone{Key: find[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded})
		if ff := find[FastForward](t, h.round()); ff.From != "U1" || ff.To != "V1" {
			t.Fatalf("fast-forward %+v", ff)
		}
	})
	for _, tc := range []struct {
		name   string
		change func(*State)
	}{{"hold", setHeld}, {"pause", setPaused}, {"breakage", setBroken}} {
		t.Run("an intent from before a "+tc.name+" finishes", func(t *testing.T) {
			h := twoPassed(t)
			ff := find[FastForward](t, h.round())
			tc.change(&h.state)
			if d := h.round(); len(find0[FastForward](d)) != 0 || len(voidedEvents(d)) != 0 {
				t.Fatalf("round with the intent in flight %+v", d)
			}
			h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
			wantEntry(t, h.entry(1), EntryLanded, 1)
			if h.state.Branch.RecordedTip != "U1" {
				t.Fatalf("recorded tip %s", h.state.Branch.RecordedTip)
			}
		})
	}
}

// TestFastForwardProtected covers the two rows of the table of "落地" for a fast-forward the protection rules
// refuse, and the failure deadline on a segment refused without a waive.
func TestFastForwardProtected(t *testing.T) {
	refuse := func(t *testing.T, h *harness) (FastForward, Decision) {
		t.Helper()
		ff := find[FastForward](t, h.round())
		return ff, h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardProtected})
	}
	t.Run("a segment not waived stays passed, its entry is reported and the segments behind wait", func(t *testing.T) {
		h := twoPassed(t)
		ff, d := refuse(t, h)
		if len(d.Events) != 1 || len(d.Actions) != 0 {
			t.Fatalf("decision %+v", d)
		}
		ev, ok := d.Events[0].(JudgementNeeded)
		if !ok || ev.Unit != "U" || ev.Number != 1 || ev.Reason != ReasonLandingRefused || ev.Evidence.Base != "T0" ||
			ev.Evidence.Waivable || !strings.Contains(ev.Evidence.Basis, "a waive is not accepted") {
			t.Fatalf("event %+v", d.Events[0])
		}
		if g := h.segment(1); g.Status != SegmentPassed || g.Landing != "" || g.LandingUnknown {
			t.Fatalf("segment %+v", g)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if h.entry(1).Report != 1 || h.state.Branch.WaiveRefused {
			t.Fatalf("entry %+v, branch %+v", h.entry(1), h.state.Branch)
		}
		if d := h.round(); len(find0[FastForward](d)) != 0 || len(d.Events) != 0 || h.segment(2).Status != SegmentPassed {
			t.Fatalf("round before the deadline %+v", d)
		}
		before := h.state.Clone()
		if d := h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardProtected}); !reflect.DeepEqual(d.State, before) ||
			len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("a second result %+v", d)
		}
	})
	t.Run("the failure deadline voids it with the segments behind and its entry keeps waiting", func(t *testing.T) {
		h := twoPassed(t)
		refuse(t, h)
		h.now = h.now.Add(time.Minute)
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDeadline, Next: NextAwaitAnswer},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
		}
		if got := voidedEvents(h.round()); !reflect.DeepEqual(got, want) {
			t.Fatalf("voided %+v", got)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if r := h.state.Reports[0]; r.Answer != nil || h.entry(1).Report != 1 {
			t.Fatalf("report %+v", r)
		}
	})
	t.Run("the failure deadline takes a passed segment only for a refused landing", func(t *testing.T) {
		h := twoPassed(t)
		h.state.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonContentOnBase, IssuedAt: epoch}}
		h.state.NextReport = 2
		e := h.state.entryBySequence(1)
		e.Status, e.Report = EntryAwaitingAnswer, 1
		h.now = h.now.Add(time.Minute)
		if got := voidedEvents(h.round()); len(got) != 0 {
			t.Fatalf("voided %+v", got)
		}
	})
	t.Run("a waived segment is voided with the segments behind, its entry rebuilds and waives are refused", func(t *testing.T) {
		h := twoPassed(t)
		segmentByID(&h.state, 1).Waiver = &Waiver{Reason: "unrelated", By: "run-1"}
		_, d := refuse(t, h)
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidWaivedLandingRefused, Next: NextRequeue},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
		}
		if got := voidedEvents(d); !reflect.DeepEqual(got, want) || len(d.Events) != len(want) {
			t.Fatalf("events %+v", d.Events)
		}
		if !h.state.Branch.WaiveRefused || h.segment(1).Landing != "" {
			t.Fatalf("branch %+v, segment %+v", h.state.Branch, h.segment(1))
		}
		wantEntry(t, h.entry(1), EntryQueued, 1)
		wantUrgentBuild(t, h, h.round(), 1, "U", "T0", false)
		if e := h.entry(1); e.Approval != "ap-U" || e.Report != 0 {
			t.Fatalf("entry %+v", e)
		}
	})
}

// TestEveryLandingIsRecorded covers the landings that do not go through the train's fast-forward: a voided segment
// found on the target branch after the replay found the content on the base, and an entry ended as landed on its
// base. Each records the update of the recorded tip it landed at and counts its unit as landed since the last
// passing commit, as a landing of the train does.
func TestEveryLandingIsRecorded(t *testing.T) {
	t.Run("a voided segment found on the target branch after the content was on the base", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckFailed{
			Key:      only[ReadConclusion](t, h.round()).Key(),
			Failures: []CheckFailure{{Check: "unit", Files: []string{"a.go"}}}, ChangedFiles: []string{"a.go"},
		})
		h.apply(RebuildAnswer{Report: 1})
		h.fetched(only[Fetch](t, h.round()).Key())
		read := only[CheckContains](t, h.apply(NoChange{Key: only[Replay](t, h.round()).Key()}))
		h.state.Branch.Updates = 3
		h.apply(ContainsChecked{Key: read.Key(), On: []CommitRef{"U1"}, Tip: h.state.Branch.RecordedTip})
		wantRecordedLanded(t, h, 1, 3, "U")
	})
	t.Run("an entry ended as landed on its base", func(t *testing.T) {
		s := reported(ReasonContentOnBase, Evidence{Base: "T0"})
		s.Branch.Updates = 3
		h := newHarness(t, s)
		h.apply(LandAsLandedAnswer{Report: 1})
		wantRecordedLanded(t, h, 1, 3, "U")
	})
}

// wantRecordedLanded fails unless entry seq has landed at update at and units are the units landed since the last
// passing commit.
func wantRecordedLanded(t *testing.T, h *harness, seq SequenceNumber, at TipUpdate, units ...UnitRef) {
	t.Helper()
	if e := h.entry(seq); e.Status != EntryLanded || e.LandedAt != at {
		t.Fatalf("entry %+v, want landed at update %d", e, at)
	}
	if b := h.state.Branch; !reflect.DeepEqual(b.LandedSincePass, units) {
		t.Fatalf("units landed since the last pass %v, want %v", b.LandedSincePass, units)
	}
}
