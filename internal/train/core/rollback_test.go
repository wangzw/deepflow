package core

import (
	"reflect"
	"slices"
	"testing"
)

// pageOf is the page a runtime returns to read a in h: the landed entries of the newest update below a.Below that
// has any, with whether each landed tip is among on.
func pageOf(h *harness, a CheckLandedPage, on ...CommitRef) LandedPageChecked {
	s := &h.state
	top, found := TipUpdate(0), false
	for i := range s.Entries {
		if e := &s.Entries[i]; e.Status == EntryLanded && e.LandedAt < a.Below {
			top, found = max(top, e.LandedAt), true
		}
	}
	in := LandedPageChecked{Key: a.Key()}
	for i := range s.Entries {
		e := &s.Entries[i]
		if !found || e.Status != EntryLanded || e.LandedAt != top {
			continue
		}
		tip, fromTrain, asLanded := landedTip(s, e)
		in.Entries = append(in.Entries, LandedCheck{
			GoneUnit: GoneUnit{Entry: e.Sequence, Unit: e.Unit, Approval: e.Approval, LandedTip: tip, AsLanded: asLanded},
			Update:   top, FromTrain: fromTrain, Reported: e.GoneReported, On: slices.Contains(on, tip),
		})
	}
	return in
}

// gone is the GoneUnit of unit u's entry seq, landed with tip.
func gone(seq SequenceNumber, u UnitRef, tip CommitRef) GoneUnit {
	return GoneUnit{Entry: seq, Unit: u, Approval: ApprovalRef("ap-" + u), LandedTip: tip}
}

// boardBehind builds the queue head onto the segment on the train, which is checking, and boards it with tip.
func boardBehind(t *testing.T, h *harness, tip CommitRef) {
	t.Helper()
	fetch := h.nextFetch()
	h.apply(CheckStartDone{Key: find[StartCheck](t, h.round()).Key(), Request: "cr1"})
	h.fetched(fetch.Key())
	h.apply(ReplayDone{Key: find[Replay](t, h.round()).Key(), Tip: tip})
	h.apply(BasicCheckDone{Key: find[RunBasicCheck](t, h.round()).Key()})
	push := find[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	if d := h.round(); len(d.Events) != 1 {
		t.Fatalf("boarding events %+v", d.Events)
	}
}

// voidedPair puts V (priority, segment 1, base T0, tip V1) and U behind it (segment 2, tip U1) on the train and
// voids both by deleting V's segment branch; both entries queue again.
func voidedPair(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	h.apply(submit("V", priority))
	h.build("V1")
	boardBehind(t, h, "U1")
	h.apply(readResult(h, "T0", []CommitRef{"T0"}, BranchTip{Branch: "train/1"}))
	if h.segment(1).Status != SegmentVoided || h.segment(2).Status != SegmentVoided {
		t.Fatalf("setup: %+v", h.state.Segments)
	}
	return h
}

// TestRollbackReportOrder covers the order of the rollback walk: entries recorded landed in one read in the order
// opposite to their order on the branch, an entry recorded landed in the read that found the rollback, a base of
// an entry that ended as landed, and an entry reported once across two rollbacks.
func TestRollbackReportOrder(t *testing.T) {
	t.Run("a landing recorded later but lower on the branch does not stop the walk", func(t *testing.T) {
		h := voidedPair(t)
		h.apply(readResult(h, "U1", []CommitRef{"V1", "U1", "T0"}))
		if e, f := h.entry(1), h.entry(2); e.Status != EntryLanded || f.Status != EntryLanded || e.LandedAt != 1 || f.LandedAt != 1 {
			t.Fatalf("entries %+v, %+v", e, f)
		}
		d := h.apply(readResult(h, "V1", nil))
		page := find[CheckLandedPage](t, d)
		if page.Tip != "V1" || page.Below != 2 || h.state.Branch.RecordedTip != "V1" {
			t.Fatalf("page %+v, recorded tip %q", page, h.state.Branch.RecordedTip)
		}
		next := only[CheckLandedPage](t, h.apply(pageOf(h, page, "V1")))
		if next.Below != 1 {
			t.Fatalf("next page %+v", next)
		}
		d = h.apply(pageOf(h, next, "V1"))
		wantEvents(t, d, LandedContentGone{OldTip: "U1", NewTip: "V1", Units: []GoneUnit{gone(1, "U", "U1")}})
		if !h.entry(1).GoneReported || h.entry(2).GoneReported || h.state.Branch.Walk != nil {
			t.Fatalf("state %+v", h.state)
		}
	})
	t.Run("an entry recorded landed in the read that found the rollback is outside the walk", func(t *testing.T) {
		h := voidedPair(t)
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		h.apply(ReplayConflict{Key: replay.Key(), Commits: []CommitRef{"V-head"}, Files: []string{"a.go"}})
		h.build("U2")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr3"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, h.round())
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		if e := h.entry(1); e.Status != EntryLanded || e.LandedAt != 1 {
			t.Fatalf("entry %+v", e)
		}
		d := h.apply(readResult(h, "V1", []CommitRef{"V1"}))
		if e := h.entry(2); e.Status != EntryLanded || e.LandedAt != 2 {
			t.Fatalf("entry %+v", e)
		}
		page := find[CheckLandedPage](t, d)
		if page.Below != 2 {
			t.Fatalf("page %+v", page)
		}
		next := only[CheckLandedPage](t, h.apply(pageOf(h, page, "V1")))
		d = h.apply(pageOf(h, next, "V1"))
		wantEvents(t, d, LandedContentGone{OldTip: "U2", NewTip: "V1", Units: []GoneUnit{gone(1, "U", "U2")}})
	})
	t.Run("a base an entry ended as landed on does not stop the walk", func(t *testing.T) {
		h := walking(t)
		d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{
			{GoneUnit: GoneUnit{Entry: 5, Unit: "E", Approval: "ap-E", LandedTip: "B5", AsLanded: true}, Update: 5, On: true},
		}})
		if p := only[CheckLandedPage](t, d); p.Below != 5 || len(d.Events) != 0 {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("each entry is reported once across two rollbacks", func(t *testing.T) {
		h := voidedPair(t)
		h.apply(readResult(h, "U1", []CommitRef{"V1", "U1", "T0"}))
		page := find[CheckLandedPage](t, h.apply(readResult(h, "V1", nil)))
		h.apply(pageOf(h, only[CheckLandedPage](t, h.apply(pageOf(h, page, "V1"))), "V1"))
		page = find[CheckLandedPage](t, h.apply(readResult(h, "T0", nil)))
		next := only[CheckLandedPage](t, h.apply(pageOf(h, page)))
		d := h.apply(pageOf(h, next))
		wantEvents(t, d, LandedContentGone{OldTip: "V1", NewTip: "T0", Units: []GoneUnit{gone(2, "V", "V1")}})
	})
}

// walking is a state with a rollback walk in progress against tip R, started at update 6, and landed entries 1 to
// 5 of units A to E, entry n recorded landed at update n.
func walking(t *testing.T) *harness {
	t.Helper()
	s := baseState()
	s.Branch.RecordedTip, s.Branch.Updates = "R", 6
	for n := range SequenceNumber(5) {
		u := UnitRef(rune('A' + n))
		s.Entries = append(s.Entries, BoardingEntry{
			Sequence: n + 1, Unit: u, Approval: ApprovalRef("ap-" + u), Status: EntryLanded, LandedAt: TipUpdate(n + 1),
		})
	}
	s.NextSequence = 6
	s.Branch.Walk = &RollbackWalk{From: "F", Tip: "R", First: 6, Start: 6, Below: 6}
	return newHarness(t, s)
}

// check is the check of entry seq of unit u at update at, landed with a segment from the train when fromTrain.
func check(seq SequenceNumber, u UnitRef, at TipUpdate, fromTrain, on bool) LandedCheck {
	return LandedCheck{GoneUnit: gone(seq, u, CommitRef(u)+"1"), Update: at, FromTrain: fromTrain, On: on}
}

// TestRollbackReadPlan covers the pages of the rollback walk: their order by update, where the walk stops, an empty
// page, a restart on a second external change and what it keeps, an outdated page, and one event per walk.
func TestRollbackReadPlan(t *testing.T) {
	t.Run("pages go by update newest first and the next starts below the last update read", func(t *testing.T) {
		h := walking(t)
		d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{
			check(4, "D", 4, false, false), check(6, "F", 6, true, true), check(5, "E", 5, false, false),
			check(3, "C", 5, true, false),
		}})
		p := only[CheckLandedPage](t, d)
		if p.Below != 4 || p.Tip != "R" || p.Target != "main" || p.Key() != "page/main/6/4" {
			t.Fatalf("next page %+v", p)
		}
		want := []GoneUnit{gone(5, "E", "E1"), gone(3, "C", "C1"), gone(4, "D", "D1")}
		if w := h.state.Branch.Walk; !reflect.DeepEqual(w.Gone, want) || w.Below != 4 {
			t.Fatalf("walk %+v", w)
		}
	})
	t.Run("the walk stops after an update with a landed segment from the train on the tip", func(t *testing.T) {
		h := walking(t)
		d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{
			check(5, "E", 5, false, false), check(4, "D", 4, true, true), check(3, "C", 4, false, false),
			check(2, "B", 3, false, false),
		}})
		wantEvents(t, d, LandedContentGone{OldTip: "F", NewTip: "R", Units: []GoneUnit{gone(5, "E", "E1"), gone(3, "C", "C1")}})
		if len(d.Actions) != 0 || h.state.Branch.Walk != nil || !h.entry(5).GoneReported || !h.entry(3).GoneReported ||
			h.entry(2).GoneReported {
			t.Fatalf("decision %+v, state %+v", d, h.state)
		}
	})
	t.Run("an entry reported before or on the tip is not collected", func(t *testing.T) {
		h := walking(t)
		reported := check(5, "E", 5, false, false)
		reported.Reported = true
		d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{reported, check(4, "D", 5, false, true)}})
		if only[CheckLandedPage](t, d); len(h.state.Branch.Walk.Gone) != 0 {
			t.Fatalf("walk %+v", h.state.Branch.Walk)
		}
	})
	t.Run("an empty page ends the walk, with no event when nothing was collected", func(t *testing.T) {
		h := walking(t)
		if d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main")}); len(d.Events)+len(d.Actions) != 0 || h.state.Branch.Walk != nil {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("a second external change restarts the walk from the newest update and keeps From and First", func(t *testing.T) {
		h := walking(t)
		old := only[CheckLandedPage](t, h.apply(LandedPageChecked{
			Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{check(5, "E", 5, false, false)},
		}))
		d := h.apply(readResult(h, "R+X", []CommitRef{"R"}))
		p := find[CheckLandedPage](t, d)
		want := RollbackWalk{From: "F", Tip: "R+X", First: 6, Start: 7, Below: 7}
		if w := h.state.Branch.Walk; !reflect.DeepEqual(*w, want) || p.Key() != w.key("main") || p.Tip != "R+X" || p.Below != 7 {
			t.Fatalf("walk %+v, page %+v", w, p)
		}
		before := h.state.Clone()
		if d := h.apply(LandedPageChecked{Key: old.Key(), Entries: []LandedCheck{check(4, "D", 4, false, false)}}); len(d.Events)+len(d.Actions) != 0 ||
			!reflect.DeepEqual(h.state, before) {
			t.Fatalf("an outdated page changed something: %+v", d)
		}
	})
	t.Run("after a restart no update from the first walk's start on stops it", func(t *testing.T) {
		h := walking(t)
		h.apply(readResult(h, "R+X", []CommitRef{"R"}))
		d := h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{
			check(6, "G", 6, true, true), check(5, "E", 5, false, false),
		}})
		if p := only[CheckLandedPage](t, d); p.Below != 5 {
			t.Fatalf("next page %+v", p)
		}
		d = h.apply(LandedPageChecked{Key: h.state.Branch.Walk.key("main"), Entries: []LandedCheck{check(4, "D", 4, true, true)}})
		wantEvents(t, d, LandedContentGone{OldTip: "F", NewTip: "R+X", Units: []GoneUnit{gone(5, "E", "E1")}})
	})
	t.Run("a page of no walk changes nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		before := h.state.Clone()
		if d := h.apply(LandedPageChecked{Key: "page/main/1/1", Entries: []LandedCheck{check(1, "A", 0, false, false)}}); len(d.Events)+len(d.Actions) != 0 ||
			!reflect.DeepEqual(h.state, before) {
			t.Fatalf("decision %+v", d)
		}
	})
}

// missingResult is the result of the observation in flight in h: the target branch does not exist.
func missingResult(h *harness) TipReadDone { return TipReadDone{Key: h.state.Branch.TipRead} }

func missingReport(n ReportNumber, u UnitRef) JudgementNeeded {
	return JudgementNeeded{ReportDetail{
		Unit: u, Approval: ApprovalRef("ap-" + u), Number: n, Reason: ReasonTargetMissing,
		Evidence: Evidence{Base: "T0", Basis: "the target branch does not exist"},
	}}
}

// TestTargetMissing covers a target branch found missing: the train voided and the entries reported in one decision,
// an entry with a running step reported after it ends, a later submit reported, an entry awaiting an answer keeping
// its report, no build while missing, the reappearance walked as a rollback without requeueing, and a landing intent
// deferring the handling.
func TestTargetMissing(t *testing.T) {
	t.Run("the train is voided and its entries reported in one decision", func(t *testing.T) {
		h := twoOnTrain(t)
		d := h.apply(missingResult(h))
		wantEvents(t, d,
			Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidTargetMissing, Next: NextAwaitAnswer},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidTargetMissing, Next: NextAwaitAnswer},
			missingReport(1, "U"), missingReport(2, "V"))
		if !h.state.Branch.Missing || h.entry(1).Status != EntryAwaitingAnswer || h.entry(2).Report != 2 {
			t.Fatalf("state %+v", h.state)
		}
	})
	t.Run("an entry awaiting an answer keeps its report", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		d := h.apply(missingResult(h))
		wantEvents(t, d,
			Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidTargetMissing, Next: NextAwaitAnswer},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidTargetMissing, Next: NextAwaitAnswer},
			missingReport(2, "U"))
		if e := h.entry(2); e.Report != 1 || len(h.state.Reports) != 2 {
			t.Fatalf("entry %+v, reports %+v", e, h.state.Reports)
		}
	})
	t.Run("an entry with a running step is reported once the step ends", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		h.fetched(fetch.Key())
		replay := only[Replay](t, h.round())
		h.apply(ReplayDone{Key: replay.Key(), Tip: "U1"})
		h.apply(BasicCheckDone{Key: only[RunBasicCheck](t, h.round()).Key()})
		push := only[Push](t, h.round())
		if d := h.apply(missingResult(h)); len(d.Events) != 0 || h.entry(1).Build == nil {
			t.Fatalf("decision while the step runs %+v", d)
		}
		if d := h.round(); len(d.Events) != 0 {
			t.Fatalf("round while the step runs %+v", d)
		}
		h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
		d := h.round()
		wantEvents(t, d, missingReport(1, "U"))
		if c := find[Cleanup](t, d); c.Branch != push.Branch || h.entry(1).Build != nil || len(h.state.Segments) != 0 {
			t.Fatalf("decision %+v, state %+v", d, h.state)
		}
	})
	t.Run("after an answer an entry is reported when its build turn comes", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(missingResult(h))
		h.state.entryBySequence(1).Dependencies = []Dependency{{Unit: "W", Step: DependencyLanded}}
		h.apply(RebuildAnswer{Report: 1})
		h.apply(RebuildAnswer{Report: 2})
		wantEvents(t, h.round(), missingReport(3, "V"))
		if d := h.round(); len(d.Events) != 0 {
			t.Fatalf("an entry reported before its build turn: %+v", d.Events)
		}
		h.state.entryBySequence(1).Dependencies = nil
		wantEvents(t, h.round(), missingReport(4, "U"))
	})
	t.Run("a submit while missing is reported and no build starts", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(missingResult(h))
		h.apply(submit("U"))
		d := h.round()
		wantEvents(t, d, missingReport(1, "U"))
		if len(find0[Fetch](d)) != 0 {
			t.Fatalf("a build started while missing: %+v", d)
		}
		h.apply(RebuildAnswer{Report: 1})
		if d := h.round(); !reflect.DeepEqual(d.Events, []Event{missingReport(2, "U")}) || len(find0[Fetch](d)) != 0 {
			t.Fatalf("round after the answer %+v", d)
		}
	})
	t.Run("the reappearance is walked as a rollback and requeues nothing", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(missingResult(h))
		h.round()
		d := h.apply(readResult(h, "T1", nil))
		p := find[CheckLandedPage](t, d)
		if h.state.Branch.Missing || h.state.Branch.RecordedTip != "T1" || p.Tip != "T1" || len(d.Events) != 0 {
			t.Fatalf("decision %+v, state %+v", d, h.state)
		}
		if h.entry(1).Status != EntryAwaitingAnswer || h.entry(2).Status != EntryAwaitingAnswer {
			t.Fatalf("entries %+v", h.state.Entries)
		}
		if d := h.round(); len(find0[Fetch](d))+len(d.Events) != 0 {
			t.Fatalf("round after the reappearance %+v", d)
		}
	})
	t.Run("a landing intent defers the handling until its outcome", func(t *testing.T) {
		h, ff := passedHead(t)
		if d := h.apply(missingResult(h)); len(d.Events) != 0 || h.state.Branch.Missing || h.segment(1).Status != SegmentPassed {
			t.Fatalf("decision with the fast-forward in flight %+v", d)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardTipMoved})
		d := h.apply(missingResult(h))
		wantEvents(t, d, Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidTargetMissing, Next: NextAwaitAnswer},
			missingReport(1, "U"))
	})
}
