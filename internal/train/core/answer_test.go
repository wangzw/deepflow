package core

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

// reported returns a state where U (sequence 1) awaits the answer to report 1 of reason, with evidence ev. For a
// check failure or a refused landing, U's segment 1 (base T0, tip U1, request cr1) is at the head of the train,
// failed, or passed for a refused landing.
func reported(reason ReportReason, ev Evidence) State {
	s := baseState()
	s.Params.FailureDeadline = time.Minute
	s.Entries = []BoardingEntry{{
		Sequence: 1, Unit: "U", Approval: "ap-U", Priority: PriorityRegular, Commits: CommitRange{From: "base", To: "U-head"},
		Location: "loc-U", Status: EntryAwaitingAnswer, Since: epoch, Report: 1,
	}}
	s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: reason, Evidence: ev, IssuedAt: epoch}}
	s.NextSequence, s.NextReport = 2, 2
	status := SegmentFailed
	switch reason {
	case ReasonCheckFailedInChange, ReasonCheckFailedUnclear, ReasonCheckNotRetryable, ReasonRetriesExhausted:
	case ReasonLandingRefused:
		status = SegmentPassed
	default:
		return s
	}
	s.Segments = []Segment{{
		ID: 1, Entry: 1, Position: 1, Base: "T0", Tip: "U1", Branch: "train/main/1", Status: status, CheckRequest: "cr1",
	}}
	s.NextSegment = 2
	return s
}

// wantNotApplicable fails unless d rejects an answer as not applicable for reason and leaves before unchanged.
func wantNotApplicable(t *testing.T, before State, d Decision, reason NotApplicableReason) {
	t.Helper()
	var na NotApplicableError
	if d.Reply == nil || !errors.As(d.Reply.Err, &na) || na.Reason != reason || !errors.Is(d.Reply.Err, ErrAnswerNotApplicable) {
		t.Fatalf("reply %+v, want not applicable: %s", d.Reply, reason)
	}
	unchanged(t, before, d)
}

// wantAccepted fails unless d accepts an answer with the given AsRebuild.
func wantAccepted(t *testing.T, d Decision, asRebuild bool) {
	t.Helper()
	if d.Reply == nil || d.Reply.Err != nil || d.Reply.Outcome != "" || d.Reply.AsRebuild != asRebuild {
		t.Fatalf("reply %+v, want accepted with AsRebuild %t", d.Reply, asRebuild)
	}
}

func landedEvents(d Decision) []Landed {
	var out []Landed
	for _, ev := range d.Events {
		if l, ok := ev.(Landed); ok {
			out = append(out, l)
		}
	}
	return out
}

var waive = WaiveAnswer{Report: 1, Reason: "known flaky test", By: "run-7"}

// TestAnswerRules checks which answers each report reason accepts and the reason of each rejection; matching by
// report number with repeats, different answers, unknown numbers and ended entries; the completeness of a waive and
// a branch that no longer accepts waives; a retry the answer asks for past the limit; and a retry of a failure whose
// evidence names no failed item.
func TestAnswerRules(t *testing.T) {
	answers := []struct {
		kind AnswerKind
		in   Input
	}{
		{AnswerFix, FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "U2", Fixes: []CommitRef{"fix1"}}}},
		{AnswerRebuild, RebuildAnswer{Report: 1}},
		{AnswerRetry, RetryAnswer{Report: 1}},
		{AnswerWaive, waive},
		{AnswerWaitForAhead, WaitForAheadAnswer{Report: 1}},
		{AnswerLandAsLanded, LandAsLandedAnswer{Report: 1}},
	}
	notOnTrain := map[AnswerKind]NotApplicableReason{
		AnswerRetry: NotAcceptedForReason, AnswerWaive: NotAcceptedForReason, AnswerWaitForAhead: NotAcceptedForReason,
		AnswerLandAsLanded: NotAcceptedForReason,
	}
	checkFailure := Evidence{Base: "T0", Retryable: true, Waivable: true}
	failureRejects := map[AnswerKind]NotApplicableReason{AnswerLandAsLanded: NotAcceptedForReason}
	rows := []struct {
		reason ReportReason
		ev     Evidence
		want   map[AnswerKind]NotApplicableReason
	}{
		{ReasonReplayConflict, Evidence{Base: "T0"}, notOnTrain},
		{ReasonBasicCheckFailed, Evidence{Base: "T0"}, notOnTrain},
		{ReasonStepsKeepFailing, Evidence{Base: "T0"}, notOnTrain},
		{ReasonCheckRequestClosed, Evidence{Base: "T0"}, notOnTrain},
		{ReasonTargetMissing, Evidence{Base: "T0"}, notOnTrain},
		{ReasonContentOnBase, Evidence{Base: "T0"}, map[AnswerKind]NotApplicableReason{
			AnswerRetry: NotAcceptedForReason, AnswerWaive: NotAcceptedForReason, AnswerWaitForAhead: NotAcceptedForReason,
		}},
		{ReasonCheckFailedInChange, checkFailure, failureRejects},
		{ReasonCheckFailedUnclear, checkFailure, failureRejects},
		{ReasonRetriesExhausted, checkFailure, failureRejects},
		{ReasonCheckNotRetryable, Evidence{Base: "T0", Waivable: true}, map[AnswerKind]NotApplicableReason{
			AnswerRetry: NotRetryable, AnswerWaitForAhead: NotRetryable, AnswerLandAsLanded: NotAcceptedForReason,
		}},
		{ReasonLandingRefused, Evidence{Base: "T0", Retryable: true}, map[AnswerKind]NotApplicableReason{
			AnswerWaive: NotAcceptedForReason, AnswerLandAsLanded: NotAcceptedForReason,
		}},
	}
	for _, row := range rows {
		for _, a := range answers {
			t.Run(string(row.reason)+"/"+string(a.kind), func(t *testing.T) {
				h := newHarness(t, reported(row.reason, row.ev))
				before := h.state.Clone()
				d := h.apply(a.in)
				if reason, rejected := row.want[a.kind]; rejected {
					wantNotApplicable(t, before, d, reason)
					return
				}
				wantAccepted(t, d, false)
				if r := h.state.Reports[0]; r.Answer == nil || r.Answer.Kind != a.kind {
					t.Fatalf("report %+v", r)
				}
			})
		}
	}

	t.Run("repeat, different answer, unknown number and ended entry", func(t *testing.T) {
		h := newHarness(t, reported(ReasonCheckFailedInChange, checkFailure))
		wantAccepted(t, h.apply(waive), false)
		before := h.state.Clone()
		if d := h.apply(waive); d.Reply.Err != nil {
			t.Fatalf("repeat: %+v", d.Reply)
		} else {
			unchanged(t, before, d)
		}
		for _, other := range []Input{
			WaiveAnswer{Report: 1, Reason: "another reason", By: "run-7"},
			WaiveAnswer{Report: 1, Reason: waive.Reason, By: "run-8"},
			RetryAnswer{Report: 1},
			RetryAnswer{Report: 7},
		} {
			if d := h.apply(other); !errors.Is(d.Reply.Err, ErrReportMismatch) {
				t.Fatalf("%+v: reply %+v", other, d.Reply)
			} else {
				unchanged(t, before, d)
			}
		}
		h.state.Entries[0].Status = EntryLanded
		before = h.state.Clone()
		if d := h.apply(LandAsLandedAnswer{Report: 1}); d.Reply.Err != nil || d.Reply.Outcome != EntryLanded {
			t.Fatalf("ended entry: %+v", d.Reply)
		} else {
			unchanged(t, before, d)
		}
	})

	t.Run("a waive without its reason or who waived", func(t *testing.T) {
		for _, reason := range []ReportReason{ReasonCheckFailedInChange, ReasonReplayConflict} {
			for _, in := range []WaiveAnswer{{Report: 1, By: "run-7"}, {Report: 1, Reason: "flaky"}} {
				h := newHarness(t, reported(reason, checkFailure))
				wantNotApplicable(t, h.state.Clone(), h.apply(in), WaiveIncomplete)
			}
		}
	})

	t.Run("a waive after the branch stopped accepting waives", func(t *testing.T) {
		h := newHarness(t, reported(ReasonCheckFailedInChange, Evidence{Base: "T0", Retryable: true}))
		wantNotApplicable(t, h.state.Clone(), h.apply(waive), WaiveRefused)
		h = newHarness(t, reported(ReasonCheckFailedInChange, checkFailure))
		h.state.Branch.WaiveRefused = true
		wantNotApplicable(t, h.state.Clone(), h.apply(waive), WaiveRefused)
	})

	t.Run("a retry past the limit retries once, and a further failure reports again", func(t *testing.T) {
		h := retryDue(t)
		h.apply(CheckRetried{Key: only[RetryCheck](t, h.round()).Key()})
		h.apply(timedOut(only[ReadConclusion](t, h.round()).Key()))
		if r := h.state.Reports[0]; r.Reason != ReasonRetriesExhausted || h.segment(1).Retries != 1 {
			t.Fatalf("report %+v, segment %+v", r, h.segment(1))
		}
		wantAccepted(t, h.apply(RetryAnswer{Report: 1}), false)
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
		retry := only[RetryCheck](t, h.round())
		if g := h.segment(1); retry.Key() != "retry/2/1" || g.Retries != 2 || g.RetryDue || g.Status != SegmentFailed {
			t.Fatalf("retry %+v, segment %+v", retry, g)
		}
		h.apply(CheckRetried{Key: retry.Key()})
		r := onlyReport[JudgementNeeded](t, h.apply(timedOut(only[ReadConclusion](t, h.round()).Key())))
		if r.Number != 2 || r.Reason != ReasonRetriesExhausted || h.segment(1).RetryDue {
			t.Fatalf("report %+v, segment %+v", r, h.segment(1))
		}
		if d := h.round(); len(find0[RetryCheck](d)) != 0 {
			t.Fatalf("retried without an answer: %+v", d.Actions)
		}
	})

	t.Run("a retry of a failure that names no failed item", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		r := onlyReport[JudgementNeeded](t, h.apply(CheckFailed{Key: only[ReadConclusion](t, h.round()).Key()}))
		if r.Reason != ReasonCheckFailedUnclear || len(r.Evidence.Failures) != 0 {
			t.Fatalf("report %+v", r)
		}
		wantAccepted(t, h.apply(RetryAnswer{Report: 1}), false)
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
		if retry := only[RetryCheck](t, h.round()); retry.CheckRequest != "cr1" || h.segment(1).Retries != 1 {
			t.Fatalf("retry %+v, segment %+v", retry, h.segment(1))
		}
	})

	t.Run("a retry of a refused landing lands again", func(t *testing.T) {
		h := newHarness(t, reported(ReasonLandingRefused, Evidence{Base: "T0", Retryable: true}))
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("landed while awaiting an answer: %+v", d.Actions)
		}
		wantAccepted(t, h.apply(RetryAnswer{Report: 1}), false)
		if ff := only[FastForward](t, h.round()); ff.From != "T0" || ff.To != "U1" || h.segment(1).Status != SegmentPassed {
			t.Fatalf("fast-forward %+v, segment %+v", ff, h.segment(1))
		}
	})
}

// TestAnswerAsRebuildAfterVoid checks that a retry, a waive and a wait for ahead given after the failure deadline
// voided the segment requeue the entry with its sequence number and say so in the reply.
func TestAnswerAsRebuildAfterVoid(t *testing.T) {
	for _, in := range []Input{RetryAnswer{Report: 1}, waive, WaitForAheadAnswer{Report: 1}} {
		t.Run(reflect.TypeOf(in).Name(), func(t *testing.T) {
			h := twoOnTrain(t)
			failAt(h, 1, "a.go")
			h.now = h.now.Add(time.Minute)
			if v := voidedEvents(h.round()); len(v) != 2 || v[0].Reason != VoidDeadline {
				t.Fatalf("voided %+v", v)
			}
			d := h.apply(in)
			wantAccepted(t, d, true)
			wantEntry(t, h.entry(1), EntryQueued, 1)
			if e := h.entry(1); e.Report != 0 || len(d.Events)+len(d.Actions) != 0 || h.state.Reports[0].Answer == nil {
				t.Fatalf("entry %+v, decision %+v", e, d)
			}
		})
	}
	t.Run("the segment still on the train", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		wantAccepted(t, h.apply(RetryAnswer{Report: 1}), false)
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
	})
}

// TestWaitForAhead checks that a wait for ahead retries once when the segment is at the head and the branch is not
// broken, an urgent one during a breakage too; that a void ahead voids and rebuilds it; that its report has no
// failure deadline; and that a refused landing waits for the head and lands.
func TestWaitForAhead(t *testing.T) {
	t.Run("waits for the segment ahead, then retries once", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		wantAccepted(t, h.apply(WaitForAheadAnswer{Report: 1}), false)
		wantEntry(t, h.entry(2), EntryOnTrain, 2)
		if g := h.segment(2); !g.WaitingForAhead || g.RetryDue || g.Status != SegmentFailed {
			t.Fatalf("segment %+v", g)
		}
		h.now = h.now.Add(2 * time.Minute)
		if d := h.round(); len(d.Events)+len(find0[RetryCheck](d)) != 0 {
			t.Fatalf("retried or voided behind an unlanded segment: %+v", d)
		}
		h.apply(CheckConcluded{Key: h.segment(1).CheckKey, Conclusion: ConclusionPassed})
		d := h.round()
		h.apply(FastForwardDone{Key: only[FastForward](t, d).Key(), Outcome: FastForwardSucceeded})
		retry := only[RetryCheck](t, h.round())
		if g := h.segment(2); retry.Key() != "retry/1/2" || g.WaitingForAhead || g.RetryDue {
			t.Fatalf("retry %+v, segment %+v", retry, g)
		}
		h.apply(CheckRetried{Key: retry.Key()})
		if d := h.round(); len(find0[RetryCheck](d)) != 0 || h.segment(2).Status != SegmentChecking {
			t.Fatalf("retried twice: %+v", d.Actions)
		}
	})

	t.Run("waits for the breakage at the head", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.state.Branch.Broken = true
		h.apply(WaitForAheadAnswer{Report: 1})
		if d := h.round(); len(find0[RetryCheck](d)) != 0 || !h.segment(1).WaitingForAhead {
			t.Fatalf("retried during a breakage: %+v", d.Actions)
		}
		h.state.Branch.Broken = false
		only[RetryCheck](t, h.round())
	})

	t.Run("an urgent segment does not wait for the breakage", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.state.Branch.Broken = true
		h.state.Segments[0].Urgent = true
		h.apply(WaitForAheadAnswer{Report: 1})
		only[RetryCheck](t, h.round())
	})

	t.Run("a void ahead voids and rebuilds it", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		h.apply(WaitForAheadAnswer{Report: 1})
		d := h.apply(Alight{Unit: "U"})
		if v := voidedEvents(d); len(v) != 2 || v[1].Segment != 2 || v[1].Reason != VoidCascaded || v[1].Next != NextRequeue {
			t.Fatalf("voided %+v", v)
		}
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if f := find0[Fetch](h.round()); len(f) != 1 || f[0].Location != "loc-V" {
			t.Fatalf("fetches %+v", f)
		}
	})

	t.Run("a refused landing waits for the head and lands", func(t *testing.T) {
		h := newHarness(t, reported(ReasonLandingRefused, Evidence{Base: "T0", Retryable: true}))
		wantAccepted(t, h.apply(WaitForAheadAnswer{Report: 1}), false)
		if ff := only[FastForward](t, h.round()); ff.To != "U1" || h.segment(1).WaitingForAhead || h.segment(1).RetryDue {
			t.Fatalf("fast-forward %+v, segment %+v", ff, h.segment(1))
		}
	})
}

// TestWaiveLands checks that a waived segment passes, lands in its order, and that its landed event carries the
// reason, who waived and the report number.
func TestWaiveLands(t *testing.T) {
	h := twoOnTrain(t)
	failAt(h, 1, "a.go")
	wantAccepted(t, h.apply(waive), false)
	want := &Waiver{Reason: waive.Reason, By: waive.By, Report: 1}
	if g := h.segment(1); g.Status != SegmentPassed || !reflect.DeepEqual(g.Waiver, want) {
		t.Fatalf("segment %+v", g)
	}
	wantEntry(t, h.entry(1), EntryOnTrain, 1)
	h.apply(CheckConcluded{Key: h.segment(2).CheckKey, Conclusion: ConclusionPassed})
	ff := only[FastForward](t, h.round())
	if ff.To != "U1" {
		t.Fatalf("fast-forward %+v", ff)
	}
	l := landedEvents(h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded}))
	if len(l) != 1 || l[0].Segment != 1 || l[0].AsLanded || !reflect.DeepEqual(l[0].Waiver, want) {
		t.Fatalf("landed %+v", l)
	}
	ff = only[FastForward](t, h.round())
	l = landedEvents(h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded}))
	if len(l) != 1 || l[0].Segment != 2 || l[0].Waiver != nil {
		t.Fatalf("landed %+v", l)
	}
}

// contentOnBase returns a state where V (sequence 1) has segment 1 (base T0, tip V1) passed at the head of the
// train, U (sequence 2) awaits the answer to report 1 that its content is already on base V1, and W (sequence 3) is
// queued.
func contentOnBase() State {
	s := baseState()
	entry := func(seq SequenceNumber, u UnitRef, st EntryStatus) BoardingEntry {
		return BoardingEntry{
			Sequence: seq, Unit: u, Approval: ApprovalRef("ap-" + u), Priority: PriorityRegular,
			Commits: CommitRange{From: "base", To: CommitRef(u) + "-head"}, Location: location(u), Status: st, Since: epoch,
		}
	}
	s.Entries = []BoardingEntry{entry(1, "V", EntryOnTrain), entry(2, "U", EntryAwaitingAnswer), entry(3, "W", EntryQueued)}
	s.Entries[1].Report = 1
	s.Segments = []Segment{{
		ID: 1, Entry: 1, Position: 1, Base: "T0", Tip: "V1", Branch: "train/main/1", Status: SegmentPassed, CheckRequest: "cr1",
	}}
	s.Reports = []TrainReport{{
		Number: 1, Entry: 2, Reason: ReasonContentOnBase, Evidence: Evidence{Base: "V1", UnlandedInBase: true}, IssuedAt: epoch,
	}}
	s.NextSequence, s.NextSegment, s.NextReport = 4, 2, 2
	return s
}

// wantEndedAsLanded fails unless d ends U as landed with the one landed event of an answer to end as landed.
func wantEndedAsLanded(t *testing.T, h *harness, d Decision, seq SequenceNumber, base CommitRef) {
	t.Helper()
	want := []Landed{{Unit: "U", Approval: "ap-U", Base: base, AsLanded: true}}
	if l := landedEvents(d); !reflect.DeepEqual(l, want) {
		t.Fatalf("landed %+v", l)
	}
	if e := h.entry(seq); e.Status != EntryLanded || e.Report != 0 || e.LandAsLandedBase != base {
		t.Fatalf("entry %+v", e)
	}
}

// TestLandAsLandedWaitsForBase checks the answer to end as landed: a base on the target branch, the recorded tip or
// the tip or the base of a landed segment, ends the entry at once; a base holding a segment on the train makes it
// wait outside the queue head until that segment lands, or requeues it when that segment is voided; a held segment
// in the base keeps it waiting; a held entry whose base landed counts for the queue head without its dependencies
// read, and its release ends it; nothing ends while the project is paused.
func TestLandAsLandedWaitsForBase(t *testing.T) {
	t.Run("a base on the target branch ends the entry at once", func(t *testing.T) {
		h := newHarness(t, reported(ReasonContentOnBase, Evidence{Base: "T0"}))
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		wantEndedAsLanded(t, h, d, 1, "T0")

		for _, base := range []CommitRef{"V1", "T0"} {
			s := contentOnBase()
			s.Segments[0].Status, s.Branch.RecordedTip, s.Entries[0].Status = SegmentLanded, "V1", EntryLanded
			s.Reports[0].Evidence.Base = base
			h := newHarness(t, s)
			wantEndedAsLanded(t, h, h.apply(LandAsLandedAnswer{Report: 1}), 2, base)
		}
	})

	t.Run("a base with a segment on the train waits outside the queue head, then ends when it lands", func(t *testing.T) {
		h := newHarness(t, contentOnBase())
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		if e := h.entry(2); e.Status != EntryQueued || e.LandAsLandedBase != "V1" || e.Report != 0 || len(d.Events) != 0 {
			t.Fatalf("entry %+v, events %+v", e, d.Events)
		}
		d = h.round()
		ff := find[FastForward](t, d)
		if f := find[Fetch](t, d); f.Location != "loc-W" || len(landedEvents(d)) != 0 {
			t.Fatalf("fetch %+v, events %+v", f, d.Events)
		}
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		wantEndedAsLanded(t, h, h.round(), 2, "V1")
	})

	t.Run("the base's segment voided requeues the entry to be built", func(t *testing.T) {
		h := newHarness(t, contentOnBase())
		h.apply(LandAsLandedAnswer{Report: 1})
		h.apply(Alight{Unit: "V"})
		d := h.round()
		if e := h.entry(2); e.Status != EntryBuilding || e.LandAsLandedBase != "" || e.Approval != "ap-U" || len(landedEvents(d)) != 0 {
			t.Fatalf("entry %+v, events %+v", e, d.Events)
		}
		if f := find[Fetch](t, d); f.Location != "loc-U" {
			t.Fatalf("fetch %+v", f)
		}
	})

	t.Run("a held segment in the base keeps it waiting", func(t *testing.T) {
		h := newHarness(t, contentOnBase())
		h.apply(Hold{Unit: "V"})
		h.apply(LandAsLandedAnswer{Report: 1})
		d := h.round()
		if len(find0[FastForward](d)) != 0 || len(landedEvents(d)) != 0 || h.entry(2).LandAsLandedBase != "V1" {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		if f := find[Fetch](t, d); f.Location != "loc-W" {
			t.Fatalf("fetch %+v", f)
		}
		h.apply(Release{Unit: "V"})
		h.apply(FastForwardDone{Key: only[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded})
		wantEndedAsLanded(t, h, h.round(), 2, "V1")
	})

	t.Run("held after its base landed, it counts for the queue head until the release ends it", func(t *testing.T) {
		s := contentOnBase()
		s.Params.MaxSegments = 1
		s.Entries[1].Dependencies = []Dependency{{Unit: "X", Step: DependencyLanded}}
		h := newHarness(t, s)
		h.apply(LandAsLandedAnswer{Report: 1})
		h.apply(Hold{Unit: "U"})
		d := h.round()
		if len(find0[Fetch](d)) != 0 || !h.entry(2).BlockingSince.IsZero() {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		h.apply(FastForwardDone{Key: only[FastForward](t, d).Key(), Outcome: FastForwardSucceeded})
		d = h.round()
		if len(landedEvents(d)) != 0 || len(find0[Fetch](d)) != 0 || h.entry(2).Status != EntryQueued {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		if h.state.queueHead() != h.state.entryBySequence(2) || h.entry(2).BlockingSince.IsZero() {
			t.Fatalf("queue head %+v, entry %+v", h.state.queueHead(), h.entry(2))
		}
		wantEndedAsLanded(t, h, h.apply(Release{Unit: "U"}), 2, "V1")
	})

	t.Run("nothing ends while the project is paused", func(t *testing.T) {
		h := newHarness(t, contentOnBase())
		h.apply(LandAsLandedAnswer{Report: 1})
		h.apply(FastForwardDone{Key: find[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded})
		h.state.Paused = true
		if d := h.round(); len(landedEvents(d)) != 0 || h.entry(2).Status != EntryQueued {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(2))
		}
		h.state.Paused = false
		wantEndedAsLanded(t, h, h.round(), 2, "V1")
	})
}

// boardA submits A and B, which depends on A at step, and builds A onto T0+A; the last call issues B's fetch when
// step is boarded.
func boardA(t *testing.T, step DependencyStep) *harness {
	t.Helper()
	h := newHarness(t, baseState())
	h.apply(submit("A"))
	h.apply(submit("B", dependsOn("A", step)))
	h.build("T0+A")
	return h
}

// failedInChange is a failure of check ci in the file changed.
var failedInChange = CheckFailure{Check: "ci", Class: FailureTestOrCode, Retryable: true, Files: []string{"changed"}, FilesKnown: true}

// TestLandAsLandedJudgesBaseWhenCarriedOut checks that an answer to end as landed judges its base when it is
// carried out, not when the report was issued: a base whose segment was voided after the build took it, by an
// answer or by an alight, a base the target branch was found rolled back from, and a missing target branch each
// make the entry a plain queued entry, built again with the same approval, instead of ending it as landed.
func TestLandAsLandedJudgesBaseWhenCarriedOut(t *testing.T) {
	// wantNotLanded fails unless d accepts the answer, ends nothing as landed and leaves entry seq unfinished
	// with approval ap and no land-as-landed base.
	wantNotLanded := func(t *testing.T, h *harness, d Decision, seq SequenceNumber, ap ApprovalRef) {
		t.Helper()
		wantAccepted(t, d, false)
		if l := landedEvents(d); len(l) != 0 {
			t.Fatalf("landed %+v", l)
		}
		if e := h.entry(seq); !e.unfinished() || e.LandAsLandedBase != "" || e.Approval != ap {
			t.Fatalf("entry %+v", e)
		}
	}
	// replayOn returns the replay that d issues for B, which must be onto base.
	replayOn := func(t *testing.T, d Decision, base CommitRef) Replay {
		t.Helper()
		r := find[Replay](t, d)
		if r.Location != "loc-B" || r.Base != base {
			t.Fatalf("replay %+v, want B's onto %s", r, base)
		}
		return r
	}

	t.Run("the base's segment voided by an answer after the replay began", func(t *testing.T) {
		h := boardA(t, DependencyBoarded)
		h.fetched(find[Fetch](t, h.last).Key())
		d := h.round()
		replay := replayOn(t, d, "T0+A")
		h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr-A"})
		h.apply(CheckFailed{
			Key: find[ReadConclusion](t, h.round()).Key(), Failures: []CheckFailure{failedInChange}, ChangedFiles: []string{"changed"},
		})
		wantAccepted(t, h.apply(FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "T0+A!", Fixes: []CommitRef{"A!"}}}), false)
		if g := h.segment(1); g.Status != SegmentVoided {
			t.Fatalf("segment %+v", g)
		}
		h.apply(NoChange{Key: replay.Key()})
		wantNotLanded(t, h, h.apply(LandAsLandedAnswer{Report: 2}), 2, "ap-B")
	})

	t.Run("the base's segment voided by an alight before the replay", func(t *testing.T) {
		h := boardA(t, DependencyBoarded)
		fetch := find[Fetch](t, h.last)
		h.apply(Alight{Unit: "A"})
		h.fetched(fetch.Key())
		replay := replayOn(t, h.round(), "T0+A")
		h.apply(NoChange{Key: replay.Key()})
		wantNotLanded(t, h, h.apply(LandAsLandedAnswer{Report: 1}), 2, "ap-B")
	})

	t.Run("the target branch rolled back from the base before the answer", func(t *testing.T) {
		h := boardA(t, DependencyLanded)
		h.apply(CheckStartDone{Key: find[StartCheck](t, h.round()).Key(), Request: "cr-A"})
		h.apply(CheckConcluded{Key: find[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		read := find[ReadTip](t, h.apply(FastForwardDone{Key: find[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded}))
		h.fetched(find[Fetch](t, h.round()).Key())
		h.apply(NoChange{Key: replayOn(t, h.round(), "T0+A").Key()})
		find[CheckLandedPage](t, h.apply(TipReadDone{Key: read.Key(), Tip: "T0", Exists: true, Commits: []CommitOnBranch{{Commit: "T0+A"}}}))
		wantNotLanded(t, h, h.apply(LandAsLandedAnswer{Report: 1}), 2, "ap-B")
		f := find[Fetch](t, h.round())
		if f.Location != "loc-B" {
			t.Fatalf("fetch %+v, want B built again", f)
		}
		h.fetched(f.Key())
		replayOn(t, h.round(), "T0")
	})

	t.Run("the target branch missing", func(t *testing.T) {
		h := newHarness(t, reported(ReasonContentOnBase, Evidence{Base: "T0"}))
		h.apply(TipReadDone{Key: observeKey("main", "T0"), Exists: false})
		wantNotLanded(t, h, h.apply(LandAsLandedAnswer{Report: 1}), 1, "ap-U")
	})

	t.Run("a held entry's landed base rolled back before the release", func(t *testing.T) {
		h := newHarness(t, contentOnBase())
		h.apply(LandAsLandedAnswer{Report: 1})
		h.apply(Hold{Unit: "U"})
		read := find[ReadTip](t, h.apply(FastForwardDone{Key: find[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded}))
		h.apply(TipReadDone{Key: read.Key(), Tip: "T0", Exists: true, Commits: []CommitOnBranch{{Commit: "V1"}}})
		d := h.apply(Release{Unit: "U"})
		if l := landedEvents(d); len(l) != 0 {
			t.Fatalf("landed %+v", l)
		}
		if e := h.entry(2); e.Status != EntryQueued || e.LandAsLandedBase != "" || e.Approval != "ap-U" {
			t.Fatalf("entry %+v", e)
		}
	})
}

// TestLandAsLandedObservesUnplacedBase checks an answer to end as landed whose base is neither the recorded tip nor
// the tip or the base of a landed segment whose landing stands: the base was the recorded tip until an external
// change moved it, so the entry waits on the observation of the target branch, whose candidates carry the base. An
// observation that finds the base on the branch ends the entry as landed; one that finds the branch rolled back past
// the base, or deleted and recreated before it, makes the entry a plain queued entry, built again with the same
// approval, also when the answer was recorded while the entry was held and the rollback came before the release.
func TestLandAsLandedObservesUnplacedBase(t *testing.T) {
	// observe answers the observation in flight with the target branch at tip and the commits on.
	observe := func(h *harness, tip CommitRef, on ...CommitOnBranch) Decision {
		h.t.Helper()
		return h.apply(TipReadDone{Key: h.state.Branch.TipRead, Tip: tip, Exists: true, Commits: on})
	}
	// onExternalBase pushes T0+x to the target branch from outside the train, then builds U onto it until the replay
	// finds U's content on base T0+x and reports it.
	onExternalBase := func(t *testing.T) *harness {
		t.Helper()
		h := newHarness(t, baseState())
		observe(h, "T0+x", CommitOnBranch{Commit: "T0", On: true})
		h.apply(submit("U"))
		h.fetched(h.nextFetch().Key())
		r := find[Replay](t, h.round())
		h.apply(NoChange{Key: r.Key()})
		if rep := h.state.reportByNumber(1); r.Base != "T0+x" || rep == nil || rep.Reason != ReasonContentOnBase || rep.Evidence.Base != "T0+x" {
			t.Fatalf("replay %+v, report %+v", r, rep)
		}
		return h
	}
	// endWalk ends the rollback walk that d starts, with no landed entry to check.
	endWalk := func(t *testing.T, h *harness, d Decision) {
		t.Helper()
		h.apply(LandedPageChecked{Key: find[CheckLandedPage](t, d).Key()})
		if h.state.Branch.Walk != nil || h.state.Branch.RecordedTip != "T0" || h.state.Branch.Missing {
			t.Fatalf("branch %+v", h.state.Branch)
		}
	}
	// wantWaits fails unless d ends nothing as landed and, after a round, U waits for base on the observation in
	// flight; the answer to that observation, at tip and without the base, leaves U waiting, and the next observation
	// carries the base.
	wantWaits := func(t *testing.T, h *harness, d Decision, base, tip CommitRef) {
		t.Helper()
		if l := landedEvents(d); len(l) != 0 {
			t.Fatalf("landed %+v, want U waiting for an observation of %s", l, base)
		}
		h.round()
		if e := h.entry(1); e.Status != EntryQueued || e.LandAsLandedBase != base || e.Report != 0 {
			t.Fatalf("entry %+v, want it waiting for %s", e, base)
		}
		if ws := Explain(h.state).Entries[1].Waits; !slices.Contains(ws, Wait{On: WaitOnAction, Action: h.state.Branch.TipRead}) {
			t.Fatalf("waits %+v, want the observation %s", ws, h.state.Branch.TipRead)
		}
		read := find[ReadTip](t, observe(h, tip))
		if !slices.Contains(read.Candidates, base) || h.entry(1).LandAsLandedBase != base {
			t.Fatalf("observation %+v, entry %+v", read, h.entry(1))
		}
	}
	// wantBuiltAgain answers the observation in flight with the target branch at T0 without T0+x and fails unless U
	// becomes a plain queued entry, built again onto T0 with its approval.
	wantBuiltAgain := func(t *testing.T, h *harness) {
		t.Helper()
		d := observe(h, "T0", CommitOnBranch{Commit: "T0+x"})
		if l := landedEvents(d); len(l) != 0 {
			t.Fatalf("landed %+v", l)
		}
		if e := h.entry(1); e.Status != EntryQueued || e.LandAsLandedBase != "" || e.Approval != "ap-U" {
			t.Fatalf("entry %+v, want a plain queued entry", e)
		}
		h.fetched(h.nextFetch().Key())
		if r := find[Replay](t, h.round()); r.Location != "loc-U" || r.Base != "T0" {
			t.Fatalf("replay %+v, want U's onto T0", r)
		}
	}

	t.Run("the target branch rolled back past the base before the answer", func(t *testing.T) {
		h := onExternalBase(t)
		endWalk(t, h, observe(h, "T0", CommitOnBranch{Commit: "T0+x"}))
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		wantWaits(t, h, d, "T0+x", "T0")
		wantBuiltAgain(t, h)
	})

	t.Run("the target branch deleted and recreated before the base", func(t *testing.T) {
		h := onExternalBase(t)
		h.apply(TipReadDone{Key: h.state.Branch.TipRead})
		endWalk(t, h, observe(h, "T0", CommitOnBranch{Commit: "T0+x"}))
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		wantWaits(t, h, d, "T0+x", "T0")
		wantBuiltAgain(t, h)
	})

	t.Run("the answer recorded while held, the target branch rolled back before the release", func(t *testing.T) {
		h := onExternalBase(t)
		h.apply(Hold{Unit: "U"})
		wantAccepted(t, h.apply(LandAsLandedAnswer{Report: 1}), false)
		endWalk(t, h, observe(h, "T0", CommitOnBranch{Commit: "T0+x"}))
		wantWaits(t, h, h.apply(Release{Unit: "U"}), "T0+x", "T0")
		wantBuiltAgain(t, h)
	})

	t.Run("an external push keeps the base, and the observation ends the entry", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(h.nextFetch().Key())
		r := find[Replay](t, h.round())
		observe(h, "T0+x", CommitOnBranch{Commit: "T0", On: true})
		h.apply(NoChange{Key: r.Key()})
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		wantWaits(t, h, d, "T0", "T0+x")
		wantEndedAsLanded(t, h, observe(h, "T0+x", CommitOnBranch{Commit: "T0", On: true}), 1, "T0")
	})
}

// TestLandAsLandedBaseVoidedInRound checks that an entry waiting for its land-as-landed base becomes a plain queued
// entry in the decision that voids the base's segment: no round ends with an entry waiting on a voided base, for
// which Explain would give no wait.
func TestLandAsLandedBaseVoidedInRound(t *testing.T) {
	h := boardA(t, DependencyBoarded)
	h.state.Params.FailureDeadline = time.Minute
	h.fetched(find[Fetch](t, h.last).Key())
	d := h.round()
	replay := find[Replay](t, d)
	h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr-A"})
	h.apply(NoChange{Key: replay.Key()})
	h.apply(LandAsLandedAnswer{Report: 1})
	if e := h.entry(2); e.Status != EntryQueued || e.LandAsLandedBase != "T0+A" {
		t.Fatalf("entry %+v, want it waiting for T0+A", e)
	}
	h.apply(CheckFailed{
		Key: find[ReadConclusion](t, h.round()).Key(), Failures: []CheckFailure{failedInChange}, ChangedFiles: []string{"changed"},
	})
	h.now = h.now.Add(time.Hour)
	h.round()
	if g := h.segment(1); g.Status != SegmentVoided || g.VoidReason != VoidDeadline {
		t.Fatalf("segment %+v, want it voided at the deadline", g)
	}
	if e := h.entry(2); e.Status != EntryQueued || e.LandAsLandedBase != "" {
		t.Fatalf("entry %+v, want a plain queued entry", e)
	}
	if ex := Explain(h.state).Entries[2]; len(ex.Waits) == 0 {
		t.Fatalf("explanation %+v gives no wait", ex)
	}
}

// TestAnswerRecordedWhileHeld checks that each of retry, waive, wait for ahead and land as landed given while the
// entry is held is recorded and carried out at the release, as a rebuild when the segment was voided meanwhile, and
// that an answer given while the project is paused is carried out by the first round after the pause.
func TestAnswerRecordedWhileHeld(t *testing.T) {
	onTrain := []struct {
		in    Input
		check func(*testing.T, *harness)
	}{
		{RetryAnswer{Report: 1}, func(t *testing.T, h *harness) {
			if !h.segment(1).RetryDue {
				t.Fatalf("segment %+v", h.segment(1))
			}
			only[RetryCheck](t, h.round())
		}},
		{waive, func(t *testing.T, h *harness) {
			if g := h.segment(1); g.Status != SegmentPassed || g.Waiver == nil || g.Waiver.Report != 1 {
				t.Fatalf("segment %+v", g)
			}
		}},
		{WaitForAheadAnswer{Report: 1}, func(t *testing.T, h *harness) {
			if !h.segment(1).WaitingForAhead {
				t.Fatalf("segment %+v", h.segment(1))
			}
			only[RetryCheck](t, h.round())
		}},
	}
	for _, c := range onTrain {
		t.Run(reflect.TypeOf(c.in).Name(), func(t *testing.T) {
			h := twoOnTrain(t)
			failAt(h, 1, "a.go")
			h.apply(Hold{Unit: "U"})
			before := h.segment(1)
			d := h.apply(c.in)
			wantAccepted(t, d, false)
			if e := h.entry(1); len(d.Events)+len(d.Actions) != 0 || e.Status != EntryOnTrain || e.Report != 1 ||
				!reflect.DeepEqual(h.segment(1), before) || h.state.Reports[0].Answer == nil {
				t.Fatalf("decision %+v, entry %+v, segment %+v", d, e, h.segment(1))
			}
			if d := h.round(); len(find0[RetryCheck](d)) != 0 {
				t.Fatalf("retried while held: %+v", d.Actions)
			}
			h.apply(Release{Unit: "U"})
			if e := h.entry(1); e.Status != EntryOnTrain || e.Report != 0 {
				t.Fatalf("entry %+v", e)
			}
			c.check(t, h)
		})
	}

	t.Run(reflect.TypeOf(LandAsLandedAnswer{}).Name(), func(t *testing.T) {
		h := newHarness(t, reported(ReasonContentOnBase, Evidence{Base: "T0"}))
		h.apply(Hold{Unit: "U"})
		d := h.apply(LandAsLandedAnswer{Report: 1})
		wantAccepted(t, d, false)
		if e := h.entry(1); len(d.Events) != 0 || e.Status != EntryQueued || e.Report != 1 {
			t.Fatalf("decision %+v, entry %+v", d, e)
		}
		if d := h.round(); len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("round while held: %+v", d)
		}
		wantEndedAsLanded(t, h, h.apply(Release{Unit: "U"}), 1, "T0")
	})

	t.Run("the segment voided meanwhile", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		h.apply(Hold{Unit: "V"})
		h.apply(WaitForAheadAnswer{Report: 1})
		h.apply(Alight{Unit: "U"})
		wantEntry(t, h.entry(2), EntryQueued, 2)
		h.apply(Release{Unit: "V"})
		if e := h.entry(2); e.Status != EntryQueued || e.Report != 0 {
			t.Fatalf("entry %+v", e)
		}
		if f := find0[Fetch](h.round()); len(f) != 1 || f[0].Location != "loc-V" {
			t.Fatalf("fetches %+v", f)
		}
	})

	t.Run("while paused", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.state.Paused = true
		h.apply(RetryAnswer{Report: 1})
		if d := h.round(); len(d.Actions) != 0 || h.segment(1).RetryDue || h.entry(1).Report != 1 {
			t.Fatalf("decision %+v, segment %+v", d, h.segment(1))
		}
		h.state.Paused = false
		only[RetryCheck](t, h.round())
		if h.entry(1).Report != 0 {
			t.Fatalf("entry %+v", h.entry(1))
		}
	})
}
