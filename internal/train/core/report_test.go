package core

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

// find returns the one action of type T among the decision's actions.
func find[T Action](t *testing.T, d Decision) T {
	t.Helper()
	var found []T
	for _, a := range d.Actions {
		if a, ok := a.(T); ok {
			found = append(found, a)
		}
	}
	if len(found) != 1 {
		var zero T
		t.Fatalf("want one %T among %+v", zero, d.Actions)
	}
	return found[0]
}

// find0 returns every action of type T among the decision's actions.
func find0[T Action](d Decision) []T {
	var found []T
	for _, a := range d.Actions {
		if a, ok := a.(T); ok {
			found = append(found, a)
		}
	}
	return found
}

// twoOnTrain puts U (sequence 1, segment 1, base T0, tip U1, request cr1) and V (sequence 2, segment 2, base U1,
// tip V1, request cr2) on the train, both checking with a conclusion read in flight.
func twoOnTrain(t *testing.T) *harness {
	t.Helper()
	s := baseState()
	s.Params.FailureDeadline = time.Minute
	h := newHarness(t, s)
	h.apply(submit("U"))
	h.apply(submit("V"))
	h.build("U1")
	fetch := h.nextFetch()
	d := h.round()
	h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr1"})
	h.fetched(fetch.Key())
	h.apply(ReplayDone{Key: find[Replay](t, h.round()).Key(), Tip: "V1"})
	h.apply(BasicCheckDone{Key: find[RunBasicCheck](t, h.round()).Key()})
	push := find[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	h.round()
	d = h.round()
	h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr2"})
	h.round()
	if h.state.nextBase() != "V1" || h.segment(1).CheckKey == "" || h.segment(2).CheckKey == "" {
		t.Fatalf("setup: %+v", h.state)
	}
	return h
}

// failAt fails the check of segment id with a retryable failure of test or code in files.
func failAt(h *harness, id SegmentID, files ...string) Decision {
	return h.apply(CheckFailed{
		Key: h.segment(id).CheckKey,
		Failures: []CheckFailure{{
			Check: "unit", Test: "TestX", Link: "https://example.test/log", Class: FailureTestOrCode, Retryable: true,
			Files: files, FilesKnown: true,
		}},
		ChangedFiles: []string{"a.go", "b.go"},
	})
}

func voidedEvents(d Decision) []Voided {
	var out []Voided
	for _, ev := range d.Events {
		if v, ok := ev.(Voided); ok {
			out = append(out, v)
		}
	}
	return out
}

// TestWalkthroughFailureAndFix follows the second table of the design's walkthrough: a failed check on U's
// segment, the answer with a fix, and the rebuilds of U and V.
func TestWalkthroughFailureAndFix(t *testing.T) {
	h := twoOnTrain(t)

	d := failAt(h, 1, "a.go")
	if g := h.segment(1); g.Status != SegmentFailed || g.CheckKey != "" {
		t.Fatalf("segment %+v", g)
	}
	wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	r := h.state.Reports[0]
	if r.Number != 1 || r.Entry != 1 || r.Reason != ReasonCheckFailedInChange || r.Answer != nil || h.entry(1).Report != 1 {
		t.Fatalf("report %+v", r)
	}
	if len(d.Events) != 1 || len(d.Actions) != 0 {
		t.Fatalf("decision %+v", d)
	}
	ev, ok := d.Events[0].(AuthorNeeded)
	if !ok || ev.Number != 1 || ev.Unit != "U" || ev.Evidence.Failures[0].Files[0] != "a.go" || ev.Evidence.Base != "T0" {
		t.Fatalf("event %+v", d.Events[0])
	}

	// V's segment stays on the train while the report waits, and no regular build starts while U's is failed.
	h.apply(submit("W"))
	if idle := h.round(); len(find0[Fetch](idle)) != 0 {
		t.Fatalf("a build started beside a failed segment: %+v", idle.Actions)
	}

	d = h.apply(FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "U2", Fixes: []CommitRef{"fix1"}}})
	if d.Reply == nil || d.Reply.Err != nil {
		t.Fatalf("reply %+v", d.Reply)
	}
	if g := h.segment(1); g.Status != SegmentVoided || g.VoidReason != VoidAnswer {
		t.Fatalf("segment 1 %+v", g)
	}
	if g := h.segment(2); g.Status != SegmentVoided || g.VoidReason != VoidCascaded {
		t.Fatalf("segment 2 %+v", g)
	}
	wantEntry(t, h.entry(1), EntryQueued, 1)
	wantEntry(t, h.entry(2), EntryQueued, 2)
	if h.entry(1).Fix == nil || h.entry(1).Fix.Tip != "U2" || h.state.Reports[0].Answer == nil || h.state.nextBase() != "T0" {
		t.Fatalf("entry %+v, next base %q", h.entry(1), h.state.nextBase())
	}
	wantVoided := []Voided{
		{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidAnswer, Next: NextRequeue},
		{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
	}
	if !reflect.DeepEqual(voidedEvents(d), wantVoided) || len(d.Events) != 2 {
		t.Fatalf("events %+v", d.Events)
	}
	wantActions := []Action{
		Cleanup{keyed: keyed{"cleanup/train/1/cr1"}, CheckRequest: "cr1", Branch: "train/1"},
		CancelCheck{keyed: keyed{"cancel/2"}, CheckRequest: "cr2"},
		Cleanup{keyed: keyed{"cleanup/train/2/cr2"}, CheckRequest: "cr2", Branch: "train/2"},
	}
	if !reflect.DeepEqual(d.Actions, wantActions) {
		t.Fatalf("actions %+v", d.Actions)
	}

	// U is the head; its fixed segment is based on T0, and the replay step commits it again on T0 as U3.
	fetch := only[Fetch](t, h.round())
	if e := h.entry(1); e.Status != EntryBuilding || e.Build.Base != "T0" {
		t.Fatalf("U %+v", e.Build)
	}
	h.fetched(fetch.Key())
	replay := only[Replay](t, h.round())
	if replay.Base != "T0" || replay.Fix == nil || replay.Fix.Base != "T0" || replay.Fix.Tip != "U2" {
		t.Fatalf("replay %+v", replay)
	}
	h.apply(ReplayDone{Key: replay.Key(), Tip: "U3"})
	check := only[RunBasicCheck](t, h.round())
	if check.Tip != "U3" {
		t.Fatalf("basic check %+v", check)
	}
	h.apply(BasicCheckDone{Key: check.Key()})
	push := only[Push](t, h.round())
	if push.Tip != "U3" {
		t.Fatalf("push %+v", push)
	}
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	d = h.round()
	if g := h.segment(3); g.Base != "T0" || g.Tip != "U3" || g.Status != SegmentAwaitingCheck || len(d.Events) != 1 {
		t.Fatalf("segment %+v, events %+v", g, d.Events)
	}

	// V is the head of the queue and builds on U3 from the round U boarded in.
	fetch = h.nextFetch()
	if e := h.entry(2); e.Status != EntryBuilding || e.Build.Base != "U3" {
		t.Fatalf("V %+v", e.Build)
	}
	if fetch.Location != "loc-V" {
		t.Fatalf("fetch %+v", fetch)
	}
}

// TestVoidCascades covers what one void decision does to the segments behind.
func TestVoidCascades(t *testing.T) {
	t.Run("a segment behind the voided one is voided, one before it is not", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		d := h.apply(RebuildAnswer{Report: 1})
		if d.Reply.Err != nil || h.segment(1).Status != SegmentChecking || h.segment(2).VoidReason != VoidAnswer {
			t.Fatalf("decision %+v, segments %+v", d, h.state.Segments)
		}
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if h.state.nextBase() != "U1" || len(voidedEvents(d)) != 1 {
			t.Fatalf("next base %q, events %+v", h.state.nextBase(), d.Events)
		}
	})
	t.Run("an entry awaiting an answer keeps waiting", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		failAt(h, 1, "a.go")
		d := h.apply(RebuildAnswer{Report: 2})
		wantEntry(t, h.entry(1), EntryQueued, 1)
		wantEntry(t, h.entry(2), EntryAwaitingAnswer, 2)
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidAnswer, Next: NextRequeue},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextAwaitAnswer},
		}
		if !reflect.DeepEqual(voidedEvents(d), want) || h.state.Reports[0].Answer != nil || h.entry(2).Report != 1 {
			t.Fatalf("events %+v, reports %+v", d.Events, h.state.Reports)
		}
		// Nothing is reported twice, and no build starts for the entry that waits.
		if d := h.round(); len(find0[Fetch](d)) != 1 || find0[Fetch](d)[0].Location != "loc-U" {
			t.Fatalf("round %+v", d.Actions)
		}
	})
	t.Run("a check still starting leaves no request behind", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		start := only[StartCheck](t, h.round())
		h.apply(Alight{Unit: "U"})
		d := h.apply(CheckStartDone{Key: start.Key(), Request: "cr9"})
		if c := only[Cleanup](t, d); c.CheckRequest != "cr9" {
			t.Fatalf("cleanup %+v", c)
		}
	})
}

// TestFixAndRebuildAnswers covers the rules of "答复的规则" this unit implements.
func TestFixAndRebuildAnswers(t *testing.T) {
	fix := FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "U2", Fixes: []CommitRef{"fix1"}}}
	t.Run("matching, repeat and a different answer", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		if d := h.apply(fix); d.Reply.Err != nil {
			t.Fatalf("reply %+v", d.Reply)
		}
		before := h.state.Clone()
		d := h.apply(fix)
		if d.Reply.Err != nil || !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("repeat: %+v", d)
		}
		for _, other := range []Input{
			RebuildAnswer{Report: 1},
			FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "U3"}},
		} {
			if d := h.apply(other); !errors.Is(d.Reply.Err, ErrReportMismatch) || !reflect.DeepEqual(d.State, before) {
				t.Fatalf("different answer %+v: %+v", other, d)
			}
		}
	})
	t.Run("an unknown number and an answer that does not apply", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		if d := h.apply(RebuildAnswer{Report: 7}); !errors.Is(d.Reply.Err, ErrReportMismatch) {
			t.Fatalf("reply %+v", d.Reply)
		}
		if d := h.apply(FixAnswer{Report: 1}); !errors.Is(d.Reply.Err, ErrAnswerNotApplicable) {
			t.Fatalf("reply %+v", d.Reply)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	})
	t.Run("an ended entry returns its outcome", func(t *testing.T) {
		for _, end := range []EntryStatus{EntryLanded, EntryAlighted} {
			h := twoOnTrain(t)
			failAt(h, 1, "a.go")
			h.state.Entries[0].Status = end
			before := h.state.Clone()
			d := h.apply(fix)
			if d.Reply.Err != nil || d.Reply.Outcome != end || !reflect.DeepEqual(d.State, before) {
				t.Fatalf("%s: %+v", end, d)
			}
		}
	})
	t.Run("a conflict reports to the author and the fixed segment is replayed on another base", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		if replay.Fix != nil {
			t.Fatalf("replay %+v", replay)
		}
		d := h.apply(ReplayConflict{Key: replay.Key(), Commits: []CommitRef{"c1"}, Files: []string{"a.go"}})
		ev, ok := d.Events[0].(AuthorNeeded)
		if !ok || len(d.Events) != 1 || ev.Reason != ReasonReplayConflict || ev.Evidence.ConflictFiles[0] != "a.go" || ev.Evidence.Base != "T0" {
			t.Fatalf("events %+v", d.Events)
		}
		if e := h.entry(1); e.Status != EntryAwaitingAnswer || e.Build != nil {
			t.Fatalf("entry %+v", e)
		}
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("a build started for an entry awaiting an answer: %+v", d.Actions)
		}
		h.state.Branch.RecordedTip = "T1"
		h.apply(FixAnswer{Report: 1, Fix: FixedSegment{Base: "T0", Tip: "U2", Fixes: []CommitRef{"fix1"}}})
		wantEntry(t, h.entry(1), EntryQueued, 1)
		h.fetched(only[Fetch](t, h.round()).Key())
		replay = only[Replay](t, h.round())
		if replay.Base != "T1" || replay.Commits != (CommitRange{From: "base", To: "U-head"}) ||
			replay.Fix == nil || replay.Fix.Tip != "U2" || replay.Fix.Fixes[0] != "fix1" {
			t.Fatalf("replay %+v", replay)
		}
	})
	t.Run("a stale conflict changes nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		before := h.state.Clone()
		if d := h.apply(ReplayConflict{Key: "nobody"}); !reflect.DeepEqual(d.State, before) || len(d.Events) != 0 {
			t.Fatalf("decision %+v", d)
		}
	})
}

// TestReportDeadlineVoids covers the failure deadline: voided after it, untouched before it, the report stays
// valid and the entry keeps waiting.
func TestReportDeadlineVoids(t *testing.T) {
	h := twoOnTrain(t)
	failAt(h, 1, "other.go")
	if r := h.state.Reports[0]; r.Reason != ReasonCheckFailedUnclear {
		t.Fatalf("report %+v", r)
	}
	if _, ok := h.last.Events[0].(JudgementNeeded); !ok {
		t.Fatalf("event %+v", h.last.Events[0])
	}
	if d := h.round(); len(d.Events) != 0 || h.segment(1).Status != SegmentFailed {
		t.Fatalf("before the deadline: %+v", d)
	}
	h.now = h.now.Add(time.Minute)
	d := h.round()
	want := []Voided{
		{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDeadline, Next: NextAwaitAnswer},
		{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
	}
	if !reflect.DeepEqual(voidedEvents(d), want) {
		t.Fatalf("events %+v", d.Events)
	}
	wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	if r := h.state.Reports[0]; r.Answer != nil || h.entry(1).Report != 1 {
		t.Fatalf("report %+v", r)
	}
	// U is not rebuilt by itself; V is, in the same round, and the valid report still takes an answer.
	wantEntry(t, h.entry(2), EntryBuilding, 2)
	if f := find0[Fetch](d); len(f) != 1 || f[0].Location != "loc-V" {
		t.Fatalf("fetches %+v", f)
	}
	if d := h.apply(RebuildAnswer{Report: 1}); d.Reply.Err != nil {
		t.Fatalf("reply %+v", d.Reply)
	}
	wantEntry(t, h.entry(1), EntryQueued, 1)
}

// TestVoidCancelsRetryInFlight checks that voiding a failed segment whose check retry is in flight cancels its
// checks, as voiding a checking segment does.
func TestVoidCancelsRetryInFlight(t *testing.T) {
	h := newHarness(t, reported(ReasonCheckFailedUnclear, Evidence{Base: "T0", Retryable: true}))
	h.apply(RetryAnswer{Report: 1})
	retry := find[RetryCheck](t, h.round())
	if g := h.segment(1); g.Status != SegmentFailed || g.CheckKey != retry.Key() {
		t.Fatalf("segment %+v, want failed with the retry in flight", g)
	}
	d := h.apply(Alight{Unit: "U"})
	if c := find[CancelCheck](t, d); c.CheckRequest != "cr1" {
		t.Fatalf("cancel %+v", c)
	}
}
