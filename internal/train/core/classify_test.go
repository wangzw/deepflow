package core

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
)

// failed is a failed item of check with files known.
func failed(check string, class FailureClass, retryable bool, files ...string) CheckFailure {
	return CheckFailure{
		Check: check, Link: "https://example.test/" + check, Class: class, Retryable: retryable, Files: files, FilesKnown: true,
	}
}

func timedOut(key ActionKey) CheckFailed {
	return CheckFailed{Key: key, Failures: []CheckFailure{failed("unit", FailureTimeout, true)}}
}

// reportEvents returns the report events of d, in order.
func reportEvents(d Decision) []Event {
	var out []Event
	for _, ev := range d.Events {
		switch ev.(type) {
		case AuthorNeeded, JudgementNeeded:
			out = append(out, ev)
		}
	}
	return out
}

// onlyReport returns the one report event of d, which must be a T.
func onlyReport[T Event](t *testing.T, d Decision) T {
	t.Helper()
	ev := reportEvents(d)
	if len(ev) != 1 {
		t.Fatalf("report events %+v", ev)
	}
	r, ok := ev[0].(T)
	if !ok {
		t.Fatalf("report event %T, want %T", ev[0], r)
	}
	return r
}

// unchanged fails unless d leaves the state before it as it was, with no event and no action.
func unchanged(t *testing.T, before State, d Decision) {
	t.Helper()
	if !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
		t.Fatalf("decision changed something: %+v", d)
	}
}

// TestFailureClassification checks each row of the table of "合并段失败" and each reason it gives, the first row
// that matches deciding, with the evidence's basis and flags, the failed checks the segment records and the usage
// estimate from the failed conclusion.
func TestFailureClassification(t *testing.T) {
	const testOrCode = FailureTestOrCode
	cases := []struct {
		name      string
		segment   SegmentID
		setup     func(*State)
		failures  []CheckFailure
		reason    ReportReason
		basis     string
		retryable bool
		waivable  bool
	}{
		{
			name: "row 1: cancelled, timed out and not started",
			failures: []CheckFailure{
				failed("unit", FailureCancelled, true), failed("lint", FailureTimeout, true),
				failed("unit", FailureNotStarted, true),
			},
		},
		{
			name:     "row 1: infrastructure on a file the segment changes",
			failures: []CheckFailure{failed("unit", FailureCancelled, true, "a.go")},
		},
		{
			name:      "row 1: at the retry limit",
			setup:     func(s *State) { s.Params.MaxCheckRetries = 0 },
			failures:  []CheckFailure{failed("unit", FailureTimeout, true)},
			reason:    ReasonRetriesExhausted,
			basis:     "every failed item was cancelled, timed out or did not start, and the retries reached the limit",
			retryable: true, waivable: true,
		},
		{
			name:     "row 2: infrastructure that cannot be retried",
			failures: []CheckFailure{failed("unit", FailureCancelled, false)},
			reason:   ReasonCheckNotRetryable, basis: "a failed item cannot be retried", waivable: true,
		},
		{
			name:     "row 2: before a failure in a file the segment changes",
			failures: []CheckFailure{failed("unit", testOrCode, false, "a.go")},
			reason:   ReasonCheckNotRetryable, basis: "a failed item cannot be retried", waivable: true,
		},
		{
			name:   "row 2: no failed item",
			reason: ReasonCheckFailedUnclear, basis: "the evidence names no failed item", retryable: true, waivable: true,
		},
		{
			name:     "row 2: an item of no class",
			failures: []CheckFailure{failed("unit", "", true, "a.go")},
			reason:   ReasonCheckFailedUnclear, basis: "a failed item has no class", retryable: true, waivable: true,
		},
		{
			name:     "row 3: on the segment ahead",
			setup:    func(s *State) { s.Segments[0].FailedChecks = []string{"unit"} },
			failures: []CheckFailure{failed("lint", testOrCode, true, "a.go"), failed("unit", testOrCode, true, "a.go")},
			reason:   ReasonCheckFailedUnclear, basis: "check unit also fails on the segment of U ahead",
			retryable: true, waivable: true,
		},
		{
			name:     "row 3: on the tip",
			setup:    func(s *State) { s.Branch.TipFailedChecks = []string{"unit"} },
			failures: []CheckFailure{failed("unit", testOrCode, true, "a.go")},
			reason:   ReasonCheckFailedUnclear, basis: "check unit also fails on the tip of the target branch",
			retryable: true, waivable: true,
		},
		{
			name:     "row 4: a segment behind does not count for row 3",
			segment:  1,
			setup:    func(s *State) { s.Segments[1].FailedChecks = []string{"unit"} },
			failures: []CheckFailure{failed("unit", testOrCode, true, "a.go")},
			reason:   ReasonCheckFailedInChange, basis: "a failed item is in a file the segment changes",
			retryable: true, waivable: true,
		},
		{
			name:     "row 4: one item in a file the segment changes is enough",
			failures: []CheckFailure{failed("lint", testOrCode, true, "other.go"), failed("unit", testOrCode, true, "b.go")},
			reason:   ReasonCheckFailedInChange, basis: "a failed item is in a file the segment changes",
			retryable: true, waivable: true,
		},
		{
			name:     "row 4: after the branch stopped accepting waives",
			setup:    func(s *State) { s.Branch.WaiveRefused = true },
			failures: []CheckFailure{failed("unit", testOrCode, true, "a.go")},
			reason:   ReasonCheckFailedInChange, basis: "a failed item is in a file the segment changes",
			retryable: true,
		},
		{
			name: "row 5: an infrastructure item in a file the segment changes does not count",
			failures: []CheckFailure{
				failed("unit", testOrCode, true, "other.go"), failed("lint", FailureCancelled, true, "a.go"),
			},
			reason: ReasonCheckFailedUnclear, basis: "no failed item is in a file the segment changes",
			retryable: true, waivable: true,
		},
		{
			name:      "row 5: files unknown",
			failures:  []CheckFailure{{Check: "unit", Class: testOrCode, Retryable: true}},
			reason:    ReasonCheckFailedUnclear,
			basis:     "no failed item is in a file the segment changes, and the files of a failed test or code are unknown",
			retryable: true, waivable: true,
		},
	}
	changed := []string{"a.go", "b.go"}
	checks := []Check{{Ref: "unit"}, {Ref: "lint"}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := twoOnTrain(t)
			h.state.Params.MaxCheckRetries = 1
			if c.setup != nil {
				c.setup(&h.state)
			}
			id := SegmentID(2)
			if c.segment != 0 {
				id = c.segment
			}
			seg := h.segment(id)
			e := h.entry(seg.Entry)
			d := h.apply(CheckFailed{Key: seg.CheckKey, Failures: c.failures, ChangedFiles: changed, Checks: checks})

			g := h.segment(id)
			names := []string{}
			for _, f := range c.failures {
				if !slices.Contains(names, f.Check) {
					names = append(names, f.Check)
				}
			}
			slices.Sort(names)
			if g.Status != SegmentFailed || g.CheckKey != "" || !slices.Equal(g.FailedChecks, names) ||
				!reflect.DeepEqual(g.Checks, checks) || h.state.Branch.CheckUsage != 2 {
				t.Fatalf("segment %+v, usage %d", g, h.state.Branch.CheckUsage)
			}
			if c.reason == "" {
				if !g.RetryDue || len(d.Events)+len(d.Actions) != 0 || len(h.state.Reports) != 0 {
					t.Fatalf("retry: segment %+v, decision %+v", g, d)
				}
				wantEntry(t, h.entry(e.Sequence), EntryOnTrain, e.Sequence)
				return
			}
			detail := ReportDetail{Unit: e.Unit, Approval: e.Approval, Number: 1, Reason: c.reason, Evidence: Evidence{
				Base: seg.Base, Failures: c.failures, ChangedFiles: changed, Basis: c.basis,
				Retryable: c.retryable, Waivable: c.waivable,
			}}
			var want Event = JudgementNeeded{detail}
			if c.reason == ReasonCheckFailedInChange {
				want = AuthorNeeded{detail}
			}
			if g.RetryDue || !reflect.DeepEqual(d.Events, []Event{want}) || len(d.Actions) != 0 {
				t.Fatalf("segment %+v, decision %+v, want event %+v", g, d, want)
			}
			wantEntry(t, h.entry(e.Sequence), EntryAwaitingAnswer, e.Sequence)
			if h.entry(e.Sequence).Report != 1 {
				t.Fatalf("entry %+v", h.entry(e.Sequence))
			}
		})
	}
}

// retryDue puts U (sequence 1, segment 1, request cr1, at most one retry) on the train, failed by a timeout with
// its retry due.
func retryDue(t *testing.T) *harness {
	t.Helper()
	s := baseState()
	s.Params.MaxCheckRetries = 1
	h := newHarness(t, s)
	h.apply(submit("U"))
	h.build("U1")
	h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
	h.apply(timedOut(only[ReadConclusion](t, h.round()).Key()))
	if g := h.segment(1); g.Status != SegmentFailed || !g.RetryDue || g.Retries != 0 {
		t.Fatalf("setup: segment %+v", g)
	}
	return h
}

// TestInfrastructureRetries checks the retries of the first row of "合并段失败": up to the limit and then a report;
// a retry waits while the entry is held, the project paused, the branch broken and for capacity, in the order of the
// claims; an urgent segment retries during a breakage; a rebuilt segment counts from zero; a stale result of a retry
// changes nothing.
func TestInfrastructureRetries(t *testing.T) {
	t.Run("up to the limit, then a report", func(t *testing.T) {
		s := baseState()
		s.Params.MaxCheckRetries = 2
		h := newHarness(t, s)
		h.apply(submit("U"))
		seg := h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		read := only[ReadConclusion](t, h.round())
		for i := 1; i <= 2; i++ {
			if d := h.apply(timedOut(read.Key())); len(d.Events)+len(d.Actions) != 0 || !h.segment(seg).RetryDue {
				t.Fatalf("failure %d: %+v, segment %+v", i, d, h.segment(seg))
			}
			wantEntry(t, h.entry(1), EntryOnTrain, 1)
			retry := only[RetryCheck](t, h.round())
			g := h.segment(seg)
			if retry.CheckRequest != "cr1" || retry.Key() != ActionKey(fmt.Sprintf("retry/%d/%d", i, seg)) ||
				g.Status != SegmentFailed || g.Retries != i || g.RetryDue || g.CheckKey != retry.Key() {
				t.Fatalf("retry %d: %+v, segment %+v", i, retry, g)
			}
			if d := h.round(); len(d.Actions) != 0 {
				t.Fatalf("a round with a retry in flight emitted %+v", d.Actions)
			}
			h.apply(CheckRetried{Key: retry.Key()})
			if g := h.segment(seg); g.Status != SegmentChecking || g.CheckKey != "" || !g.PolledAt.IsZero() {
				t.Fatalf("segment after retry %d: %+v", i, g)
			}
			read = only[ReadConclusion](t, h.round())
		}
		if r := onlyReport[JudgementNeeded](t, h.apply(timedOut(read.Key()))); r.Reason != ReasonRetriesExhausted || !r.Evidence.Retryable {
			t.Fatalf("report %+v", r)
		}
		if g := h.segment(seg); g.Retries != 2 || g.RetryDue {
			t.Fatalf("segment %+v", g)
		}
	})

	waits := []struct {
		name          string
		stop, restart func(*harness)
	}{
		{"held", func(h *harness) { h.apply(Hold{Unit: "U"}) }, func(h *harness) { h.apply(Release{Unit: "U"}) }},
		{"paused", func(h *harness) { h.state.Paused = true }, func(h *harness) { h.state.Paused = false }},
		{"broken", func(h *harness) { h.state.Branch.Broken = true }, func(h *harness) { h.state.Branch.Broken = false }},
		{
			"no capacity",
			func(h *harness) { h.state.Capacity = CapacityGrant{Provided: true} },
			func(h *harness) { h.state.Capacity = CapacityGrant{Provided: true, Grant: 1} },
		},
	}
	for _, w := range waits {
		t.Run("waits while "+w.name, func(t *testing.T) {
			h := retryDue(t)
			w.stop(h)
			if d := h.round(); len(find0[RetryCheck](d)) != 0 {
				t.Fatalf("retried: %+v", d.Actions)
			}
			if g := h.segment(1); g.Status != SegmentFailed || !g.RetryDue {
				t.Fatalf("segment %+v", g)
			}
			w.restart(h)
			only[RetryCheck](t, h.round())
			if h.state.Capacity.Provided && h.state.Capacity.Grant != 0 {
				t.Fatalf("capacity %+v", h.state.Capacity)
			}
		})
	}

	t.Run("an urgent segment retries during a breakage", func(t *testing.T) {
		h := retryDue(t)
		h.state.Branch.Broken = true
		h.state.Segments[0].Urgent = true
		only[RetryCheck](t, h.round())
	})

	t.Run("a retry claims in the order of the starts", func(t *testing.T) {
		for _, c := range []struct {
			second Priority
			want   SegmentID
			retry  bool
		}{{PriorityRegular, 1, true}, {PriorityHigh, 2, false}} {
			s := awaitingState("main", awaiting{seq: 1, priority: PriorityRegular}, awaiting{seq: 2, priority: c.second})
			g := &s.Segments[0]
			g.Status, g.RetryDue, g.CheckRequest = SegmentFailed, true, "cr1"
			s.Capacity = CapacityGrant{Provided: true, Grant: 1}
			d := newHarness(t, s).round()
			if len(d.Actions) != 1 {
				t.Fatalf("%s behind: actions %+v", c.second, d.Actions)
			}
			_, retry := d.Actions[0].(RetryCheck)
			got := d.State.segmentByKey(d.Actions[0].Key(), func(g *Segment) ActionKey { return g.CheckKey })
			if got == nil || got.ID != c.want || retry != c.retry {
				t.Fatalf("%s behind: action %+v, want segment %d", c.second, d.Actions[0], c.want)
			}
		}
	})

	t.Run("a rebuilt segment counts from zero", func(t *testing.T) {
		h := retryDue(t)
		h.apply(CheckRetried{Key: only[RetryCheck](t, h.round()).Key()})
		r := onlyReport[JudgementNeeded](t, h.apply(timedOut(only[ReadConclusion](t, h.round()).Key())))
		if r.Reason != ReasonRetriesExhausted || h.segment(1).Retries != 1 {
			t.Fatalf("report %+v, segment %+v", r, h.segment(1))
		}
		h.apply(RebuildAnswer{Report: 1})
		seg := h.build("U2")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr2"})
		d := h.apply(timedOut(only[ReadConclusion](t, h.round()).Key()))
		if g := h.segment(seg); len(d.Events) != 0 || !g.RetryDue || g.Retries != 0 {
			t.Fatalf("rebuilt segment %+v, events %+v", g, d.Events)
		}
	})

	t.Run("a stale retry result changes nothing", func(t *testing.T) {
		h := retryDue(t)
		unchanged(t, h.state.Clone(), h.apply(CheckRetried{Key: "retry/1/1"}))
		retry := only[RetryCheck](t, h.round())
		unchanged(t, h.state.Clone(), h.apply(CheckRetried{Key: "retry/0/1"}))
		unchanged(t, h.state.Clone(), h.apply(CheckRetried{}))
		h.apply(CheckRetried{Key: retry.Key()})
		unchanged(t, h.state.Clone(), h.apply(CheckRetried{Key: retry.Key()}))
		if h.segment(1).Status != SegmentChecking {
			t.Fatalf("segment %+v", h.segment(1))
		}
	})

	t.Run("a failure of a held entry is reported as usual", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(Hold{Unit: "V"})
		if r := onlyReport[AuthorNeeded](t, failAt(h, 2, "a.go")); r.Unit != "V" {
			t.Fatalf("report %+v", r)
		}
	})
}

// TestCheckRequestClosed checks that a check request closed outside the train voids its segment with those behind
// it and reports the entry in the same decision, and that an entry already awaiting an answer keeps its report.
func TestCheckRequestClosed(t *testing.T) {
	t.Run("void with the cascade and a report", func(t *testing.T) {
		h := twoOnTrain(t)
		usage := h.state.Branch.CheckUsage
		d := h.apply(CheckFailed{Key: h.segment(1).CheckKey, RequestClosed: true, ChangedFiles: []string{"a.go"}})
		want := []Event{
			Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidCheckRequestClosed, Next: NextAwaitAnswer},
			Voided{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
			JudgementNeeded{ReportDetail{Unit: "U", Approval: "ap-U", Number: 1, Reason: ReasonCheckRequestClosed, Evidence: Evidence{
				Base: "T0", ChangedFiles: []string{"a.go"}, Basis: "the check request was closed outside the train",
			}}},
		}
		if !reflect.DeepEqual(d.Events, want) {
			t.Fatalf("events %+v", d.Events)
		}
		wantActions := []Action{
			CancelCheck{keyed: keyed{"cancel/1"}, CheckRequest: "cr1"},
			Cleanup{keyed: keyed{"cleanup/train/main/1/cr1"}, CheckRequest: "cr1", Branch: "train/main/1"},
			CancelCheck{keyed: keyed{"cancel/2"}, CheckRequest: "cr2"},
			Cleanup{keyed: keyed{"cleanup/train/main/2/cr2"}, CheckRequest: "cr2", Branch: "train/main/2"},
		}
		if !reflect.DeepEqual(d.Actions, wantActions) {
			t.Fatalf("actions %+v", d.Actions)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		wantEntry(t, h.entry(2), EntryQueued, 2)
		if g := h.segment(1); g.FailedChecks != nil || h.entry(1).Report != 1 || h.state.Branch.CheckUsage != usage {
			t.Fatalf("segment %+v, entry %+v, usage %d", g, h.entry(1), h.state.Branch.CheckUsage)
		}
		if f := find0[Fetch](h.round()); len(f) != 1 || f[0].Location != "loc-V" {
			t.Fatalf("fetches %+v", f)
		}
	})

	t.Run("an entry awaiting an answer keeps its report", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		g := &h.state.Segments[0]
		g.Status, g.CheckKey = SegmentChecking, "conclude/1"
		d := h.apply(CheckFailed{Key: "conclude/1", RequestClosed: true})
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidCheckRequestClosed, Next: NextAwaitAnswer},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
		}
		if !reflect.DeepEqual(voidedEvents(d), want) || len(reportEvents(d)) != 0 {
			t.Fatalf("events %+v", d.Events)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if h.entry(1).Report != 1 || len(h.state.Reports) != 1 {
			t.Fatalf("entry %+v, reports %+v", h.entry(1), h.state.Reports)
		}
	})
}

// TestOneOpenReportPerEntry checks that an entry with an unanswered report gets no second report when its segment
// fails again or is voided, and that the next report after an answer has a higher number.
func TestOneOpenReportPerEntry(t *testing.T) {
	t.Run("a failure while a report is open", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		g := &h.state.Segments[0]
		g.Status, g.CheckKey = SegmentChecking, "conclude/1"
		d := failAt(h, 1, "a.go")
		if len(d.Events)+len(d.Actions) != 0 || h.segment(1).Status != SegmentFailed || len(h.state.Reports) != 1 {
			t.Fatalf("decision %+v, reports %+v", d, h.state.Reports)
		}
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	})

	t.Run("a void while a report is open", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		d := h.apply(CheckFailed{Key: h.segment(1).CheckKey, RequestClosed: true})
		want := []Voided{
			{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidCheckRequestClosed, Next: NextAwaitAnswer},
			{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextAwaitAnswer},
		}
		if r := onlyReport[JudgementNeeded](t, d); !reflect.DeepEqual(voidedEvents(d), want) || r.Unit != "U" || r.Number != 2 {
			t.Fatalf("events %+v", d.Events)
		}
		if h.entry(2).Report != 1 || h.entry(1).Report != 2 || len(h.state.Reports) != 2 {
			t.Fatalf("entries %+v, reports %+v", h.state.Entries, h.state.Reports)
		}
	})

	t.Run("the next report after an answer has a higher number", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(RebuildAnswer{Report: 1})
		seg := h.build("U2")
		h.apply(CheckStartDone{Key: find[StartCheck](t, h.round()).Key(), Request: "cr3"})
		find[ReadConclusion](t, h.round())
		if r := onlyReport[AuthorNeeded](t, failAt(h, seg, "a.go")); r.Number != 2 || h.entry(1).Report != 2 {
			t.Fatalf("report %+v, entry %+v", r, h.entry(1))
		}
	})
}
