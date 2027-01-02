package core

import (
	"fmt"
	"reflect"
	"testing"
)

var (
	codeFailure  = CheckFailure{Check: "ci", Test: "TestX", Link: "https://example.test/log", Class: FailureTestOrCode}
	infraFailure = CheckFailure{Check: "ci", Link: "https://example.test/log", Class: FailureTimeout}
)

// concluded is the result of the observation in flight in h that finds the target branch at the recorded tip and
// reads the recorded tip's checks as passed, failed with failures, or not yet concluded.
func concluded(h *harness, passed bool, failures ...CheckFailure) TipReadDone {
	tip := h.state.Branch.RecordedTip
	in := readResult(h, tip, []CommitRef{tip})
	in.TipPassed, in.TipFailures = passed, failures
	return in
}

// wantBroken fails unless the target branch of h is broken at commit with the failed checks named.
func wantBroken(t *testing.T, h *harness, commit CommitRef, checks ...string) {
	t.Helper()
	b := h.state.Branch
	if !b.Broken || b.FailingCommit != commit || !reflect.DeepEqual(b.TipFailedChecks, checks) {
		t.Fatalf("branch %+v, want broken at %s with failed checks %v", b, commit, checks)
	}
}

// TestTargetBreakage covers "目标分支故障": the retries of failures of infrastructure alone, new and continued
// breakages, the same commit failing again, recovery on a rerun and on a new tip, a conclusion for a commit that is
// no longer the recorded tip, and what stops and what goes on during a breakage.
func TestTargetBreakage(t *testing.T) {
	t.Run("failures of infrastructure alone are retried up to the limit, then break the branch", func(t *testing.T) {
		s := baseState()
		s.Params.MaxCheckRetries = 2
		h := newHarness(t, s)
		for n := 1; n <= 2; n++ {
			d := h.apply(concluded(h, false, infraFailure))
			r := find[RetryTipCheck](t, d)
			if r.Key() != ActionKey(fmt.Sprintf("retry-tip/main/T0/%d", n)) || r.Target != "main" || r.Tip != "T0" ||
				len(d.Events) != 0 || h.state.Branch.Broken || h.state.Branch.TipRetries != n {
				t.Fatalf("retry %d: decision %+v, branch %+v", n, d, h.state.Branch)
			}
		}
		d := h.apply(concluded(h, false, infraFailure))
		wantEvents(t, d, TargetBroken{Failures: []CheckFailure{infraFailure}, FailedCommit: "T0"})
		if len(find0[RetryTipCheck](d)) != 0 {
			t.Fatalf("a retry at the limit: %+v", d.Actions)
		}
		wantBroken(t, h, "T0", "ci")
	})
	for _, c := range []struct {
		name     string
		failures []CheckFailure
	}{
		{"a failure in the tests or code", []CheckFailure{codeFailure}},
		{"a failure of no class", []CheckFailure{{Check: "lint"}}},
		{"failures of infrastructure and code together", []CheckFailure{infraFailure, {Check: "lint", Class: FailureTestOrCode}}},
	} {
		t.Run(c.name+" breaks the branch at once", func(t *testing.T) {
			s := baseState()
			s.Params.MaxCheckRetries = 2
			h := newHarness(t, s)
			d := h.apply(concluded(h, false, c.failures...))
			wantEvents(t, d, TargetBroken{Failures: c.failures, FailedCommit: "T0"})
			var checks []string
			for _, f := range c.failures {
				checks = append(checks, f.Check)
			}
			wantBroken(t, h, "T0", checks...)
		})
	}
	t.Run("the retries count per tip", func(t *testing.T) {
		h, ff := passedHead(t)
		h.state.Params.MaxCheckRetries = 1
		find[RetryTipCheck](t, h.apply(concluded(h, false, infraFailure)))
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		if b := h.state.Branch; b.TipRetries != 0 || b.TipFailedChecks != nil {
			t.Fatalf("branch after the tip moved %+v", b)
		}
		d := h.apply(concluded(h, false, infraFailure))
		if r := find[RetryTipCheck](t, d); r.Tip != "U1" || len(d.Events) != 0 || h.state.Branch.Broken {
			t.Fatalf("decision %+v", d)
		}
	})
	t.Run("new and continued breakages, the same commit again and recovery on a new tip", func(t *testing.T) {
		h, ff := passedHead(t)
		h.state.Branch.LastPassingCommit, h.state.Branch.LandedSincePass = "P0", []UnitRef{"W"}
		d := h.apply(concluded(h, false, codeFailure))
		wantEvents(t, d, TargetBroken{
			Failures: []CheckFailure{codeFailure}, FailedCommit: "T0", LastPassed: "P0", LandedSince: []UnitRef{"W"},
		})
		wantBroken(t, h, "T0", "ci")

		// The landing intent from before the breakage finishes.
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardSucceeded})
		wantEntry(t, h.entry(1), EntryLanded, 1)
		if b := h.state.Branch; b.FailingCommit != "T0" || b.TipFailedChecks != nil || b.LandedWhileBroken != 1 ||
			!reflect.DeepEqual(b.LandedSincePass, []UnitRef{"W", "U"}) {
			t.Fatalf("branch after the landing %+v", b)
		}
		failure := CheckFailure{Check: "e2e", Class: FailureTestOrCode}
		d = h.apply(concluded(h, false, failure))
		wantEvents(t, d, TargetBroken{
			Failures: []CheckFailure{failure}, FailedCommit: "U1", LastPassed: "P0", LandedSince: []UnitRef{"W", "U"},
			Continued: true,
		})
		wantBroken(t, h, "U1", "e2e")

		before := h.state.Clone()
		if d = h.apply(concluded(h, false, failure)); len(d.Events) != 0 || !reflect.DeepEqual(h.state, before) {
			t.Fatalf("the same commit failing again: decision %+v", d)
		}
		d = h.apply(concluded(h, true))
		wantEvents(t, d, TargetRecovered{PassedCommit: "U1", LandedDuring: []UnitRef{"U"}})
		want := before.Branch
		want.Broken, want.FailingCommit, want.LastPassingCommit, want.TipFailedChecks = false, "", "U1", nil
		want.LandedSincePass, want.LandedWhileBroken = nil, 0
		if !reflect.DeepEqual(h.state.Branch, want) {
			t.Fatalf("branch after recovery %+v, want %+v", h.state.Branch, want)
		}
	})
	t.Run("recovery on a rerun of the failing commit, a pending conclusion keeping the breakage", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(concluded(h, false, codeFailure))
		before := h.state.Clone()
		if d := h.apply(concluded(h, false)); len(d.Events) != 0 || only[ReadTip](t, d).ChecksOf != "T0" ||
			!reflect.DeepEqual(h.state, before) {
			t.Fatalf("a pending conclusion: decision %+v", d)
		}
		wantEvents(t, h.apply(concluded(h, true)), TargetRecovered{PassedCommit: "T0"})
		if b := h.state.Branch; b.Broken || b.LastPassingCommit != "T0" {
			t.Fatalf("branch %+v", b)
		}
	})
	t.Run("a conclusion for a commit that is no longer the recorded tip is ignored", func(t *testing.T) {
		h, ff := passedHead(t)
		h.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardUnknown})
		in := readResult(h, "U1", []CommitRef{"U1", "T0"})
		in.TipFailures = []CheckFailure{codeFailure}
		d := h.apply(in)
		wantEvents(t, d, Landed{Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", CheckRequest: "cr1"})
		if b := h.state.Branch; b.Broken || b.TipFailedChecks != nil || b.RecordedTip != "U1" {
			t.Fatalf("branch %+v", b)
		}
	})
	t.Run("a building entry queues again once its step ends, a held one too", func(t *testing.T) {
		for _, held := range []bool{false, true} {
			h := newHarness(t, baseState())
			h.apply(submit("U"))
			fetch := only[Fetch](t, h.round())
			if held {
				h.apply(Hold{Unit: "U"})
			}
			h.apply(concluded(h, false, codeFailure))
			if d := h.round(); len(d.Actions)+len(d.Events) != 0 || h.entry(1).Status != EntryBuilding {
				t.Fatalf("held %t: round during the step %+v", held, d)
			}
			h.fetched(fetch.Key())
			if d := h.round(); len(d.Actions)+len(d.Events) != 0 {
				t.Fatalf("held %t: round after the step %+v", held, d)
			}
			if e := h.entry(1); e.Status != EntryQueued || e.Build != nil || e.Held != held {
				t.Fatalf("held %t: entry %+v", held, e)
			}
			if d := h.round(); len(d.Actions)+len(d.Events) != 0 {
				t.Fatalf("held %t: a build started during the breakage %+v", held, d)
			}
		}
	})
	t.Run("a step that yields a report still reports", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		h.apply(concluded(h, false, codeFailure))
		d := h.apply(ReplayConflict{Key: replay.Key(), Commits: []CommitRef{"U-head"}, Files: []string{"a.go"}})
		if len(d.Events) != 1 || h.entry(1).Status != EntryAwaitingAnswer {
			t.Fatalf("decision %+v", d)
		}
		if _, ok := d.Events[0].(AuthorNeeded); !ok {
			t.Fatalf("event %+v", d.Events[0])
		}
	})
	t.Run("no check starts and no landing starts for a regular segment until recovery", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(concluded(h, false, codeFailure))
		if d := h.round(); len(d.Actions) != 0 {
			t.Fatalf("round during the breakage %+v", d)
		}
		h.apply(concluded(h, true))
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		h.apply(concluded(h, false, codeFailure))
		if d := h.round(); len(d.Actions) != 0 || h.segment(1).Status != SegmentPassed {
			t.Fatalf("round during the breakage %+v", d)
		}
		h.apply(concluded(h, true))
		if ff := only[FastForward](t, h.round()); ff.From != "T0" || ff.To != "U1" {
			t.Fatalf("fast-forward %+v", ff)
		}
	})
}
