package core

import (
	"reflect"
	"testing"
)

// toBasicCheck runs the build of the queue head to its basic check on the tip, replaying to tip with the changed
// files, and returns that check.
func toBasicCheck(h *harness, tip CommitRef, changed ...string) RunBasicCheck {
	h.t.Helper()
	h.fetched(h.nextFetch().Key())
	h.apply(ReplayDone{Key: find[Replay](h.t, h.round()).Key(), Tip: tip, ChangedFiles: changed})
	return find[RunBasicCheck](h.t, h.round())
}

// failTip fails the basic check on the tip with output and returns the check on the base the next round emits.
func failTip(h *harness, check RunBasicCheck, output string) RunBasicCheck {
	h.t.Helper()
	quiet(h.t, h.apply(BasicCheckFailed{Key: check.Key(), Output: output}))
	return find[RunBasicCheck](h.t, h.round())
}

// TestBaseCheckBlamesChangedFiles checks the rows of the build table for a basic check that fails on the tip: the
// check on the base, the report to the author or the boarding with the failure summary, and the result on a base
// kept so that it is not run again.
func TestBaseCheckBlamesChangedFiles(t *testing.T) {
	const passes = "the basic check passes on the base"
	const names = "the basic check fails on the base too and its output names a file the segment changes"
	author := func(t *testing.T, d Decision, n ReportNumber, unit UnitRef, output string, changed []string, basis string) {
		t.Helper()
		wantEvents(t, d, AuthorNeeded{ReportDetail{
			Unit: unit, Approval: ApprovalRef("ap-" + unit), Number: n, Reason: ReasonBasicCheckFailed,
			Evidence: Evidence{Base: "T0", Output: output, ChangedFiles: changed, Basis: basis},
		}})
		// The round that ends the build with the report starts the next build, if there is one.
		if len(d.Actions) != len(find0[Fetch](d)) || len(d.Actions) > 1 {
			t.Fatalf("actions %+v", d.Actions)
		}
	}
	changed := []string{"a.go", "b.go"}

	t.Run("passes on the base, checked at the same location with the same command", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		base := failTip(h, toBasicCheck(h, "U1", changed...), "FAIL in a.go:3")
		want := RunBasicCheck{keyed: keyed{"base_check/1/1"}, Location: "loc-U", Tip: "T0", Command: "make check", Base: true}
		if !reflect.DeepEqual(base, want) {
			t.Fatalf("check on the base %+v, want %+v", base, want)
		}
		quiet(t, h.apply(BasicCheckDone{Key: base.Key()}))
		if want := []BaseCheck{{Base: "T0", Passed: true}}; !reflect.DeepEqual(h.state.BaseChecks, want) {
			t.Fatalf("base checks %+v", h.state.BaseChecks)
		}
		author(t, h.round(), 1, "U", "FAIL in a.go:3", changed, passes)
		if e := h.entry(1); e.Status != EntryAwaitingAnswer || e.Build != nil {
			t.Fatalf("entry %+v", e)
		}
	})

	t.Run("fails on the base, the output names a changed file", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		base := failTip(h, toBasicCheck(h, "U1", changed...), "FAIL in a.go:3")
		quiet(t, h.apply(BasicCheckFailed{Key: base.Key(), Output: "FAIL in c.go:9"}))
		if want := []BaseCheck{{Base: "T0"}}; !reflect.DeepEqual(h.state.BaseChecks, want) {
			t.Fatalf("base checks %+v", h.state.BaseChecks)
		}
		author(t, h.round(), 1, "U", "FAIL in a.go:3", changed, names)
	})

	t.Run("fails on the base, the output names none: boarded with the failure summary", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		base := failTip(h, toBasicCheck(h, "U1", changed...), "FAIL in c.go:9")
		quiet(t, h.apply(BasicCheckFailed{Key: base.Key(), Output: "FAIL in c.go:9"}))
		push := only[Push](t, h.round())
		if push.Tip != "U1" || push.Branch != "train/1" {
			t.Fatalf("push %+v", push)
		}
		h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
		wantEvents(t, h.round(), Boarded{
			Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", Branch: "train/1",
			BasicCheckFailure: "FAIL in c.go:9",
		})
		wantEntry(t, h.entry(1), EntryOnTrain, 1)
	})

	t.Run("the result on a base is not run again, also for the next entry on that base", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		base := failTip(h, toBasicCheck(h, "U1", changed...), "FAIL in a.go:3")
		h.apply(BasicCheckDone{Key: base.Key()})
		author(t, h.round(), 1, "U", "FAIL in a.go:3", changed, passes)

		check := toBasicCheck(h, "V1", "v.go")
		if e := h.entry(2); e.Build == nil || e.Build.Base != "T0" {
			t.Fatalf("V %+v", e)
		}
		quiet(t, h.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL"}))
		author(t, h.round(), 2, "V", "FAIL", []string{"v.go"}, passes)

		h.apply(RebuildAnswer{Report: 1})
		check = toBasicCheck(h, "U1", changed...)
		quiet(t, h.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL in a.go:3"}))
		author(t, h.round(), 3, "U", "FAIL in a.go:3", changed, passes)
		if len(h.state.BaseChecks) != 1 {
			t.Fatalf("base checks %+v", h.state.BaseChecks)
		}
	})

	t.Run("a location the failed check did not switch back is restored before the check on the base", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		check := toBasicCheck(h, "U1", changed...)
		r := only[Restore](t, h.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL", NotSwitchedBack: true}))
		quiet(t, h.round())
		before := h.state.Clone()
		if d := h.apply(BasicCheckDone{Key: r.Key()}); !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("a check result under the restore's key changed something: %+v", d)
		}
		quiet(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}))
		if base := only[RunBasicCheck](t, h.round()); !base.Base || base.Tip != "T0" {
			t.Fatalf("check %+v", base)
		}
	})

	t.Run("a lost check on the base counts as a failed step and builds again", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		base := failTip(h, toBasicCheck(h, "U1", changed...), "FAIL")
		r := only[Restore](t, h.apply(StepFailed{Key: base.Key()}))
		wantFailures(t, h.entry(1), 1, true, EntryBuilding)
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		only[Fetch](t, h.round())
		if b := h.entry(1).Build; b.Segment != 2 || b.BasicCheckOutput != "" || len(h.state.BaseChecks) != 0 {
			t.Fatalf("build %+v, base checks %+v", b, h.state.BaseChecks)
		}
	})
}

// TestBuildWithoutBasicCheck checks that a project without a basic-check command pushes right after the replay,
// with build credentials named or not.
func TestBuildWithoutBasicCheck(t *testing.T) {
	s := baseState()
	s.Params.BasicCheckCommand = ""
	s.Params.BuildCredentials = []string{"TOKEN"}
	h := newHarness(t, s)
	h.apply(submit("U"))
	h.fetched(only[Fetch](t, h.round()).Key())
	h.apply(ReplayDone{Key: only[Replay](t, h.round()).Key(), Tip: "U1", ChangedFiles: []string{"a.go"}})
	push := only[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	wantEvents(t, h.round(), Boarded{Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", Branch: "train/1"})
}

// TestContentOnBase checks a replay that finds the content already on the base: the judgement with the base and
// whether it holds segments not yet landed, the read of the entry's voided segments, and the landing of the entry
// whose voided segment is already on the target branch.
func TestContentOnBase(t *testing.T) {
	judgement := func(t *testing.T, d Decision, n ReportNumber, unit UnitRef, ev Evidence) {
		t.Helper()
		wantEvents(t, d, JudgementNeeded{ReportDetail{
			Unit: unit, Approval: ApprovalRef("ap-" + unit), Number: n, Reason: ReasonContentOnBase, Evidence: ev,
		}})
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
	}

	t.Run("without a voided segment, a judgement on a base with no segment not yet landed", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		before := h.state.Clone()
		if d := h.apply(ContainsChecked{}); !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
			t.Fatalf("a contains result without a key changed something: %+v", d)
		}
		judgement(t, h.apply(NoChange{Key: replay.Key()}), 1, "U", Evidence{Base: "T0"})
		if e := h.entry(1); e.Status != EntryAwaitingAnswer || e.Build != nil {
			t.Fatalf("entry %+v", e)
		}
		quiet(t, h.round())
	})

	t.Run("a base that holds a segment not yet landed", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.build("U1")
		h.fetched(h.nextFetch().Key())
		replay := find[Replay](t, h.round())
		judgement(t, h.apply(NoChange{Key: replay.Key()}), 1, "V", Evidence{Base: "U1", UnlandedInBase: true})
	})

	t.Run("a base whose segments all landed", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.land("U1")
		h.apply(submit("V"))
		h.fetched(only[Fetch](t, h.round()).Key())
		judgement(t, h.apply(NoChange{Key: only[Replay](t, h.round()).Key()}), 1, "V", Evidence{Base: "U1"})
	})

	t.Run("a voided segment pushed onto the target branch is not a segment not yet landed", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Alight{Unit: "U"})
		h.apply(readResult(h, "U1", []CommitRef{"T0"}))
		if g := h.segment(1); g.Status != SegmentVoided || h.state.Branch.RecordedTip != "U1" {
			t.Fatalf("segment %+v, recorded tip %q", g, h.state.Branch.RecordedTip)
		}
		h.apply(submit("V"))
		h.fetched(find[Fetch](t, h.round()).Key())
		judgement(t, h.apply(NoChange{Key: find[Replay](t, h.round()).Key()}), 1, "V", Evidence{Base: "U1"})
	})

	t.Run("an alighted entry's replay that changed nothing ends the alight only", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.fetched(only[Fetch](t, h.round()).Key())
		replay := only[Replay](t, h.round())
		quiet(t, h.apply(Alight{Unit: "U"}))
		wantEvents(t, h.apply(NoChange{Key: replay.Key()}), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight})
		if len(h.state.Reports) != 0 || h.entry(1).Status != EntryAlighted {
			t.Fatalf("reports %+v, entry %+v", h.state.Reports, h.entry(1))
		}
	})

	// voided leaves U with segment 1 (tip U1, request cr1) voided by an answer to rebuild and the read of whether U1
	// is on the target branch in flight.
	voided := func(t *testing.T) (*harness, CheckContains) {
		t.Helper()
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1", Link: "link1"})
		h.apply(CheckFailed{
			Key:      only[ReadConclusion](t, h.round()).Key(),
			Failures: []CheckFailure{{Check: "unit", Files: []string{"a.go"}}}, ChangedFiles: []string{"a.go"},
		})
		h.apply(RebuildAnswer{Report: 1})
		h.fetched(only[Fetch](t, h.round()).Key())
		d := h.apply(NoChange{Key: only[Replay](t, h.round()).Key()})
		read := only[CheckContains](t, d)
		if want := (CheckContains{keyed: keyed{"contains/1/2"}, Target: "main", Commits: []CommitRef{"U1"}}); !reflect.DeepEqual(read, want) {
			t.Fatalf("read %+v, want %+v", read, want)
		}
		if len(d.Events) != 0 || h.entry(1).Status != EntryBuilding {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(1))
		}
		quiet(t, h.round())
		return h, read
	}

	t.Run("a voided segment's tip on the target branch lands the entry", func(t *testing.T) {
		h, read := voided(t)
		d := h.apply(ContainsChecked{Key: read.Key(), On: []CommitRef{"U1"}, Tip: "T0"})
		wantEvents(t, d, Landed{
			Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", CheckRequest: "cr1", CheckRequestLink: "link1",
		})
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		if e := h.entry(1); e.Status != EntryLanded || e.Build != nil {
			t.Fatalf("entry %+v", e)
		}
		if g := h.segment(1); g.Status != SegmentLanded || g.VoidReason != "" || h.state.Branch.RecordedTip != "T0" {
			t.Fatalf("segment %+v, recorded tip %s", g, h.state.Branch.RecordedTip)
		}
		quiet(t, h.round())
	})

	t.Run("no voided segment on the target branch: a judgement", func(t *testing.T) {
		h, read := voided(t)
		judgement(t, h.apply(ContainsChecked{Key: read.Key()}), 2, "U", Evidence{Base: "T0"})
	})

	t.Run("a stale contains result changes nothing", func(t *testing.T) {
		h, read := voided(t)
		stale := func(in Input) {
			t.Helper()
			before := h.state.Clone()
			if d := h.apply(in); !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
				t.Fatalf("%+v changed something: %+v", in, d)
			}
		}
		stale(ContainsChecked{Key: "contains/9/9", On: []CommitRef{"U1"}})
		stale(ContainsChecked{On: []CommitRef{"U1"}})
		if d := h.apply(Alight{Unit: "U"}); len(yielded(d)) != 1 {
			t.Fatalf("alight %+v", d)
		}
		stale(ContainsChecked{Key: read.Key(), On: []CommitRef{"U1"}})
	})

	t.Run("held while the read runs: yielded at once, judged when the result comes", func(t *testing.T) {
		h, read := voided(t)
		wantEvents(t, h.apply(Hold{Unit: "U"}), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold})
		judgement(t, h.apply(ContainsChecked{Key: read.Key()}), 2, "U", Evidence{Base: "T0"})
	})

	t.Run("a voided segment's tip on a branch away from the recorded tip: queued, landed by the observation", func(t *testing.T) {
		h, read := voided(t)
		d := h.apply(ContainsChecked{Key: read.Key(), On: []CommitRef{"U1"}, Tip: "U1"})
		if l := landedEvents(d); len(l) != 0 {
			t.Fatalf("landed at a tip other than the recorded tip: %+v", l)
		}
		wantEntry(t, h.entry(1), EntryQueued, 1)
		if b := h.state.Branch; b.FetchedTip != "U1" || b.FetchedAgainst != "T0" || b.RecordedTip != "T0" || h.entry(1).Build != nil {
			t.Fatalf("branch %+v, entry %+v", b, h.entry(1))
		}
		wantEvents(t, h.apply(readResult(h, "U1", []CommitRef{"U1", "T0"})), Landed{
			Unit: "U", Approval: "ap-U", Segment: 1, Base: "T0", Tip: "U1", CheckRequest: "cr1", CheckRequestLink: "link1",
		})
	})

	t.Run("held while the read runs: landed and no longer held", func(t *testing.T) {
		h, read := voided(t)
		h.apply(Hold{Unit: "U"})
		h.apply(ContainsChecked{Key: read.Key(), On: []CommitRef{"U1"}, Tip: "T0"})
		if e := h.entry(1); e.Status != EntryLanded || e.Held || !e.HeldAt.IsZero() || !e.BlockingSince.IsZero() {
			t.Fatalf("entry %+v", e)
		}
	})
}

// TestFetchedTipMismatch checks a fetch that finds another tip than the recorded one for a build on the recorded tip:
// the entry queues and no build on the tip starts until the recorded tip changes; a build on a segment's tip is not
// compared.
func TestFetchedTipMismatch(t *testing.T) {
	t.Run("queues, and builds on the tip only after the recorded tip changes", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		quiet(t, h.apply(FetchDone{Key: only[Fetch](t, h.round()).Key(), Tip: "T9"}))
		if b := h.state.Branch; b.FetchedTip != "T9" || b.FetchedAgainst != "T0" {
			t.Fatalf("branch %+v", b)
		}
		for range 2 {
			quiet(t, h.round())
			wantEntry(t, h.entry(1), EntryQueued, 1)
			wantEntry(t, h.entry(2), EntryQueued, 2)
		}
		h.state.Branch.RecordedTip = "T9"
		fetch := only[Fetch](t, h.round())
		if e := h.entry(1); e.Status != EntryBuilding || e.Build.Base != "T9" {
			t.Fatalf("U %+v", e)
		}
		h.fetched(fetch.Key())
		if b := h.state.Branch; b.FetchedTip != "" || b.FetchedAgainst != "" {
			t.Fatalf("branch %+v", b)
		}
		if replay := only[Replay](t, h.round()); replay.Base != "T9" {
			t.Fatalf("replay %+v", replay)
		}
	})

	t.Run("a read of the target branch at the recorded tip clears it, and the build starts again", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		quiet(t, h.apply(FetchDone{Key: only[Fetch](t, h.round()).Key(), Tip: "T9"}))
		quiet(t, h.round())
		h.apply(readResult(h, "T0", []CommitRef{"T0"}))
		if b := h.state.Branch; b.FetchedTip != "" || b.FetchedAgainst != "" {
			t.Fatalf("branch %+v", b)
		}
		only[Fetch](t, h.round())
		if e := h.entry(1); e.Status != EntryBuilding || e.Build.Base != "T0" {
			t.Fatalf("U %+v", e)
		}
	})

	t.Run("a mismatch does not stop a build behind a segment on the train", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(submit("V"))
		h.state.Branch.FetchedTip, h.state.Branch.FetchedAgainst = "T9", "T0"
		find[Fetch](t, h.round())
		if e := h.entry(2); e.Status != EntryBuilding || e.Build.Base != "U1" || e.Build.CompareFetchedTip {
			t.Fatalf("V %+v", e)
		}
	})

	t.Run("a build on a segment's tip is not compared", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.build("U1")
		h.apply(FetchDone{Key: h.nextFetch().Key(), Tip: "T9"})
		if replay := find[Replay](t, h.round()); replay.Base != "U1" || h.state.Branch.FetchedTip != "" {
			t.Fatalf("replay %+v, branch %+v", replay, h.state.Branch)
		}
	})

	t.Run("a build on a segment that lands before the fetch result is not compared", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.apply(submit("V"))
		h.build("U1")
		fetch := h.nextFetch()
		d := h.round()
		h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr1"})
		h.apply(CheckConcluded{Key: only[ReadConclusion](t, h.round()).Key(), Conclusion: ConclusionPassed})
		h.apply(FastForwardDone{Key: only[FastForward](t, h.round()).Key(), Outcome: FastForwardSucceeded})
		if h.state.Branch.RecordedTip != "U1" || h.state.headSegment() != nil {
			t.Fatalf("U did not land: %+v", h.state.Branch)
		}
		h.apply(FetchDone{Key: fetch.Key(), Tip: "T0"})
		if replay := only[Replay](t, h.round()); replay.Base != "U1" || h.state.Branch.FetchedTip != "" {
			t.Fatalf("replay %+v, branch %+v", replay, h.state.Branch)
		}
	})

	t.Run("a held entry yields and queues", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		quiet(t, h.apply(Hold{Unit: "U"}))
		d := h.apply(FetchDone{Key: fetch.Key(), Tip: "T9"})
		wantEvents(t, d, Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold})
		if e := h.entry(1); e.Status != EntryQueued || !e.Held || e.Build != nil {
			t.Fatalf("entry %+v", e)
		}
	})

	t.Run("an alighted entry's fetch ends the alight without a comparison", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		quiet(t, h.apply(Alight{Unit: "U"}))
		d := h.apply(FetchDone{Key: fetch.Key(), Tip: "T9"})
		wantEvents(t, d, Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight})
		if e := h.entry(1); e.Status != EntryAlighted || e.Build != nil || h.state.Branch.FetchedTip != "" {
			t.Fatalf("entry %+v, branch %+v", e, h.state.Branch)
		}
	})

	t.Run("a held segment does not yield to a priority entry that could not start on the tip", func(t *testing.T) {
		s := baseState()
		s.Params.MaxSegments = 1
		h := newHarness(t, s)
		h.apply(submit("U"))
		h.build("U1")
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		h.state.Branch.FetchedTip, h.state.Branch.FetchedAgainst = "T9", "T0"
		if d := h.round(); len(voidedEvents(d)) != 0 || len(find0[Fetch](d)) != 0 || len(find0[ResumeSandbox](d)) != 0 {
			t.Fatalf("round %+v", d)
		}
		h.state.Branch.FetchedAgainst = "T8"
		h.apply(SandboxResumed{Key: only[ResumeSandbox](t, h.round()).Key()})
		if d := h.round(); len(voidedEvents(d)) != 1 || len(find0[Fetch](d)) != 1 {
			t.Fatalf("round %+v", d)
		}
	})
}

// TestRecordedTipChangedBeforeFetch checks the first build on a new target branch when the observation records the
// branch's tip before the build's fetch returns: the fetch finds the recorded tip, but the build's base is the empty
// tip recorded when it started, so the entry queues without a replay and builds again on the recorded tip.
func TestRecordedTipChangedBeforeFetch(t *testing.T) {
	s := baseState()
	s.Branch.RecordedTip, s.Branch.TipRead = "", ""
	h := newHarness(t, s)
	h.apply(submit("U"))
	d := h.round()
	find[ReadTip](t, d)
	fetch := find[Fetch](t, d)
	if e := h.entry(1); e.Status != EntryBuilding || e.Build.Base != "" {
		t.Fatalf("U %+v", e)
	}
	h.apply(readResult(h, "T0", nil))
	if b := h.state.Branch; b.RecordedTip != "T0" {
		t.Fatalf("branch %+v", b)
	}
	d = h.apply(FetchDone{Key: fetch.Key(), Tip: "T0"})
	if e := h.entry(1); e.Status != EntryQueued || e.Build != nil || len(find0[Replay](d)) != 0 {
		t.Fatalf("U %+v, decision %+v", e, d)
	}
	if b := h.state.Branch; b.FetchedTip != "" || b.FetchedAgainst != "" {
		t.Fatalf("branch %+v", b)
	}
	fetch = find[Fetch](t, h.round())
	if e := h.entry(1); e.Status != EntryBuilding || e.Build.Base != "T0" {
		t.Fatalf("U %+v", e)
	}
	h.fetched(fetch.Key())
	if replay := find[Replay](t, h.round()); replay.Base != "T0" {
		t.Fatalf("replay %+v", replay)
	}
}
