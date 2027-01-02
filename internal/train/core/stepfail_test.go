package core

import (
	"reflect"
	"testing"
)

func failState(limit int) State {
	s := baseState()
	s.Params.MaxStepFailures = limit
	return s
}

// stepOf runs the build of the queue head, replaying to "U1", until the action of step is in flight, and returns
// that action.
func stepOf(h *harness, step BuildStep) Action {
	h.t.Helper()
	var a Action = only[Fetch](h.t, h.round())
	for current := StepFetch; current != step; {
		switch current {
		case StepFetch:
			h.fetched(a.Key())
			a, current = only[Replay](h.t, h.round()), StepReplay
		case StepReplay:
			h.apply(ReplayDone{Key: a.Key(), Tip: "U1"})
			a, current = only[RunBasicCheck](h.t, h.round()), StepBasicCheck
		default:
			h.apply(BasicCheckDone{Key: a.Key()})
			a, current = only[Push](h.t, h.round()), StepPush
		}
	}
	return a
}

func wantEvents(t *testing.T, d Decision, want ...Event) {
	t.Helper()
	if !reflect.DeepEqual(d.Events, want) {
		t.Fatalf("events %+v, want %+v", d.Events, want)
	}
}

func wantFailures(t *testing.T, e BoardingEntry, count int, pending bool, status EntryStatus) {
	t.Helper()
	if e.StepFailures != count || e.RestorePending != pending || e.Status != status {
		t.Fatalf("entry %+v: want %d failures, restore pending %v, %s", e, count, pending, status)
	}
}

// TestBuildOutcomeTable checks the builds whose step ends without a result or leaves the build location elsewhere:
// the redo, the restore and rebuild, the failure count and the report at its limit.
func TestBuildOutcomeTable(t *testing.T) {
	for _, step := range []BuildStep{StepFetch, StepPush} {
		t.Run("a failed "+string(step)+" is done again as it was, uncounted", func(t *testing.T) {
			h := newHarness(t, failState(1))
			h.apply(submit("U"))
			a := stepOf(h, step)
			for range 2 {
				quiet(t, h.apply(StepFailed{Key: a.Key()}))
				if e := h.entry(1); !e.Build.Redo || e.Build.StepKey != "" {
					t.Fatalf("build %+v", e.Build)
				}
				wantFailures(t, h.entry(1), 0, false, EntryBuilding)
				if d := h.round(); len(d.Actions) != 1 || !reflect.DeepEqual(d.Actions[0], a) {
					t.Fatalf("actions %+v, want %+v again", d.Actions, a)
				}
			}
			if h.entry(1).Build.Redo {
				t.Fatalf("build %+v", h.entry(1).Build)
			}
			if step == StepFetch {
				finishBuild(h, a.(Fetch), "U1")
			} else {
				h.apply(PushDone{Key: a.Key(), Branch: a.(Push).Branch})
				h.round()
			}
			wantEntry(t, h.entry(1), EntryOnTrain, 1)
		})
	}

	for _, step := range []BuildStep{StepReplay, StepBasicCheck} {
		t.Run("a lost "+string(step)+" restores the location, then builds again from the fetch", func(t *testing.T) {
			h := newHarness(t, failState(3))
			h.apply(submit("U"))
			a := stepOf(h, step)
			h.state.Branch.RecordedTip = "T1"
			d := h.apply(StepFailed{Key: a.Key()})
			r := only[Restore](t, d)
			if r.Key() != "restore/1/2" || r.Location != "loc-U" || len(d.Events) != 0 {
				t.Fatalf("decision %+v", d)
			}
			wantFailures(t, h.entry(1), 1, true, EntryBuilding)
			if b := h.entry(1).Build; b.Segment != 2 || b.Base != "T1" || b.Step != StepFetch || !b.Redo {
				t.Fatalf("build %+v, want a new build at the fetch, to be issued as it is", b)
			}
			quiet(t, h.round())
			quiet(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}))
			wantFailures(t, h.entry(1), 1, false, EntryBuilding)
			fetch := only[Fetch](t, h.round())
			if fetch.Key() != "fetch/1/2" {
				t.Fatalf("fetch %+v", fetch)
			}
			finishBuild(h, fetch, "T1+U")
			wantFailures(t, h.entry(1), 0, false, EntryOnTrain)
			if g := h.segment(2); g.Base != "T1" {
				t.Fatalf("segment %+v", g)
			}
		})
	}

	t.Run("a step never confirmed started is not counted", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key(), NeverStarted: true}))
		wantFailures(t, h.entry(1), 0, true, EntryBuilding)
		quiet(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}))
		only[Fetch](t, h.round())
	})

	t.Run("the limit is reported after the restore; a step's success does not reset the count", func(t *testing.T) {
		h := newHarness(t, failState(2))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepBasicCheck).Key()}))
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		check := stepOf(h, StepBasicCheck)
		wantFailures(t, h.entry(1), 1, false, EntryBuilding)
		d := h.apply(StepFailed{Key: check.Key()})
		r = only[Restore](t, d)
		if len(d.Events) != 0 || r.Key() != "restore/1/2" || h.entry(1).Build.Segment != 2 {
			t.Fatalf("decision %+v, build %+v", d, h.entry(1).Build)
		}
		d = h.apply(RestoreDone{Key: r.Key(), Restored: true})
		wantEvents(t, d, JudgementNeeded{ReportDetail{
			Unit: "U", Approval: "ap-U", Number: 1, Reason: ReasonStepsKeepFailing, Evidence: Evidence{Base: "T0"},
		}})
		wantFailures(t, h.entry(1), 0, false, EntryAwaitingAnswer)
		if e := h.entry(1); e.Build != nil || e.Report != 1 {
			t.Fatalf("entry %+v", e)
		}
		h.apply(RebuildAnswer{Report: 1})
		if fetch := only[Fetch](t, h.round()); fetch.Key() != "fetch/1/3" {
			t.Fatalf("fetch %+v", fetch)
		}
	})

	t.Run("a failed restore where the build goes on counts and is tried again; at the limit the report notes it", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key()}))
		for _, in := range []Input{
			RestoreDone{Key: r.Key(), Restored: false},
			StepFailed{Key: r.Key(), NeverStarted: true},
		} {
			d := h.apply(in)
			if again := only[Restore](t, d); again != r || len(d.Events) != 0 {
				t.Fatalf("%T: decision %+v", in, d)
			}
			wantFailures(t, h.entry(1), 2, true, EntryBuilding)
		}
		d := h.apply(StepFailed{Key: r.Key()})
		wantEvents(t, d, JudgementNeeded{ReportDetail{
			Unit: "U", Approval: "ap-U", Number: 1, Reason: ReasonStepsKeepFailing,
			Evidence: Evidence{Base: "T0", NotRestored: true},
		}})
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		wantFailures(t, h.entry(1), 0, true, EntryAwaitingAnswer)

		h.apply(RebuildAnswer{Report: 1})
		r = only[Restore](t, h.round())
		if b := h.entry(1).Build; r.Key() != "restore/1/3" || b.Step != StepFetch || !b.Redo {
			t.Fatalf("restore %+v, build %+v, want a new build at the fetch, to be issued as it is", r, b)
		}
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		if fetch := only[Fetch](t, h.round()); fetch.Key() != "fetch/1/3" {
			t.Fatalf("fetch %+v", fetch)
		}
	})

	t.Run("a report for another reason also starts the next build from zero", func(t *testing.T) {
		h := newHarness(t, failState(2))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key()}))
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		h.apply(ReplayConflict{Key: stepOf(h, StepReplay).Key(), Files: []string{"a.go"}})
		h.apply(RebuildAnswer{Report: 1})
		r = only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key()}))
		wantFailures(t, h.entry(1), 1, true, EntryBuilding)
		quiet(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}))
	})

	t.Run("a basic check that did not switch the location back is restored before the push", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(BasicCheckDone{Key: stepOf(h, StepBasicCheck).Key(), NotSwitchedBack: true}))
		if r.Key() != "restore/1/1" {
			t.Fatalf("restore %+v", r)
		}
		wantFailures(t, h.entry(1), 0, true, EntryBuilding)
		quiet(t, h.round())
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		if push := only[Push](t, h.round()); push.Branch != "train/1" || push.Tip != "U1" {
			t.Fatalf("push %+v", push)
		}
	})

	t.Run("results the state no longer waits for change nothing", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		r := only[Restore](t, h.apply(StepFailed{Key: replay.Key()}))
		stale := func(ins ...Input) {
			t.Helper()
			for _, in := range ins {
				before := h.state.Clone()
				if d := h.apply(in); !reflect.DeepEqual(d.State, before) || len(d.Events)+len(d.Actions) != 0 {
					t.Fatalf("%T%+v changed something: %+v", in, in, d)
				}
			}
		}
		stale(
			StepFailed{Key: replay.Key()}, ReplayDone{Key: replay.Key(), Tip: "X"},
			BasicCheckDone{Key: replay.Key(), NotSwitchedBack: true}, RestoreDone{Key: "restore/1/1", Restored: true},
		)
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		fetch := only[Fetch](t, h.round())
		stale(RestoreDone{Key: r.Key()}, RestoreDone{Key: fetch.Key(), Restored: true}, StepFailed{Key: r.Key()})
	})
}

// TestBuildLocationOwnership checks that the build location is restored before every hand-over, also while held,
// and that a failed restore, fetch or push hands it over all the same.
func TestBuildLocationOwnership(t *testing.T) {
	hold := Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold}
	alight := Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight}
	notRestored := func(y Yielded) Yielded { y.NotRestored = true; return y }

	t.Run("restored while held, then the hold's yield; the release builds again", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		h.apply(Hold{Unit: "U"})
		d := h.apply(StepFailed{Key: replay.Key()})
		r := only[Restore](t, d)
		wantEvents(t, d)
		h.wantReply(Release{Unit: "U"}, Reply{Err: ErrLocationNotYielded})
		wantEvents(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}), hold)
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		if fetch := only[Fetch](t, h.round()); fetch.Key() != "fetch/1/2" {
			t.Fatalf("fetch %+v", fetch)
		}
	})

	t.Run("a failed restore while held yields with the note; the location is restored before the next step", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		h.apply(Hold{Unit: "U"})
		r := only[Restore](t, h.apply(StepFailed{Key: replay.Key()}))
		d := h.apply(RestoreDone{Key: r.Key(), Restored: false})
		wantEvents(t, d, notRestored(hold))
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		wantFailures(t, h.entry(1), 1, true, EntryBuilding)
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		wantEvents(t, h.apply(Hold{Unit: "U"}), notRestored(hold))
		h.apply(Release{Unit: "U"})
		if again := only[Restore](t, h.round()); again != r {
			t.Fatalf("restore %+v, want %+v", again, r)
		}
		h.apply(RestoreDone{Key: r.Key(), Restored: true})
		only[Fetch](t, h.round())
	})

	t.Run("the alight's yield waits for the restore; meanwhile nothing builds and a submit is rejected", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		h.apply(submit("V"))
		check := stepOf(h, StepBasicCheck)
		wantEvents(t, h.apply(Alight{Unit: "U"}))
		d := h.apply(StepFailed{Key: check.Key()})
		r := only[Restore](t, d)
		wantEvents(t, d)
		wantFailures(t, h.entry(1), 0, true, EntryAlighted)
		quiet(t, h.round())
		h.wantReply(submit("U"), Reply{Err: ErrLocationNotYielded})
		d = h.apply(RestoreDone{Key: r.Key(), Restored: true})
		wantEvents(t, d, alight)
		if len(d.Actions) != 0 || h.entry(1).Build != nil {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(1))
		}
		h.wantReply(submit("U"), Reply{Sequence: 3})
		if fetch := find[Fetch](t, h.round()); fetch.Location != "loc-V" {
			t.Fatalf("fetch %+v", fetch)
		}
	})

	t.Run("a failed restore at an alight yields with the note", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		h.apply(Alight{Unit: "U"})
		r := only[Restore](t, h.apply(StepFailed{Key: replay.Key()}))
		d := h.apply(RestoreDone{Key: r.Key(), Restored: false})
		wantEvents(t, d, notRestored(alight))
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		wantFailures(t, h.entry(1), 0, false, EntryAlighted)
	})

	t.Run("the report at the limit waits for the restore, also while held", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		h.apply(Hold{Unit: "U"})
		d := h.apply(StepFailed{Key: replay.Key()})
		r := only[Restore](t, d)
		wantEvents(t, d)
		wantEvents(t, h.apply(RestoreDone{Key: r.Key(), Restored: true}),
			JudgementNeeded{ReportDetail{
				Unit: "U", Approval: "ap-U", Number: 1, Reason: ReasonStepsKeepFailing, Evidence: Evidence{Base: "T0"},
			}},
			hold,
		)
		if e := h.entry(1); e.Status != EntryAwaitingAnswer || !e.Held || e.HoldYieldPending {
			t.Fatalf("entry %+v", e)
		}
	})

	t.Run("an alight during the restore at the limit ends with the alight's yield, not a report", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key()}))
		h.apply(Alight{Unit: "U"})
		d := h.apply(RestoreDone{Key: r.Key(), Restored: true})
		wantEvents(t, d, alight)
		if len(d.Actions) != 0 || len(h.state.Reports) != 0 {
			t.Fatalf("decision %+v, reports %+v", d, h.state.Reports)
		}
	})

	t.Run("a failed push while held is not done again; the release does it when the base is unchanged", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		push := stepOf(h, StepPush)
		h.apply(Hold{Unit: "U"})
		d := h.apply(StepFailed{Key: push.Key()})
		wantEvents(t, d, hold)
		if len(d.Actions) != 0 {
			t.Fatalf("actions %+v", d.Actions)
		}
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		if d := h.round(); len(d.Actions) != 1 || !reflect.DeepEqual(d.Actions[0], push) {
			t.Fatalf("actions %+v, want %+v", d.Actions, push)
		}
	})

	t.Run("a failed fetch while held, base changed at the release: the build starts over", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		fetch := stepOf(h, StepFetch)
		h.apply(Hold{Unit: "U"})
		wantEvents(t, h.apply(StepFailed{Key: fetch.Key()}), hold)
		h.state.Branch.RecordedTip = "T1"
		h.apply(Release{Unit: "U"})
		if again := only[Fetch](t, h.round()); again.Key() != "fetch/1/2" || h.entry(1).Build.Base != "T1" {
			t.Fatalf("fetch %+v, build %+v", again, h.entry(1).Build)
		}
	})

	t.Run("a failed push while alighted is not done again; the alight's yield follows", func(t *testing.T) {
		h := newHarness(t, failState(1))
		h.apply(submit("U"))
		push := stepOf(h, StepPush)
		h.apply(Alight{Unit: "U"})
		d := h.apply(StepFailed{Key: push.Key()})
		wantEvents(t, d, alight)
		if len(d.Actions) != 0 || h.entry(1).Build != nil {
			t.Fatalf("decision %+v, entry %+v", d, h.entry(1))
		}
	})
}
