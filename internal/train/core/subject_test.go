package core

import (
	"slices"
	"strings"
	"testing"
)

type subject struct {
	entry   SequenceNumber
	segment SegmentID
}

// targetKeyForms are the key forms of the actions this test checks that concern the target branch alone, its
// observation, a retry of its tip's checks and a page of its rollback walk: wherever they are emitted, they concern
// no boarding entry and no segment.
var targetKeyForms = []string{"tip", "retry-tip", "page"}

// subjectWalk drives a harness and checks that ActionSubject gives want for every action a call emits, or the zero
// subject for one of targetKeyForms, on the state before the call, noting the key form of each action it checks.
type subjectWalk struct {
	*harness
	want     subject
	checked  map[string]bool
	replayed CommitRef
}

func (w *subjectWalk) step(call func() Decision) Decision {
	w.t.Helper()
	before := w.state.Clone()
	d := call()
	for _, a := range d.Actions {
		form, _, _ := strings.Cut(string(a.Key()), "/")
		want := w.want
		if slices.Contains(targetKeyForms, form) {
			want = subject{}
		}
		entry, segment := ActionSubject(before, a)
		if got := (subject{entry, segment}); got != want {
			w.t.Errorf("ActionSubject(%T %q) = %+v, want %+v", a, a.Key(), got, want)
		}
		w.checked[form] = true
	}
	return d
}

func (w *subjectWalk) apply(in Input) Decision {
	w.t.Helper()
	return w.step(func() Decision { return w.harness.apply(in) })
}

func (w *subjectWalk) round() Decision {
	w.t.Helper()
	return w.step(w.harness.round)
}

// fetched answers the fetch under key with the recorded tip.
func (w *subjectWalk) fetched(key ActionKey) Decision {
	w.t.Helper()
	return w.apply(FetchDone{Key: key, Tip: w.state.Branch.RecordedTip})
}

// TestActionSubjectCoversKeyForms checks that ActionSubject names the boarding entry and segment of an action of
// every form of ActionKeyForms, each emitted by Apply or Round: an action of a build concerns its entry and the
// segment the build was given, a preparation to yield concerns the priority entry and no segment, an action on the
// target branch alone concerns neither, and a cleanup of a check request the state does not hold concerns none.
func TestActionSubjectCoversKeyForms(t *testing.T) {
	checked := map[string]bool{}
	start := func(t *testing.T) *subjectWalk {
		s := baseState()
		s.NextSequence, s.NextSegment = 4, 7
		s.Params.BuildCredentials = []string{"NPM_TOKEN"}
		s.Params.MaxCheckRetries, s.Params.MaxStepFailures = 1, 3
		w := &subjectWalk{harness: newHarness(t, s), want: subject{4, 7}, checked: checked, replayed: "U1"}
		w.apply(submit("U"))
		return w
	}
	// atBasicCheck runs the build of U up to its basic check on the tip.
	atBasicCheck := func(w *subjectWalk) RunBasicCheck {
		w.fetched(only[Fetch](w.t, w.round()).Key())
		w.apply(ReplayDone{Key: only[Replay](w.t, w.round()).Key(), Tip: w.replayed, ChangedFiles: []string{"a.go"}})
		w.apply(CredentialsPresent{Key: only[CheckCredentials](w.t, w.round()).Key()})
		return only[RunBasicCheck](w.t, w.round())
	}
	// pushed runs the build of U up to its push.
	pushed := func(w *subjectWalk) {
		w.apply(BasicCheckDone{Key: atBasicCheck(w).Key()})
		push := only[Push](w.t, w.round())
		w.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	}
	// checking puts U's segment on the train and starts its check, returning the read of its conclusion.
	checking := func(w *subjectWalk) ReadConclusion {
		pushed(w)
		w.round()
		w.apply(CheckStartDone{Key: only[StartCheck](w.t, w.round()).Key(), Request: "cr1"})
		return only[ReadConclusion](w.t, w.round())
	}

	// U's replay gives commit "7", a name that also reads as the identifier of U's segment: the tip read issued
	// against it concerns no segment all the same.
	t.Run("landing with an unknown outcome", func(t *testing.T) {
		w := start(t)
		w.replayed = "7"
		w.apply(CheckConcluded{Key: checking(w).Key(), Conclusion: ConclusionPassed})
		ff := only[FastForward](t, w.round())
		// The observation of the target branch in flight since the start learns the outcome, so the unknown outcome
		// issues no read and only marks the landing intent unknown.
		if d := w.apply(FastForwardDone{Key: ff.Key(), Outcome: FastForwardUnknown}); len(d.Actions) != 0 ||
			w.state.Branch.TipRead != observeKey("main", "T0") || w.segment(7).Landing != ff.Key() || !w.segment(7).LandingUnknown {
			t.Fatalf("decision %+v, observation in flight %q, segment %+v", d, w.state.Branch.TipRead, w.segment(7))
		}
		// The observation finds the target branch at the segment's tip, which settles the landing as a success: the
		// segment lands, its check request and branch are cleaned up, and the answered observation is replaced by one
		// issued against the new recorded tip.
		d := w.apply(TipReadDone{Key: observeKey("main", "T0"), Tip: "7", Exists: true})
		wantEvents(t, d, Landed{Unit: "U", Approval: "ap-U", Segment: 7, Base: "T0", Tip: "7", CheckRequest: "cr1"})
		if c := find[Cleanup](t, d); len(d.Actions) != 2 || c.CheckRequest != "cr1" || c.Branch != w.segment(7).Branch {
			t.Fatalf("actions %+v, want the cleanup of the segment and a tip read", d.Actions)
		}
		if r := find[ReadTip](t, d); r.Key() != observeKey("main", "7") || w.state.Branch.TipRead != r.Key() ||
			w.state.Branch.RecordedTip != "7" || w.entry(4).Status != EntryLanded {
			t.Fatalf("tip read %+v, state %+v", r, w.state)
		}
	})
	t.Run("alight while checking", func(t *testing.T) {
		w := start(t)
		pushed(w)
		w.round()
		w.apply(CheckStartDone{Key: only[StartCheck](t, w.round()).Key(), Request: "cr1"})
		if d := w.apply(Alight{Unit: "U"}); len(d.Actions) != 2 {
			t.Fatalf("actions %+v, want a cancel and a cleanup", d.Actions)
		}
	})
	t.Run("alight after the push", func(t *testing.T) {
		w := start(t)
		pushed(w)
		only[Cleanup](t, w.apply(Alight{Unit: "U"}))
	})
	t.Run("check request the state does not hold", func(t *testing.T) {
		w := start(t)
		pushed(w)
		w.round()
		started := only[StartCheck](t, w.round())
		only[Cleanup](t, w.apply(Alight{Unit: "U"}))
		w.want = subject{}
		only[Cleanup](t, w.apply(CheckStartDone{Key: started.Key(), Request: "cr9"}))
	})
	t.Run("retry after an infrastructure failure", func(t *testing.T) {
		w := start(t)
		w.apply(timedOut(checking(w).Key()))
		only[RetryCheck](t, w.round())
	})
	t.Run("retry of the tip's checks after an infrastructure failure", func(t *testing.T) {
		w := start(t)
		find[RetryTipCheck](t, w.apply(TipReadDone{
			Key: observeKey("main", "T0"), Tip: "T0", Exists: true, TipFailures: []CheckFailure{{Check: "unit", Class: FailureTimeout}},
		}))
	})
	t.Run("page of the rollback walk", func(t *testing.T) {
		w := start(t)
		// The target branch moved to X1, which does not contain the recorded tip T0.
		find[CheckLandedPage](t, w.apply(TipReadDone{Key: observeKey("main", "T0"), Tip: "X1", Exists: true, Commits: []CommitOnBranch{{Commit: "T0"}}}))
	})
	t.Run("check on the base after a restore", func(t *testing.T) {
		w := start(t)
		check := atBasicCheck(w)
		restore := only[Restore](t, w.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL", NotSwitchedBack: true}))
		w.round()
		w.apply(RestoreDone{Key: restore.Key(), Restored: true})
		if base := only[RunBasicCheck](t, w.round()); !base.Base {
			t.Fatalf("check %+v, want the check on the base", base)
		}
	})
	t.Run("rebuild whose replay changed nothing", func(t *testing.T) {
		w := start(t)
		w.apply(CheckFailed{
			Key:      checking(w).Key(),
			Failures: []CheckFailure{{Check: "unit", Files: []string{"a.go"}}}, ChangedFiles: []string{"a.go"},
		})
		if len(w.state.Reports) != 1 {
			t.Fatalf("reports %+v, want one", w.state.Reports)
		}
		w.apply(RebuildAnswer{Report: w.state.Reports[0].Number})
		w.want = subject{4, 8}
		w.fetched(only[Fetch](t, w.round()).Key())
		only[CheckContains](t, w.apply(NoChange{Key: only[Replay](t, w.round()).Key()}))
	})
	t.Run("preparing to yield to a priority entry", func(t *testing.T) {
		w := start(t)
		pushed(w)
		w.round()
		w.apply(Hold{Unit: "U"})
		w.apply(submit("P", priority))
		w.want = subject{5, 0}
		if d := w.round(); len(d.Actions) != 2 {
			t.Fatalf("actions %+v, want a resume of the sandbox and a check of the credentials", d.Actions)
		}
	})

	forms := ActionKeyForms()
	for _, form := range forms {
		if !checked[form] {
			t.Errorf("no action of key form %q was checked; teach ActionSubject and this test", form)
		}
	}
	for form := range checked {
		if !slices.Contains(forms, form) {
			t.Errorf("an action of key form %q was emitted; list it in ActionKeyForms and teach ActionSubject", form)
		}
	}
}

// TestActionKeyFormsMatchExplorer checks that ActionKeyForms holds every key form the explorer knows, besides them
// only the forms of the actions no input answers, each once, and that it returns a new slice on each call.
func TestActionKeyFormsMatchExplorer(t *testing.T) {
	forms := ActionKeyForms()
	explored := slices.Concat(actionKeyForms, plainKeyForms, []string{"page"})
	unanswered := []string{"cancel", "cleanup", "retry-tip"}
	for _, form := range explored {
		if !slices.Contains(forms, form) {
			t.Errorf("ActionKeyForms lacks the explorer's key form %q", form)
		}
	}
	for _, form := range forms {
		if !slices.Contains(explored, form) && !slices.Contains(unanswered, form) {
			t.Errorf("ActionKeyForms holds %q, a form the explorer does not know and not one of an unanswered action", form)
		}
	}
	if distinct := slices.Compact(slices.Sorted(slices.Values(forms))); len(distinct) != len(forms) {
		t.Errorf("ActionKeyForms %q repeats a form", forms)
	}
	if len(forms) > 0 {
		forms[0] = "changed"
		if ActionKeyForms()[0] == "changed" {
			t.Error("ActionKeyForms returned the slice a caller changed")
		}
	}
}
