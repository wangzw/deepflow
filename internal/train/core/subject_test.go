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

// subjectWalk drives a harness and checks that ActionSubject gives want for every action a call emits, on the state
// before the call, noting the key form of each action it checks.
type subjectWalk struct {
	*harness
	want    subject
	checked map[string]bool
}

func (w *subjectWalk) step(call func() Decision) Decision {
	w.t.Helper()
	before := w.state.Clone()
	d := call()
	for _, a := range d.Actions {
		entry, segment := ActionSubject(before, a)
		if got := (subject{entry, segment}); got != w.want {
			w.t.Errorf("ActionSubject(%T %q) = %+v, want %+v", a, a.Key(), got, w.want)
		}
		form, _, _ := strings.Cut(string(a.Key()), "/")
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
// every key form the core waits for, and of cancel and cleanup, each emitted by Apply or Round: an action of a build
// concerns its entry and the segment the build was given, a preparation to yield concerns the priority entry and
// no segment, and a cleanup of a check request the state does not hold concerns none.
func TestActionSubjectCoversKeyForms(t *testing.T) {
	checked := map[string]bool{}
	start := func(t *testing.T) *subjectWalk {
		s := baseState()
		s.NextSequence, s.NextSegment = 4, 7
		s.Params.BuildCredentials = []string{"NPM_TOKEN"}
		s.Params.MaxCheckRetries, s.Params.MaxStepFailures = 1, 3
		w := &subjectWalk{harness: newHarness(t, s), want: subject{4, 7}, checked: checked}
		w.apply(submit("U"))
		return w
	}
	// atBasicCheck runs the build of U up to its basic check on the tip.
	atBasicCheck := func(w *subjectWalk) RunBasicCheck {
		w.fetched(only[Fetch](w.t, w.round()).Key())
		w.apply(ReplayDone{Key: only[Replay](w.t, w.round()).Key(), Tip: "U1", ChangedFiles: []string{"a.go"}})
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

	t.Run("landing with an unknown outcome", func(t *testing.T) {
		w := start(t)
		w.apply(CheckConcluded{Key: checking(w).Key(), Conclusion: ConclusionPassed})
		read := only[ReadTip](t, w.apply(FastForwardDone{Key: only[FastForward](t, w.round()).Key(), Outcome: FastForwardUnknown}))
		only[Cleanup](t, w.apply(TipReadDone{Key: read.Key(), Tip: "U1"}))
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

	forms := append(slices.Clone(actionKeyForms), "cancel", "cleanup")
	for _, form := range forms {
		if !checked[form] {
			t.Errorf("no action of key form %q was checked; teach ActionSubject and this test", form)
		}
	}
	for form := range checked {
		if !slices.Contains(forms, form) {
			t.Errorf("an action of key form %q was emitted; list it here and teach ActionSubject", form)
		}
	}
}
