package core

import (
	"slices"
	"strings"
	"testing"
)

// TestActionSubjectCoversKeyForms checks that ActionSubject names the boarding entry and segment of an action of
// every key form the core waits for, and of cancel and cleanup, each emitted by Apply or Round, and names none for
// a cleanup of a check request the state does not hold.
func TestActionSubjectCoversKeyForms(t *testing.T) {
	type subject struct {
		entry   SequenceNumber
		segment SegmentID
	}
	want := subject{4, 7}
	checked := map[string]bool{}
	start := func(t *testing.T) *harness {
		s := baseState()
		s.NextSequence, s.NextSegment = 4, 7
		h := newHarness(t, s)
		h.apply(submit("U"))
		return h
	}
	// step runs call on h and checks the subject of every action it emits.
	step := func(h *harness, call func() Decision, want subject) Decision {
		h.t.Helper()
		before := h.state.Clone()
		d := call()
		for _, a := range d.Actions {
			entry, segment := ActionSubject(before, a)
			if got := (subject{entry, segment}); got != want {
				h.t.Errorf("ActionSubject(%T %q) = %+v, want %+v", a, a.Key(), got, want)
			}
			form, _, _ := strings.Cut(string(a.Key()), "/")
			checked[form] = true
		}
		return d
	}
	apply := func(h *harness, in Input) Decision { return step(h, func() Decision { return h.apply(in) }, want) }
	round := func(h *harness) Decision { return step(h, h.round, want) }
	// pushed runs the build of U up to its push.
	pushed := func(h *harness) {
		apply(h, FetchDone{Key: only[Fetch](h.t, round(h)).Key()})
		apply(h, ReplayDone{Key: only[Replay](h.t, round(h)).Key(), Tip: "U1"})
		apply(h, BasicCheckDone{Key: only[RunBasicCheck](h.t, round(h)).Key()})
		push := only[Push](h.t, round(h))
		apply(h, PushDone{Key: push.Key(), Branch: push.Branch})
	}

	t.Run("landing with an unknown outcome", func(t *testing.T) {
		h := start(t)
		pushed(h)
		round(h)
		apply(h, CheckStartDone{Key: only[StartCheck](t, round(h)).Key(), Request: "cr1"})
		apply(h, CheckConcluded{Key: only[ReadConclusion](t, round(h)).Key(), Conclusion: ConclusionPassed})
		read := only[ReadTip](t, apply(h, FastForwardDone{Key: only[FastForward](t, round(h)).Key(), Outcome: FastForwardUnknown}))
		only[Cleanup](t, apply(h, TipReadDone{Key: read.Key(), Tip: "U1"}))
	})
	t.Run("alight while checking", func(t *testing.T) {
		h := start(t)
		pushed(h)
		round(h)
		apply(h, CheckStartDone{Key: only[StartCheck](t, round(h)).Key(), Request: "cr1"})
		if d := apply(h, Alight{Unit: "U"}); len(d.Actions) != 2 {
			t.Fatalf("actions %+v, want a cancel and a cleanup", d.Actions)
		}
	})
	t.Run("alight after the push", func(t *testing.T) {
		h := start(t)
		pushed(h)
		only[Cleanup](t, apply(h, Alight{Unit: "U"}))
	})
	t.Run("check request the state does not hold", func(t *testing.T) {
		h := start(t)
		pushed(h)
		round(h)
		started := only[StartCheck](t, round(h))
		only[Cleanup](t, apply(h, Alight{Unit: "U"}))
		d := step(h, func() Decision { return h.apply(CheckStartDone{Key: started.Key(), Request: "cr9"}) }, subject{})
		only[Cleanup](t, d)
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
