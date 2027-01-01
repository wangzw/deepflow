package core

import (
	"reflect"
	"testing"
	"time"
)

// deadlineVoids are the voids of U's segment 1 by the failure deadline and of V's segment 2 behind it.
var deadlineVoids = []Voided{
	{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDeadline, Next: NextAwaitAnswer},
	{Unit: "V", Approval: "ap-V", Segment: 2, Reason: VoidCascaded, Next: NextRequeue},
}

func wantVoided(t *testing.T, d Decision, want []Voided) {
	t.Helper()
	if got := voidedEvents(d); !reflect.DeepEqual(got, want) {
		t.Fatalf("voided %+v, want %+v", got, want)
	}
}

// wantClock fails unless report 1 has stopped counting for stopped, and since since (zero while it counts).
func wantClock(t *testing.T, h *harness, stopped time.Duration, since time.Time) {
	t.Helper()
	if r := h.state.Reports[0]; r.Stopped != stopped || !r.StoppedSince.Equal(since) {
		t.Fatalf("report %+v, want stopped %v since %v", r, stopped, since)
	}
}

// TestFailureDeadline checks that a report's failure deadline counts only while its entry is neither held nor the
// project paused, an overlapping hold and pause counted once; that a report issued while held starts stopped; that a
// passed segment reported for a refused landing expires; that a report answered with a wait for ahead does not; and
// that a round after a restart counts the time the service was down.
func TestFailureDeadline(t *testing.T) {
	t.Run("runs while only waiting for an answer", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.now = h.now.Add(time.Minute - 2*time.Second)
		wantVoided(t, h.round(), nil)
		wantClock(t, h, 0, time.Time{})
		wantVoided(t, h.round(), deadlineVoids)
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if r := h.state.Reports[0]; r.Answer != nil || h.entry(1).Report != 1 {
			t.Fatalf("report %+v", r)
		}
	})

	t.Run("stops while held", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		issued := h.now
		h.apply(Hold{Unit: "U"})
		held := h.now
		wantClock(t, h, 0, held)
		h.now = h.now.Add(time.Hour)
		wantVoided(t, h.round(), nil)
		h.apply(Release{Unit: "U"})
		released := h.now
		wantClock(t, h, released.Sub(held), time.Time{})
		h.now = released.Add(time.Minute - held.Sub(issued) - 2*time.Second)
		wantVoided(t, h.round(), nil)
		wantVoided(t, h.round(), deadlineVoids)
	})

	t.Run("stops while paused", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		issued := h.now
		h.state.Paused = true
		wantVoided(t, h.round(), nil)
		paused := h.now
		wantClock(t, h, 0, paused)
		h.now = h.now.Add(time.Hour)
		wantVoided(t, h.round(), nil)
		h.state.Paused = false
		wantVoided(t, h.round(), nil)
		resumed := h.now
		wantClock(t, h, resumed.Sub(paused), time.Time{})
		h.now = resumed.Add(time.Minute - paused.Sub(issued) - 2*time.Second)
		wantVoided(t, h.round(), nil)
		wantVoided(t, h.round(), deadlineVoids)
	})

	t.Run("a deadline passed before the pause waits for the resume", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.now = h.now.Add(time.Minute)
		h.state.Paused = true
		wantVoided(t, h.round(), nil)
		h.state.Paused = false
		wantVoided(t, h.round(), deadlineVoids)
	})

	t.Run("an overlapping hold and pause count once", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "U"})
		held := h.now
		h.now = h.now.Add(10 * time.Minute)
		h.state.Paused = true
		wantVoided(t, h.round(), nil)
		h.now = h.now.Add(10 * time.Minute)
		h.apply(Release{Unit: "U"})
		wantClock(t, h, 0, held)
		h.now = h.now.Add(10 * time.Minute)
		h.state.Paused = false
		wantVoided(t, h.round(), nil)
		wantClock(t, h, h.now.Sub(held), time.Time{})
	})

	t.Run("a report issued while held starts stopped", func(t *testing.T) {
		h := twoOnTrain(t)
		h.apply(Hold{Unit: "U"})
		failAt(h, 1, "a.go")
		issued := h.now
		wantClock(t, h, 0, issued)
		h.now = h.now.Add(time.Hour)
		wantVoided(t, h.round(), nil)
		h.apply(Release{Unit: "U"})
		released := h.now
		wantClock(t, h, released.Sub(issued), time.Time{})
		h.now = released.Add(time.Minute - 2*time.Second)
		wantVoided(t, h.round(), nil)
		wantVoided(t, h.round(), deadlineVoids)
	})

	t.Run("a passed segment reported for a refused landing expires", func(t *testing.T) {
		h := newHarness(t, reported(ReasonLandingRefused, Evidence{Base: "T0", Retryable: true}))
		wantVoided(t, h.round(), nil)
		h.now = epoch.Add(time.Minute - time.Second)
		wantVoided(t, h.round(), []Voided{{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidDeadline, Next: NextAwaitAnswer}})
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
	})

	t.Run("no deadline after a wait for ahead", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 2, "a.go")
		h.apply(WaitForAheadAnswer{Report: 1})
		h.now = h.now.Add(time.Hour)
		wantVoided(t, h.round(), nil)
		if g := h.segment(2); g.Status != SegmentFailed || !g.WaitingForAhead {
			t.Fatalf("segment %+v", g)
		}
	})

	t.Run("a round after a restart counts the down time", func(t *testing.T) {
		h := twoOnTrain(t)
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "U"})
		h.apply(Release{Unit: "U"})
		stopped := h.state.Reports[0].Stopped
		h.now = h.now.Add(time.Minute - 3*time.Second)
		wantVoided(t, h.round(), nil)
		saved := h.state.Clone()
		h.now = h.now.Add(time.Hour)
		wantVoided(t, h.round(), deadlineVoids)
		if stopped != time.Second || !reflect.DeepEqual(saved.Reports, h.state.Reports) {
			t.Fatalf("clock changed across the restart: stopped %v, %+v, then %+v", stopped, saved.Reports, h.state.Reports)
		}
	})
}
