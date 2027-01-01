package observe

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// TestDefaultIntervalOneMinute checks that a project without an interval is
// observed one minute after the start of its last round, not earlier.
func TestDefaultIntervalOneMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		s := r.clock.Now()
		r.start()
		r.roundAt(p, s)
		r.armed(s.Add(time.Minute))

		r.clock.Advance(59 * time.Second)
		r.armed(s.Add(time.Minute))
		r.noRound()
		r.clock.Advance(time.Second)
		r.roundAt(p, s.Add(time.Minute))
		r.armed(s.Add(2 * time.Minute))
	})
}

// TestIntervalFromStore checks that the next round is due at the interval
// the store holds, read again after every round.
func TestIntervalFromStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		r.setInterval(p, 5*time.Minute)
		s := r.clock.Now()
		r.start()
		r.roundAt(p, s)
		r.armed(s.Add(5 * time.Minute))

		r.setInterval(p, 3*time.Minute)
		r.clock.Advance(5 * time.Minute)
		r.roundAt(p, s.Add(5*time.Minute))
		r.armed(s.Add(8 * time.Minute))
	})
}

// TestIntervalStretchedWhenTight checks that the interval is five times as
// long while the forge's gate is tight, and back to normal after.
func TestIntervalStretchedWhenTight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		r.setInterval(p, 2*time.Minute)
		r.gate.SetState(r.forge.URL(), forge.GateState{Mode: forge.GateTight})
		s := r.clock.Now()
		r.start()
		r.roundAt(p, s)
		r.armed(s.Add(10 * time.Minute))

		r.gate.SetState(r.forge.URL(), forge.GateState{Mode: forge.GateAvailable})
		r.clock.Advance(10 * time.Minute)
		r.roundAt(p, s.Add(10*time.Minute))
		r.armed(s.Add(12 * time.Minute))
	})
}

// TestRescheduleUsesNewInterval checks that Reschedule arms the next round
// from the start of the last one with the interval now stored, at once when
// that time has passed, leaves a round in progress to arm the next itself,
// and ignores a project it does not observe.
func TestRescheduleUsesNewInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		s := r.clock.Now()
		r.start()
		r.roundAt(p, s)
		r.armed(s.Add(time.Minute))

		r.setInterval(p, 10*time.Minute)
		if err := r.obs.Reschedule(r.ctx, p); err != nil {
			t.Fatal(err)
		}
		r.armed(s.Add(10 * time.Minute))
		r.clock.Advance(100 * time.Second)
		r.armed(s.Add(10 * time.Minute))
		r.noRound()

		r.setInterval(p, 90*time.Second)
		if err := r.obs.Reschedule(r.ctx, p); err != nil {
			t.Fatal(err)
		}
		r.roundAt(p, s.Add(100*time.Second))
		r.armed(s.Add(190 * time.Second))

		release := r.tokens.holdRounds(false)
		r.clock.Advance(90 * time.Second)
		r.activeRounds(1)
		if err := r.obs.Reschedule(r.ctx, p); err != nil {
			t.Fatal(err)
		}
		release()
		r.roundAt(p, s.Add(190*time.Second))
		r.armed(s.Add(280 * time.Second))
		r.loopSettled(p)
		r.noRound()

		if err := r.obs.Reschedule(r.ctx, "unknown"); err != nil {
			t.Fatalf("Reschedule of a project not observed = %v, want nil", err)
		}
		if err := r.obs.Reschedule(context.Background(), p); err == nil || matchesSentinel(err) {
			t.Fatalf("Reschedule without a tenant = %v, want an error matching no sentinel", err)
		}
	})
}

// TestRoundAfterPauseWaitsTenSeconds checks that a round due less than ten
// seconds after the end of a pause starts ten seconds after it, whether the
// pause comes with the round or from the gate, and that a round due during
// the pause keeps its time.
func TestRoundAfterPauseWaitsTenSeconds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pause func(r *obsRig, resume time.Time)
	}{
		{"recorded with the round", func(r *obsRig, resume time.Time) {
			r.tokens.fail(&external.RateLimitError{ResumeAt: resume})
		}},
		{"paused gate", func(r *obsRig, resume time.Time) {
			r.gate.SetState(r.forge.URL(), forge.GateState{Mode: forge.GatePaused, ResumeAt: resume})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newObsRig(t)
				p := r.addProject("one")
				s := r.clock.Now()
				tc.pause(r, s.Add(55*time.Second))
				r.start()
				r.roundAt(p, s)
				r.armed(s.Add(65 * time.Second))

				r.clock.Advance(time.Minute)
				r.armed(s.Add(65 * time.Second))
				r.noRound()
				tc.pause(r, s.Add(65*time.Second+3*time.Minute))
				r.clock.Advance(5 * time.Second)
				r.roundAt(p, s.Add(65*time.Second))
				r.armed(s.Add(125 * time.Second))
			})
		})
	}
}
