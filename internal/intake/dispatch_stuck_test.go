package intake_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// dispatchLimitOne sets the global assistant's limit to one run.
func dispatchLimitOne(c *intake.DispatchConfig) { c.GlobalLimit = 1 }

// TestStuckAssistantRaisedAndWithdrawn checks that reaching the limit proposes
// the run once, that a further failure proposes nothing, and that the next
// valid result clears the report and empties stuck_run_id.
func TestStuckAssistantRaisedAndWithdrawn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchInvalid())))
		want := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
		if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want}) {
			t.Fatalf("proposals = %+v, want %+v", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-1")
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 {
			t.Fatalf("rows = %+v, want no resume at the limit", runs)
		}

		r.say(t, ctx, conv, "still there?")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchInvalid())))
		if got := r.flow.Proposals(); len(got) != 1 {
			t.Errorf("proposals after a further failure = %+v, want only the first", got)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 2, true, "run-1")
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 2 || runs[1].Outcome != string(intake.OutcomeInvalidResult) {
			t.Fatalf("rows = %+v, want the one resume ended and none planned", runs)
		}

		r.say(t, ctx, conv, "and now?")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-3", dispatchValid())))
		if got := r.flow.Clears(); !slices.Equal(got, []intake.StuckAssistant{want}) {
			t.Errorf("clears = %+v, want %+v", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
		if got := r.flow.Proposals(); len(got) != 1 {
			t.Errorf("proposals = %+v, want only the first", got)
		}
	})
}

// TestStuckRaiseWaitsForOwedWithdrawal checks that reaching the limit while
// the withdrawal of an earlier report is owed keeps that report's run, makes
// the withdrawal first and reports the new run only once it succeeded, at the
// limit or at the next start.
func TestStuckRaiseWaitsForOwedWithdrawal(t *testing.T) {
	// owing reports run-1, withdraws it refused after run-2's valid result and
	// lets run-3 fail again, with the clear refused while clearErr is set.
	owing := func(t *testing.T, clearErr error) (*dispatchRig, context.Context, ids.ConversationID) {
		t.Helper()
		r := newDispatchLineRig(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchInvalid())))
		r.say(t, ctx, conv, "again")
		r.wake(t, conv)
		r.flow.ClearErr = errors.New("flow unavailable")
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchValid())))
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "run-1")
		r.say(t, ctx, conv, "and again")
		r.wake(t, conv)
		r.flow.ClearErr = clearErr
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-3", dispatchInvalid())))
		return r, ctx, conv
	}
	t.Run("withdrawal refused again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv := owing(t, errors.New("flow unavailable"))
			first := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
			dispatchCheckStuck(t, ctx, r.h, conv, 1, false, "run-1")
			if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{first}) {
				t.Errorf("proposals = %+v, want only %+v while its withdrawal is owed", got, first)
			}
			if got := r.flow.Clears(); !slices.Equal(got, []intake.StuckAssistant{first, first}) {
				t.Errorf("clears = %+v, want %+v twice", got, first)
			}

			r.flow.ClearErr = nil
			r.stopDispatcher(t, r.d)
			r.d = r.startDispatcher(t, dispatchLimitOne)
			r.settle(t)
			third := intake.StuckAssistant{Run: "run-3", Session: "session-1", Conversation: conv}
			if got := r.flow.Clears(); !slices.Equal(got, []intake.StuckAssistant{first, first, first}) {
				t.Errorf("clears after start = %+v, want %+v three times", got, first)
			}
			if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{first, third}) {
				t.Errorf("proposals after start = %+v, want %+v, then %+v", got, first, third)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-3")
		})
	})
	t.Run("withdrawal made at the limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv := owing(t, nil)
			first := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
			third := intake.StuckAssistant{Run: "run-3", Session: "session-1", Conversation: conv}
			if got := r.flow.Clears(); !slices.Equal(got, []intake.StuckAssistant{first, first}) {
				t.Errorf("clears = %+v, want %+v twice", got, first)
			}
			if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{first, third}) {
				t.Errorf("proposals = %+v, want %+v, then %+v", got, first, third)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-3")
		})
	})
}

// TestStuckConvergesAfterRestart checks that a proposal or a clear flow did
// not take before the service stopped is made at start, in every tenant, that
// a failing one is made again after the retry interval, and that a discarding
// conversation is not proposed.
func TestStuckConvergesAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.flow.ProposeErr = errors.New("flow unavailable")
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchInvalid())))
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-1")
		r.stopDispatcher(t, r.d)

		discarding := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, discarding)
		dispatchSet(t, ctx, r.h, discarding, map[string]any{
			"session_id": "session-9", "stuck_raised": true, "stuck_run_id": "run-9", "discard_requested_at": dispatchNow,
		})
		ctxB := inTenant(t, tenantB)
		other := ids.New[ids.ConversationID]()
		r.conversation(t, ctxB, other)
		dispatchSet(t, ctxB, r.h, other, map[string]any{"session_id": "session-b", "stuck_raised": true, "stuck_run_id": "run-b"})
		r.flow.ProposeErr = nil
		r.d = r.startDispatcher(t)
		dispatchSettled(t, "the proposals at start", func() bool { return len(r.flow.Proposals()) >= 3 })
		r.settle(t)
		want := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
		wantB := intake.StuckAssistant{Run: "run-b", Session: "session-b", Conversation: other}
		if got := r.flow.Proposals(); len(got) != 3 || got[0] != want || got[1] != want || got[2] != wantB {
			t.Errorf("proposals = %+v, want %+v refused, then %+v and %+v at start", got, want, want, wantB)
		}

		r.say(t, ctx, conv, "again")
		r.wake(t, conv)
		r.flow.ClearErr = errors.New("flow unavailable")
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchValid())))
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "run-1")
		r.stopDispatcher(t, r.d)

		r.d = r.startDispatcher(t)
		due := r.clock.Now().Add(intake.DefaultRetryAfter)
		dispatchSettled(t, "the start pass made again later", func() bool { return dispatchTimersDue(r.clock, due) == 1 })
		if got := r.flow.Clears(); len(got) != 2 || got[0] != want || got[1] != want {
			t.Fatalf("clears = %+v, want %+v refused twice", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "run-1")
		r.flow.ClearErr = nil
		r.clock.Advance(intake.DefaultRetryAfter)
		dispatchSettled(t, "stuck_run_id emptied", func() bool { return dispatchStuckRunOf(t, ctx, r.h, conv) == "" })
		r.settle(t)
		if got := r.flow.Clears(); len(got) != 3 || got[2] != want {
			t.Errorf("clears = %+v, want a third of %+v", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
		for _, p := range r.flow.Proposals() {
			if p.Conversation == discarding {
				t.Errorf("proposal %+v for a conversation being discarded", p)
			}
		}
	})
}

// dispatchNoRunYet makes the first start of conv answer that its run did not
// start although agent created session-1, so conv has a session and no run.
func dispatchNoRunYet(t *testing.T, r *dispatchRig, conv ids.ConversationID) {
	t.Helper()
	r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{
		dispatchKeyOf(t, conv, 1): {Err: &intake.AgentNotStartedError{Session: "session-1", Reason: intake.NotStartedOther}},
	}
}

// TestStuckWithoutRunReachesFlow checks that a conversation reaching the
// limit before any run of it was recorded hands the report, naming its
// session and no run, to flow's port instead of dropping it.
func TestStuckWithoutRunReachesFlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchRig(t)
		r.logs = &dispatchLogs{}
		r.d = r.startDispatcher(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		dispatchNoRunYet(t, r, conv)
		r.flow.LatestRuns = map[ids.SessionID]ids.RunID{"session-1": "run-7"}
		r.wake(t, conv)
		want := intake.StuckAssistant{Session: "session-1", Conversation: conv}
		if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want}) {
			t.Fatalf("proposals = %+v, want one %+v; errors logged: %q", got, want, r.logs.Records(slog.LevelError))
		}
		if errs := r.logs.Records(slog.LevelError); len(errs) != 0 {
			t.Errorf("errors logged = %q, want none", errs)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-7")
	})
}

// TestStuckWithoutRunProposedAgainAtStart checks that a report naming no run
// that flow's port could not make stays owed, is made again at the next start
// and after the retry interval while it fails, and that the run it is then
// made with is stored.
func TestStuckWithoutRunProposedAgainAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		dispatchNoRunYet(t, r, conv)
		r.wake(t, conv)
		want := intake.StuckAssistant{Session: "session-1", Conversation: conv}
		if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want}) {
			t.Fatalf("proposals = %+v, want one %+v refused", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "")
		r.stopDispatcher(t, r.d)

		r.d = r.startDispatcher(t, dispatchLimitOne)
		due := r.clock.Now().Add(intake.DefaultRetryAfter)
		dispatchSettled(t, "the start pass made again later", func() bool { return dispatchTimersDue(r.clock, due) == 1 })
		if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want, want}) {
			t.Fatalf("proposals after start = %+v, want %+v refused twice", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "")

		r.flow.LatestRuns = map[ids.SessionID]ids.RunID{"session-1": "run-7"}
		r.clock.Advance(intake.DefaultRetryAfter)
		dispatchSettled(t, "the run stored", func() bool { return dispatchStuckRunOf(t, ctx, r.h, conv) == "run-7" })
		r.settle(t)
		if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want, want, want}) {
			t.Errorf("proposals = %+v, want a third %+v", got, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-7")
	})
}

// TestStuckWithoutRunClearsProposedRun checks that the run flow's port made a
// report naming no run with is stored with the report, and that the next
// valid result withdraws the report naming that run and empties stuck_run_id.
func TestStuckWithoutRunClearsProposedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t, dispatchLimitOne)
		ctx, conv := r.talking(t, "hello")
		dispatchNoRunYet(t, r, conv)
		r.flow.LatestRuns = map[ids.SessionID]ids.RunID{"session-1": "run-7"}
		r.wake(t, conv)
		dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-7")

		r.say(t, ctx, conv, "still there?")
		r.wake(t, conv)
		runs := dispatchRuns(t, ctx, r.h, conv)
		if len(runs) != 2 || runs[1].RunID == "" || runs[1].Outcome != "" {
			t.Fatalf("rows = %+v, want the not started one and an open run", runs)
		}
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome(ids.RunID(runs[1].RunID), dispatchValid())))
		want := intake.StuckAssistant{Run: "run-7", Session: "session-1", Conversation: conv}
		if got := r.flow.Clears(); !slices.Equal(got, []intake.StuckAssistant{want}) {
			t.Errorf("clears = %+v, want %+v", got, want)
		}
		if got := r.flow.Proposals(); len(got) != 1 {
			t.Errorf("proposals = %+v, want only the first", got)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
	})
}
