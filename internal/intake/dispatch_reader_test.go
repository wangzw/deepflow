package intake_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// dispatchPosition returns the position of agent's assistant stream stored in
// the tenant of ctx.
func dispatchPosition(t *testing.T, ctx context.Context, h *gorm.DB) string {
	t.Helper()
	pos, err := intake.ReadPosition(ctx, h, intake.AssistantChangesSource)
	if err != nil {
		t.Fatalf("read the position: %v", err)
	}
	return pos
}

// read applies the changes after the position of the tenant of ctx as one
// read of the reader does.
func (r *dispatchRig) read(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := intake.DispatchRead(ctx, r.d); err != nil {
		t.Fatalf("read: %v", err)
	}
}

// readUpTo waits until every goroutine of the bubble is blocked and checks
// that the running reader applied the changes of the tenant of ctx up to seq
// and that the reader and the lines are idle.
func (r *dispatchRig) readUpTo(t *testing.T, ctx context.Context, seq uint64) {
	t.Helper()
	want := strconv.FormatUint(seq, 10)
	dispatchSettled(t, "position "+want, func() bool { return dispatchPosition(t, ctx, r.h) == want })
	dispatchSettled(t, "an idle reader", func() bool { return intake.DispatchReaderIdle(r.d) })
	r.settle(t)
}

// dispatchConfirmed is the change confirming that run received message msg,
// or its first input when msg is empty.
func dispatchConfirmed(run ids.RunID, msg string) intake.AssistantChange {
	return intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, At: dispatchNow, Run: run, Session: dispatchSession, Message: msg, FirstInput: msg == ""}
}

// TestReaderAppliesChangesWithPosition checks that the changes of a batch and
// the position of its last change commit together, that a failing apply
// leaves both as they were, and that a long stream is applied in batches.
func TestReaderAppliesChangesWithPosition(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	first, _ := r.say(t, ctx, conv, "hello")
	r.record(t, ctx, conv, dispatchSession, "run-1")
	r.agent.Publish(tenantA, dispatchConfirmed("run-1", ""))
	r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid()))
	r.read(t, ctx)
	if e := storedRow(t, ctx, r.h, conv, first); e.Delivery != string(intake.DeliveryDelivered) || !e.Settled {
		t.Errorf("words: delivery %q settled %v, want delivered and settled", e.Delivery, e.Settled)
	}
	if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 1 || replies[0].RunID != "run-1" {
		t.Errorf("replies = %+v, want one of run-1", replies)
	}
	if pos := dispatchPosition(t, ctx, r.h); pos != "2" {
		t.Errorf("position = %q, want 2", pos)
	}
	if n := intake.SeqBumps(r.seq); n != 1 {
		t.Errorf("bumps = %d, want 1", n)
	}

	failing := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, failing)
	dispatchSet(t, ctx, r.h, failing, map[string]any{"project_id": "p-1"})
	words, _ := r.say(t, ctx, failing, "hello")
	r.record(t, ctx, failing, "session-2", "run-2")
	r.agent.Publish(tenantA, dispatchConfirmed("run-2", ""))
	r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchInvalid()))
	r.flow.PolicyErr = errors.New("policy unavailable")
	if err := intake.DispatchRead(ctx, r.d); err == nil {
		t.Fatal("read with the policy unavailable: no error")
	}
	if e := storedRow(t, ctx, r.h, failing, words); e.Delivery != string(intake.DeliveryReceived) {
		t.Errorf("words after the failed read: delivery %q, want received", e.Delivery)
	}
	if row := dispatchOpenRun(t, ctx, r.h, failing); row.RunID != "run-2" {
		t.Errorf("open row after the failed read = %+v, want run-2", row.RunRow)
	}
	if pos := dispatchPosition(t, ctx, r.h); pos != "2" {
		t.Errorf("position after the failed read = %q, want 2", pos)
	}
	r.flow.PolicyErr = nil
	r.read(t, ctx)
	if e := storedRow(t, ctx, r.h, failing, words); e.Delivery != string(intake.DeliveryDelivered) {
		t.Errorf("words: delivery %q, want delivered", e.Delivery)
	}
	if runs := dispatchRuns(t, ctx, r.h, failing); len(runs) != 2 || runs[0].Outcome != string(intake.OutcomeInvalidResult) || runs[1].Outcome != "" {
		t.Errorf("rows = %+v, want run-2 ended invalid and the next planned", runs)
	}
	dispatchCheckStuck(t, ctx, r.h, failing, 1, false, "")
	if pos := dispatchPosition(t, ctx, r.h); pos != "4" {
		t.Errorf("position = %q, want 4", pos)
	}

	reads := len(r.agent.Reads())
	var last uint64
	for range intake.DispatchReadBatch + 1 {
		last = r.agent.Publish(tenantA, intake.AssistantChange{Kind: intake.ChangeOther, At: dispatchNow})
	}
	r.read(t, ctx)
	if pos, want := dispatchPosition(t, ctx, r.h), strconv.FormatUint(last, 10); pos != want {
		t.Errorf("position = %q, want %s", pos, want)
	}
	var afters []uint64
	for _, rd := range r.agent.Reads()[reads:] {
		afters = append(afters, rd.After)
	}
	if want := []uint64{4, 4 + intake.DispatchReadBatch}; !slices.Equal(afters, want) {
		t.Errorf("reads after = %v, want %v", afters, want)
	}
	if n := intake.SeqBumps(r.seq); n != 4 {
		t.Errorf("bumps = %d, want 4: one per committed batch", n)
	}
}

// TestReaderResumesFromPositionAfterRestart checks that a new dispatcher goes
// on reading after the stored position, so that nothing is applied twice, and
// that a read that failed is made again after the backoff.
func TestReaderResumesFromPositionAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchInvalid())))
		if resumes := r.agent.Ops("resume"); len(resumes) != 1 || resumes[0].Key != dispatchKeyOf(t, conv, 2) {
			t.Fatalf("resumes = %+v, want one with key 2", resumes)
		}
		r.stopDispatcher(t, r.d)

		seq := r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchValid()))
		reads := len(r.agent.Reads())
		r.agent.ChangeErr = errors.New("agent unavailable")
		r.d = r.startDispatcher(t)
		due := r.clock.Now().Add(intake.DispatchReadBackoff)
		dispatchSettled(t, "the read after the backoff", func() bool { return dispatchTimersDue(r.clock, due) == 1 })
		if pos := dispatchPosition(t, ctx, r.h); pos != "1" {
			t.Fatalf("position after the failed read = %q, want 1", pos)
		}
		r.agent.ChangeErr = nil
		r.clock.Advance(intake.DispatchReadBackoff)
		r.readUpTo(t, ctx, seq)

		for _, rd := range r.agent.Reads()[reads:] {
			if rd.Tenant == tenantA && rd.After != 1 && rd.After != seq {
				t.Errorf("read of %s after %d, want after the stored position 1", tenantA, rd.After)
			}
		}
		runs := dispatchRuns(t, ctx, r.h, conv)
		if len(runs) != 2 || runs[0].Outcome != string(intake.OutcomeInvalidResult) || runs[1].Outcome != string(intake.OutcomeValidResult) {
			t.Errorf("rows = %+v, want run-1 invalid and run-2 valid", runs)
		}
		if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 1 || replies[0].RunID != "run-2" {
			t.Errorf("replies = %+v, want one of run-2", replies)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
	})
}

// TestReaderSkipsUnknownRun checks that a change naming a run no row records,
// while no start waits to be recorded, is logged and passed over, the
// position moving past it.
func TestReaderSkipsUnknownRun(t *testing.T) {
	r := newDispatchRig(t)
	var logs bytes.Buffer
	ctx := log.WithLogger(inTenant(t, tenantA), slog.New(slog.NewJSONHandler(&logs, nil)))
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	r.say(t, ctx, conv, "hello")
	r.record(t, ctx, conv, dispatchSession, "run-1")
	r.agent.Publish(tenantA, dispatchOutcome("run-x", dispatchValid()))
	r.agent.Publish(tenantA, dispatchConfirmed("run-y", intake.MessageID(1)))
	r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid()))
	r.read(t, ctx)
	if pos := dispatchPosition(t, ctx, r.h); pos != "3" {
		t.Errorf("position = %q, want 3", pos)
	}
	if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 1 || replies[0].RunID != "run-1" {
		t.Errorf("replies = %+v, want one of run-1", replies)
	}
	for _, run := range []string{"run-x", "run-y"} {
		if !strings.Contains(logs.String(), fmt.Sprintf("%q:%q", "run", run)) {
			t.Errorf("log lacks the change of %s:\n%s", run, logs.String())
		}
	}
}

// TestReaderSkipsUnknownOutcomeKind checks that an outcome of a kind intake
// does not know, or without its outcome, is logged as a defect and passed
// over, the position moving past it and the changes after it applied.
func TestReaderSkipsUnknownOutcomeKind(t *testing.T) {
	r := newDispatchRig(t)
	var logs bytes.Buffer
	ctx := log.WithLogger(inTenant(t, tenantA), slog.New(slog.NewJSONHandler(&logs, nil)))
	conv, other := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
	for i, c := range []ids.ConversationID{conv, other} {
		r.conversation(t, ctx, c)
		r.say(t, ctx, c, "hello")
		r.record(t, ctx, c, dispatchSession, ids.RunID(fmt.Sprintf("run-%d", i+1)))
	}
	r.agent.Publish(tenantA, dispatchOutcome("run-1", intake.AssistantOutcome{Kind: "mystery"}))
	r.agent.Publish(tenantA, intake.AssistantChange{Kind: intake.ChangeRunOutcome, At: dispatchNow, Run: "run-1", Session: dispatchSession})
	r.agent.Publish(tenantA, dispatchOutcome("run-2", dispatchValid()))
	r.read(t, ctx)
	if pos := dispatchPosition(t, ctx, r.h); pos != "3" {
		t.Errorf("position = %q, want 3", pos)
	}
	if replies := dispatchReplies(t, ctx, r.h, other); len(replies) != 1 || replies[0].RunID != "run-2" {
		t.Errorf("replies = %+v, want one of run-2", replies)
	}
	if row := dispatchOpenRun(t, ctx, r.h, conv); row.RunID != "run-1" {
		t.Errorf("open row = %+v, want run-1's", row.RunRow)
	}
	var defects []string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, `"level":"ERROR"`) && strings.Contains(line, "defect") && strings.Contains(line, `"run":"run-1"`) {
			defects = append(defects, line)
		}
	}
	if len(defects) != 2 || !strings.Contains(defects[0], `"seq":1`) || !strings.Contains(defects[1], `"seq":2`) {
		t.Errorf("defects logged = %q, want changes 1 (mystery) and 2", defects)
	}
}

// TestReaderWaitsForRunRecord checks that changes naming the run of a start
// that is marked and not yet recorded are applied once the run is recorded,
// not passed over, while the start is in flight and when a new dispatcher
// sends it again at start, and that the wait logs one informational record
// and no warning however often the read is made again.
func TestReaderWaitsForRunRecord(t *testing.T) {
	check := func(t *testing.T, r *dispatchRig, ctx context.Context, conv ids.ConversationID, words intake.EntryNo, last uint64) {
		t.Helper()
		r.readUpTo(t, ctx, last)
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].RunID != "run-1" || runs[0].Outcome != string(intake.OutcomeValidResult) {
			t.Errorf("rows = %+v, want run-1 ended with a valid result", runs)
		}
		if e := storedRow(t, ctx, r.h, conv, words); e.Delivery != string(intake.DeliveryDelivered) || !e.Settled || e.RunID != "run-1" {
			t.Errorf("words: delivery %q settled %v run %q, want delivered and settled by run-1", e.Delivery, e.Settled, e.RunID)
		}
		if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 1 || replies[0].RunID != "run-1" {
			t.Errorf("replies = %+v, want one of run-1", replies)
		}
		t.Logf("dispatcher log:\n%s", r.logs)
		if warns := r.logs.Records(slog.LevelWarn); len(warns) != 0 {
			t.Errorf("warnings = %q, want none", warns)
		}
		if infos := r.logs.Records(slog.LevelInfo, `"run":"run-1"`); len(infos) != 1 {
			t.Errorf("informational records of run-1 = %q, want one", infos)
		}
	}
	// readAgain checks that the read is made again three times while the
	// start is held and the position stays at pos.
	readAgain := func(t *testing.T, r *dispatchRig, ctx context.Context, pos string) {
		t.Helper()
		for i := range 3 {
			reads := len(r.agent.Reads())
			r.clock.Advance(intake.DefaultRetryAfter)
			synctest.Wait()
			if n := len(r.agent.Reads()); n <= reads {
				t.Errorf("reads of agent's stream after round %d = %d, want more than %d", i+1, n, reads)
			}
		}
		if got := dispatchPosition(t, ctx, r.h); got != pos {
			t.Errorf("position after reading again = %q, want %q", got, pos)
		}
	}
	t.Run("start in flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			r.d = r.startDispatcher(t)
			h := r.hold(t, "start")
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			words, _ := r.say(t, ctx, conv, "hello")
			other := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, other)
			r.say(t, ctx, other, "hello")
			r.record(t, ctx, other, "session-9", "run-9")
			intake.DispatchWake(r.d, conv)
			h.next(t)
			r.agent.Publish(tenantA, dispatchOutcome("run-9", dispatchValid()))
			r.agent.Publish(tenantA, dispatchConfirmed("run-1", ""))
			last := r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid()))
			synctest.Wait()
			if pos := dispatchPosition(t, ctx, r.h); pos != "1" {
				t.Errorf("position while the start is in flight = %q, want 1", pos)
			}
			if replies := dispatchReplies(t, ctx, r.h, other); len(replies) != 1 {
				t.Errorf("replies of the recorded run = %+v, want one", replies)
			}
			readAgain(t, r, ctx, "1")
			h.open()
			check(t, r, ctx, conv, words, last)
		})
	})
	t.Run("sent again at start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			words, _ := r.say(t, ctx, conv, "hello")
			r.mark(t, ctx, conv)
			r.agent.Publish(tenantA, dispatchConfirmed("run-1", ""))
			last := r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid()))
			h := r.hold(t, "start")
			r.logs = &dispatchLogs{}
			r.d = r.startDispatcher(t)
			h.next(t)
			readAgain(t, r, ctx, "")
			h.open()
			check(t, r, ctx, conv, words, last)
		})
	})
}

// TestReaderNotHeldByDiscardedConversation checks that a completed discard
// ends the conversation's open row, one marked and not recorded included, so
// that a later change naming a run no row records is passed over instead of
// waited for.
func TestReaderNotHeldByDiscardedConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid())))
		r.say(t, ctx, conv, "again")
		r.agent.ResumeAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{dispatchKeyOf(t, conv, 2): {Err: errors.New("connection reset")}}
		intake.DispatchWake(r.d, conv)
		dispatchSettled(t, "a retry timer", r.retryArmed)
		dispatchSet(t, ctx, r.h, conv, map[string]any{"discard_requested_at": dispatchNow, "discard_key": "discard-1"})
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, intake.AssistantChange{Kind: intake.ChangeSessionEnded, At: dispatchNow, Session: dispatchSession}))
		if c := dispatchConversationRow(t, ctx, r.h, conv); c.DiscardedAt == nil {
			t.Fatalf("conversation = %+v, want discarded", c)
		}

		last := r.agent.Publish(tenantA, dispatchOutcome("run-x", dispatchValid()))
		r.clock.Advance(intake.DefaultRetryAfter)
		synctest.Wait()
		if pos, want := dispatchPosition(t, ctx, r.h), strconv.FormatUint(last, 10); pos != want {
			t.Errorf("position = %q, want %s, past the change naming run-x", pos, want)
		}
		for _, run := range dispatchRuns(t, ctx, r.h, conv) {
			if run.Outcome == "" {
				t.Errorf("row %s of the discarded conversation is open", run.Key)
			}
		}
	})
}

// TestReaderPerTenant checks that each tenant's stream is applied in that
// tenant only, with a position of its own.
func TestReaderPerTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
		convA, convB := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
		r.conversation(t, ctxA, convA)
		r.conversation(t, ctxB, convB)
		r.say(t, ctxA, convA, "to a")
		r.say(t, ctxB, convB, "to b")
		r.record(t, ctxA, convA, "session-a", "run-a")
		r.record(t, ctxB, convB, "session-b", "run-b")

		r.agent.Publish(tenantB, dispatchOutcome("run-b", dispatchValid()))
		r.agent.Publish(tenantA, dispatchOutcome("run-b", dispatchInvalid()))
		lastA := r.agent.Publish(tenantA, dispatchOutcome("run-a", dispatchInvalid()))
		lastB := r.agent.Publish(tenantB, intake.AssistantChange{Kind: intake.ChangeOther, At: dispatchNow})
		r.readUpTo(t, ctxA, lastA)
		r.readUpTo(t, ctxB, lastB)

		if replies := dispatchReplies(t, ctxB, r.h, convB); len(replies) != 1 || replies[0].RunID != "run-b" {
			t.Errorf("replies of %s = %+v, want one of run-b", tenantB, replies)
		}
		if runs := dispatchRuns(t, ctxB, r.h, convB); len(runs) != 1 || runs[0].Outcome != string(intake.OutcomeValidResult) {
			t.Errorf("rows of %s = %+v, want run-b ended valid", tenantB, runs)
		}
		dispatchCheckStuck(t, ctxB, r.h, convB, 0, false, "")
		if runs := dispatchRuns(t, ctxA, r.h, convA); len(runs) != 2 || runs[0].Outcome != string(intake.OutcomeInvalidResult) {
			t.Errorf("rows of %s = %+v, want run-a ended invalid and a resume", tenantA, runs)
		}
		dispatchCheckStuck(t, ctxA, r.h, convA, 1, false, "")
		if replies := dispatchReplies(t, ctxA, r.h, convA); len(replies) != 0 {
			t.Errorf("replies of %s = %+v, want none", tenantA, replies)
		}
		if resumes := r.agent.Ops("resume"); len(resumes) != 1 || resumes[0].Resume.Session != "session-a" {
			t.Errorf("resumes = %+v, want one of session-a", resumes)
		}
	})
}

// TestReaderDefectLogsClassOfError checks that the record of an outcome
// passed over as a defect carries the class of the error and not its text.
func TestReaderDefectLogsClassOfError(t *testing.T) {
	r := newDispatchRig(t)
	var logs bytes.Buffer
	ctx := log.WithLogger(inTenant(t, tenantA), slog.New(slog.NewJSONHandler(&logs, nil)))
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	r.say(t, ctx, conv, "hello")
	r.record(t, ctx, conv, dispatchSession, "run-1")
	r.agent.Publish(tenantA, dispatchOutcome("run-1", intake.AssistantOutcome{Kind: intake.RunOutcome(dispatchLeakPath)}))
	r.read(t, ctx)
	if strings.Contains(logs.String(), dispatchLeakPath) {
		t.Errorf("log carries the text of the error:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), `"error_class":"outcome-unknown"`) {
		t.Errorf("log lacks the class outcome-unknown:\n%s", logs.String())
	}
}

// TestReaderLoopRecordCarriesNoErrorText checks that what the reader's read
// returns to the loop, and so the loop's record of a failed run, has the class
// of the error and not its text.
func TestReaderLoopRecordCarriesNoErrorText(t *testing.T) {
	lower := fmt.Errorf("open %s: disk I/O error", dispatchLeakPath)
	check := func(t *testing.T, r *dispatchRig) {
		t.Helper()
		var found bool
		for line := range strings.Lines(r.logs.String()) {
			if !strings.Contains(line, "loop: a run failed") {
				continue
			}
			found = true
			if strings.Contains(line, dispatchLeakPath) {
				t.Errorf("record = %s, want no text of a lower error", line)
			}
		}
		if !found {
			t.Errorf("log lacks the loop's record of a failed run:\n%s", r.logs)
		}
	}
	t.Run("tenant list", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			r.d = r.startDispatcher(t, func(c *intake.DispatchConfig) {
				c.Tenants = &dispatchFakeRoster{T: t, ListErr: lower}
			})
			check(t, r)
		})
	})
	t.Run("tenant read", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			err := r.h.Callback().Query().After("gorm:query").Register("test:fail-position", func(tx *gorm.DB) {
				if strings.Contains(tx.Statement.SQL.String(), "intake_positions") {
					_ = tx.AddError(lower)
				}
			})
			if err != nil {
				t.Fatalf("register callback: %v", err)
			}
			r.d = r.startDispatcher(t)
			check(t, r)
		})
	})
}
