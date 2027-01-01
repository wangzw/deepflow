package intake_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// TestConfirmedMarksWordsDelivered checks that the first input's confirmation
// marks every entry of the row delivered and settled, that a user message's
// confirmation marks the entry it names, and that a confirmation naming no
// recorded run fails without a write.
func TestConfirmedMarksWordsDelivered(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	var handed []intake.EntryNo
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		for _, text := range []string{"first", "second"} {
			e, _, err := intake.AppendEntry(ctx, tx, words(conv, text, ""))
			if err != nil {
				return err
			}
			handed = append(handed, e.No)
		}
		_, err := intake.DispatchAccept(ctx, r.d, tx, conv, handed[1])
		return err
	})
	r.record(t, ctx, conv, dispatchSession, "run-1")
	sent, _ := r.say(t, ctx, conv, "sent while running")
	r.sendMidRun(t, ctx, conv, sent, "run-1")
	pending, _ := r.say(t, ctx, conv, "not sent yet")

	check := func(no intake.EntryNo, delivery intake.Delivery, run string, settled bool) {
		t.Helper()
		row := storedRow(t, ctx, r.h, conv, no)
		if row.Delivery != string(delivery) || row.RunID != run || row.Settled != settled {
			t.Errorf("entry %d: delivery %q run %q settled %v, want %q, %q, %v", no, row.Delivery, row.RunID, row.Settled, delivery, run, settled)
		}
	}
	a, _ := r.apply(t, ctx, intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: "run-1", Session: dispatchSession, Message: "first-input", FirstInput: true})
	if a != (intake.Applied{Conversation: conv}) {
		t.Errorf("applied = %+v, want only the conversation", a)
	}
	for _, no := range handed {
		check(no, intake.DeliveryDelivered, "run-1", true)
	}
	check(sent, intake.DeliveryReceived, "run-1", false)

	r.apply(t, ctx, intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: "run-1", Session: dispatchSession, Message: intake.MessageID(sent)})
	check(sent, intake.DeliveryDelivered, "run-1", true)
	check(pending, intake.DeliveryReceived, "", false)

	other := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, other)
	planned, _ := r.say(t, ctx, other, "planned, no run yet")
	for _, run := range []ids.RunID{"run-unknown", ""} {
		err := db.Transact(ctx, r.h, func(_ context.Context, tx *gorm.DB) error {
			_, err := intake.DispatchApply(ctx, r.d, tx, intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: run, Message: intake.MessageID(planned), FirstInput: true})
			return err
		})
		if !errors.Is(err, intake.ErrRunUnknown) {
			t.Errorf("confirmation for run %q = %v, want %v", run, err, intake.ErrRunUnknown)
		}
	}
	if row := storedRow(t, ctx, r.h, other, planned); row.Delivery != string(intake.DeliveryReceived) || row.Settled {
		t.Errorf("words of the planned row: delivery %q settled %v, want received and not settled", row.Delivery, row.Settled)
	}
	dispatchCheckNoCallsOut(t, r)
}

// TestDiscardCompletesWhenSessionEnds checks that the end of a discarding
// conversation's session completes the discard and drops the stuck wish
// without telling flow, in the tenant of the change only, and that the end of
// another conversation's session changes nothing.
func TestDiscardCompletesWhenSessionEnds(t *testing.T) {
	r := newDispatchRig(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	conv := ids.New[ids.ConversationID]()
	discarding := map[string]any{"session_id": string(dispatchSession), "stuck_raised": true, "stuck_run_id": "run-1", "discard_requested_at": born}
	r.conversation(t, ctxA, conv)
	dispatchSet(t, ctxA, r.h, conv, discarding)
	r.conversation(t, ctxB, conv)
	dispatchSet(t, ctxB, r.h, conv, discarding)
	other := ids.New[ids.ConversationID]()
	r.conversation(t, ctxA, other)
	dispatchSet(t, ctxA, r.h, other, map[string]any{"session_id": "session-2", "stuck_raised": true, "stuck_run_id": "run-2"})
	r.clock.Advance(time.Minute)

	ended := func(session ids.SessionID) intake.Applied {
		a, _ := r.apply(t, ctxA, intake.AssistantChange{Kind: intake.ChangeSessionEnded, Session: session})
		return a
	}
	if a := ended(dispatchSession); a != (intake.Applied{Conversation: conv}) {
		t.Errorf("applied = %+v, want only the conversation", a)
	}
	if c := dispatchConversationRow(t, ctxA, r.h, conv); c.DiscardedAt == nil || !c.DiscardedAt.Equal(r.clock.Now()) {
		t.Errorf("discarded at %v, want %v", c.DiscardedAt, r.clock.Now())
	}
	dispatchCheckStuck(t, ctxA, r.h, conv, 0, false, "")
	if got := dispatchStateOf(t, ctxA, r.h, conv); got != (dispatchView{State: intake.StateDiscarded}) {
		t.Errorf("state = %+v, want discarded", got)
	}
	if c := dispatchConversationRow(t, ctxB, r.h, conv); c.DiscardedAt != nil {
		t.Errorf("the other tenant's conversation was discarded at %v", c.DiscardedAt)
	}
	dispatchCheckStuck(t, ctxB, r.h, conv, 0, true, "run-1")

	if a := ended("session-2"); a != (intake.Applied{Conversation: other}) {
		t.Errorf("applied for a conversation not being discarded = %+v, want only the conversation", a)
	}
	if c := dispatchConversationRow(t, ctxA, r.h, other); c.DiscardedAt != nil {
		t.Errorf("a conversation not being discarded was discarded at %v", c.DiscardedAt)
	}
	dispatchCheckStuck(t, ctxA, r.h, other, 0, true, "run-2")
	if a := ended("session-unknown"); a != (intake.Applied{}) {
		t.Errorf("applied for an unknown session = %+v, want nothing", a)
	}
	dispatchCheckNoCallsOut(t, r)
}
