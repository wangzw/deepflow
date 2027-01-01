package intake_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// tellBumps counts bumps and runs probe, when set, before each.
type tellBumps struct {
	n     int
	probe func()
}

func (b *tellBumps) Bump() {
	if b.probe != nil {
		b.probe()
	}
	b.n++
}

// tellConv registers a conversation with session in the tenant of ctx; mark,
// when not nil, adjusts the row first.
func tellConv(t *testing.T, ctx context.Context, h *gorm.DB, session ids.SessionID, mark func(*intake.ConversationRow)) ids.ConversationID {
	t.Helper()
	conv := ids.New[ids.ConversationID]()
	row := intake.ConversationRow{ID: string(conv), CreateKey: "create-" + string(conv), SessionID: string(session), CreatedAt: born, ActiveAt: born}
	if mark != nil {
		mark(&row)
	}
	commit(t, ctx, h, func(tx *gorm.DB) error { return tx.Create(&row).Error })
	return conv
}

func tellRows(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) []intake.EntryRow {
	t.Helper()
	var rows []intake.EntryRow
	if err := h.WithContext(ctx).Where("conversation_id = ?", string(conv)).Order("no").Find(&rows).Error; err != nil {
		t.Fatalf("read entries of %s: %v", conv, err)
	}
	return rows
}

// TestTellAssistantRegistersInTargetConversation checks that the forwarded
// words, the acceptance and the tell commit together, and that the wake and
// the bump follow the commit.
func TestTellAssistantRegistersInTargetConversation(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	caller := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	target := ids.New[ids.SessionID]()
	targetConv := tellConv(t, ctx, h, target, nil)

	var (
		d      intake.TellDispatcher
		bumps  tellBumps
		events []string
	)
	committed := func(event string) {
		events = append(events, event)
		n := len(d.Accepts())
		if c, w := len(tellRows(t, ctx, h, caller)), len(tellRows(t, ctx, h, targetConv)); c != n || w != n {
			t.Errorf("at %s: %d tells and %d forwarded words committed, want %d of each", event, c, w, n)
		}
	}
	d.OnWake = func(ids.ConversationID) { committed("wake") }
	bumps.probe = func() { committed("bump") }
	d.OnAccept = func(tx *gorm.DB, conv ids.ConversationID, no intake.EntryNo) {
		var row intake.EntryRow
		if err := tx.Where("conversation_id = ? AND no = ?", string(conv), int64(no)).Take(&row).Error; err != nil {
			t.Errorf("accept's transaction lacks the forwarded entry %s/%d: %v", conv, no, err)
		}
	}
	tell := func(key, text string) (intake.Entry, error) {
		return intake.TellAssistant(ctx, h, &d, &bumps, intake.TellAssistantRequest{
			From: caller, Key: key, Target: target, Text: text, At: born.Add(time.Minute),
		})
	}

	outcomes := []struct {
		key    string
		answer func()
		want   intake.TellOutcome
	}{
		{"k-1", d.AnswerDeliver, intake.TellDelivered},
		{"k-2", d.AnswerResume, intake.TellHandedToEngine},
	}
	for i, c := range outcomes {
		c.answer()
		text := "please rebase " + c.key
		got, err := tell(c.key, text)
		if err != nil {
			t.Fatalf("tell %s: %v", c.key, err)
		}
		if got.Kind != intake.EntryTell || got.Tell == nil || !got.Settled || got.Text != text ||
			got.Tell.Key != c.key || got.Tell.Session != target || got.Tell.Outcome != c.want || got.Tell.Reason != "" {
			t.Errorf("tell %s = %+v %+v, want a settled %s tell of %q to %s", c.key, got, got.Tell, c.want, text, target)
		}
		words := tellRows(t, ctx, h, targetConv)
		if len(words) != i+1 {
			t.Fatalf("target entries after %s = %d, want %d", c.key, len(words), i+1)
		}
		w := words[i]
		if w.Kind != string(intake.EntryUser) || w.Key != string(caller)+":"+c.key || w.FromConversationID != string(caller) ||
			w.Text != text || w.Delivery != string(intake.DeliveryReceived) {
			t.Errorf("forwarded words = %+v, want user words %q keyed %s:%s from %s", w, text, caller, c.key, caller)
		}
		if tells := tellRows(t, ctx, h, caller); len(tells) != i+1 || tells[i].No != int64(got.No) {
			t.Errorf("caller entries after %s = %+v, want the tell as number %d", c.key, tells, got.No)
		}
		calls := d.Accepts()
		if len(calls) != i+1 || calls[i].Tx == nil || calls[i].Conv != targetConv || calls[i].No != intake.EntryNo(w.No) {
			t.Errorf("accept calls = %+v, want call %d for %s/%d in a transaction", calls, i+1, targetConv, w.No)
		}
		if wakes := d.Wakes(); len(wakes) != i+1 || wakes[i] != targetConv || bumps.n != i+1 {
			t.Errorf("after %s: wakes %v, bumps %d; want %d of each for %s", c.key, wakes, bumps.n, i+1, targetConv)
		}
	}
	if want := []string{"wake", "bump", "wake", "bump"}; !slices.Equal(events, want) {
		t.Errorf("events after commit = %v, want %v", events, want)
	}

	errAccept := errors.New("accept failed")
	d.AnswerError(errAccept)
	if _, err := tell("k-3", "refused"); !errors.Is(err, errAccept) {
		t.Errorf("tell with a failing accept: error %v, want %v", err, errAccept)
	}
	if c, w := len(tellRows(t, ctx, h, caller)), len(tellRows(t, ctx, h, targetConv)); c != 2 || w != 2 {
		t.Errorf("entries after a failing accept = %d tells, %d words; want 2 and 2", c, w)
	}
	if n := len(d.Accepts()); n != 3 || len(d.Wakes()) != 2 || bumps.n != 2 {
		t.Errorf("after a failing accept: %d accepts, %d wakes, %d bumps; want 3, 2, 2", n, len(d.Wakes()), bumps.n)
	}

	d.AnswerResume()
	again, err := tell("k-1", "said again")
	if err != nil {
		t.Fatalf("repeated tell: %v", err)
	}
	if again.Text != "please rebase k-1" || again.Tell == nil || again.Tell.Outcome != intake.TellDelivered {
		t.Errorf("repeated tell = %+v %+v, want the first delivered tell", again, again.Tell)
	}
	if n := len(d.Accepts()); n != 3 || len(d.Wakes()) != 2 || bumps.n != 2 || len(tellRows(t, ctx, h, targetConv)) != 2 {
		t.Errorf("a repeated tell accepted, woke, bumped or forwarded again: %d accepts, %d wakes, %d bumps", n, len(d.Wakes()), bumps.n)
	}

	var row intake.ConversationRow
	if err := h.WithContext(ctx).Where("id = ?", string(targetConv)).Take(&row).Error; err != nil || !row.ActiveAt.Equal(born) {
		t.Errorf("target active_at = %v (%v), want %v unchanged", row.ActiveAt, err, born)
	}
}

// TestTellAssistantEndedWhenTargetDiscarded checks that a target conversation
// being or already discarded ends the tell and receives nothing.
func TestTellAssistantEndedWhenTargetDiscarded(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	at := born.Add(time.Hour)

	cases := []struct {
		name   string
		mark   func(*intake.ConversationRow)
		reason string
	}{
		{"discarding", func(r *intake.ConversationRow) { r.DiscardRequestedAt = &at }, "is being discarded"},
		{"discarded", func(r *intake.ConversationRow) { r.DiscardRequestedAt, r.DiscardedAt = &at, &at }, "has been discarded"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			caller := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
			target := ids.New[ids.SessionID]()
			targetConv := tellConv(t, ctx, h, target, c.mark)
			var (
				d     intake.TellDispatcher
				bumps tellBumps
			)
			got, err := intake.TellAssistant(ctx, h, &d, &bumps, intake.TellAssistantRequest{
				From: caller, Key: "k-1", Target: target, Text: "are you there", At: at,
			})
			if err != nil {
				t.Fatalf("tell: %v", err)
			}
			if got.Tell == nil || got.Tell.Outcome != intake.TellEnded || !got.Settled ||
				!strings.Contains(got.Tell.Reason, string(targetConv)) || !strings.Contains(got.Tell.Reason, c.reason) {
				t.Errorf("tell = %+v %+v, want a settled ended tell whose reason says %s %q", got, got.Tell, targetConv, c.reason)
			}
			if rows := tellRows(t, ctx, h, caller); len(rows) != 1 || rows[0].Outcome != string(intake.TellEnded) || !rows[0].Settled {
				t.Errorf("caller entries = %+v, want one settled ended tell", rows)
			}
			if rows := tellRows(t, ctx, h, targetConv); len(rows) != 0 {
				t.Errorf("target entries = %+v, want none", rows)
			}
			if len(d.Accepts()) != 0 || len(d.Wakes()) != 0 || bumps.n != 1 {
				t.Errorf("%d accepts, %d wakes, %d bumps; want 0, 0, 1", len(d.Accepts()), len(d.Wakes()), bumps.n)
			}
		})
	}
}

// TestTellAssistantTenantIsolation checks that an assistant session is found
// only in its own tenant.
func TestTellAssistantTenantIsolation(t *testing.T) {
	h := openIntakeDB(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	target := ids.New[ids.SessionID]()
	targetConv := tellConv(t, ctxA, h, target, nil)
	callerB := tellConv(t, ctxB, h, ids.New[ids.SessionID](), nil)

	var (
		d     intake.TellDispatcher
		bumps tellBumps
	)
	req := intake.TellAssistantRequest{From: callerB, Key: "k-1", Target: target, Text: "hello", At: born}
	if _, err := intake.TellAssistant(ctxB, h, &d, &bumps, req); !errors.Is(err, intake.ErrInvalidRequest) {
		t.Errorf("tell from the other tenant: error %v, want %v", err, intake.ErrInvalidRequest)
	}
	if n := countRows(t, tenant.CrossTenant(context.Background()), h, &intake.EntryRow{}); n != 0 {
		t.Errorf("entries of both tenants after the refused tell = %d, want 0", n)
	}
	if len(d.Accepts()) != 0 || len(d.Wakes()) != 0 || bumps.n != 0 {
		t.Errorf("refused tell: %d accepts, %d wakes, %d bumps; want none", len(d.Accepts()), len(d.Wakes()), bumps.n)
	}

	req.From = tellConv(t, ctxA, h, ids.New[ids.SessionID](), nil)
	got, err := intake.TellAssistant(ctxA, h, &d, &bumps, req)
	if err != nil || got.Tell == nil || got.Tell.Outcome != intake.TellHandedToEngine {
		t.Fatalf("tell in the target's tenant = %+v, %v; want handed to the engine", got, err)
	}
	if rows := tellRows(t, ctxA, h, targetConv); len(rows) != 1 || rows[0].FromConversationID != string(req.From) {
		t.Errorf("target entries in its tenant = %+v, want the forwarded words", rows)
	}
	if rows := tellRows(t, ctxB, h, callerB); len(rows) != 0 {
		t.Errorf("other tenant's caller entries = %+v, want none", rows)
	}
}
