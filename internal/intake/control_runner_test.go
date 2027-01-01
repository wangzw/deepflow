package intake_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

const (
	controlRegister = "control_register_project"
	controlWithdraw = "control_withdraw_requirement"
)

var controlNow = time.Date(2026, 5, 2, 10, 0, 0, 0, time.UTC)

// controlWordsRead is one read controlWords received.
type controlWordsRead struct {
	Conversation ids.ConversationID
	Run          ids.RunID
	InTx         bool
}

// controlWords answers the programmed texts in turn, repeating the last, after
// running hook with the transaction it was given; an error of hook is
// returned. It records every read.
type controlWords struct {
	mu    sync.Mutex
	texts []string
	hook  func(tx *gorm.DB) error
	reads []controlWordsRead
}

func (w *controlWords) read(_ context.Context, tx *gorm.DB, conv ids.ConversationID, run ids.RunID) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, inTx := tx.Statement.ConnPool.(gorm.TxCommitter)
	w.reads = append(w.reads, controlWordsRead{Conversation: conv, Run: run, InTx: inTx})
	if w.hook != nil {
		if err := w.hook(tx); err != nil {
			return "", err
		}
	}
	if len(w.texts) == 0 {
		return "", nil
	}
	text := w.texts[0]
	if len(w.texts) > 1 {
		w.texts = w.texts[1:]
	}
	return text, nil
}

func (w *controlWords) answer(texts ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.texts = texts
}

func (w *controlWords) readCalls() []controlWordsRead {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]controlWordsRead(nil), w.reads...)
}

// controlInvokes is a provider that answers reply or err after running during,
// and records every origin it received.
type controlInvokes struct {
	reply   intake.ControlReply
	err     error
	during  func(ctx context.Context)
	origins []intake.ControlOrigin
}

func (v *controlInvokes) invoke(ctx context.Context, o intake.ControlOrigin) (intake.ControlReply, error) {
	v.origins = append(v.origins, o)
	if v.during != nil {
		v.during(ctx)
	}
	return v.reply, v.err
}

// controlRig is the real runner over SQLite with controlWords, a counting
// change sequence and a manual clock.
type controlRig struct {
	h     *gorm.DB
	seq   *intake.ControlSeq
	words *controlWords
	run   func(ctx context.Context, c intake.Caller, call intake.ControlCall) (intake.ControlRecord, error)
}

func newControlRig(t *testing.T) *controlRig {
	t.Helper()
	rig := &controlRig{h: openIntakeDB(t), seq: &intake.ControlSeq{}, words: &controlWords{}}
	r := intake.NewControlRunner(rig.h, rig.seq, clocktest.New(controlNow), rig.words.read)
	rig.run = func(ctx context.Context, c intake.Caller, call intake.ControlCall) (intake.ControlRecord, error) {
		return intake.RunControl(ctx, r, c, call)
	}
	return rig
}

func controlConversation(t *testing.T, ctx context.Context, h *gorm.DB, discardRequested, discarded *time.Time) ids.ConversationID {
	t.Helper()
	conv := ids.New[ids.ConversationID]()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Create(&intake.ConversationRow{
			ID: string(conv), CreateKey: "create-" + string(conv), CreatedAt: born, ActiveAt: born,
			DiscardRequestedAt: discardRequested, DiscardedAt: discarded,
		}).Error
	})
	return conv
}

func controlCaller(id tenant.ID, conv ids.ConversationID) intake.Caller {
	return intake.Caller{
		Run: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](),
		Kind: intake.SessionKindAssistant, Conversation: conv, Tenant: id,
	}
}

func controlCallOf(key, control, target string, keyed bool, v *controlInvokes) intake.ControlCall {
	return intake.ControlCall{Key: key, Control: control, Target: target, Keyed: keyed, Invoke: v.invoke}
}

func controlRows(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) []intake.EntryRow {
	t.Helper()
	var rows []intake.EntryRow
	if err := h.WithContext(ctx).Where("conversation_id = ? AND kind = ?", string(conv), string(intake.EntryControl)).
		Order("no").Find(&rows).Error; err != nil {
		t.Fatalf("read control entries of %s: %v", conv, err)
	}
	return rows
}

func controlOnlyRow(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) intake.EntryRow {
	t.Helper()
	rows := controlRows(t, ctx, h, conv)
	if len(rows) != 1 {
		t.Fatalf("control entries of %s = %+v, want one", conv, rows)
	}
	return rows[0]
}

func controlWantSettled(t *testing.T, row intake.EntryRow, outcome intake.ControlOutcome, reason string) {
	t.Helper()
	settled := outcome != intake.ControlPending
	if row.Outcome != string(outcome) || row.Reason != reason || row.Settled != settled {
		t.Fatalf("entry %d outcome %q reason %q settled %v, want %q %q %v",
			row.No, row.Outcome, row.Reason, row.Settled, outcome, reason, settled)
	}
}

// TestControlSkeletonAttachesVerbatimWords checks that the words of the run
// are stored and handed over exactly as the words reader returned them, that
// they are read inside the registering transaction, and that a repeated call
// keeps the first words.
func TestControlSkeletonAttachesVerbatimWords(t *testing.T) {
	applied := intake.ControlReply{Outcome: intake.ControlApplied}

	t.Run("written as given", func(t *testing.T) {
		rig := newControlRig(t)
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		c := controlCaller(tenantA, conv)
		said := []string{"  register it\n\n[from conversation c-2]\nand then — tell me \t\n", ""}
		for i, text := range said {
			rig.words.answer(text)
			v := &controlInvokes{reply: applied}
			rec, err := rig.run(ctx, c, controlCallOf("k"+strconv.Itoa(i), controlRegister, "/srv/p", true, v))
			if err != nil {
				t.Fatalf("run with words %q: %v", text, err)
			}
			if row := storedRow(t, ctx, rig.h, conv, rec.Entry); row.Words != text || row.Text != "" {
				t.Fatalf("stored words %q text %q, want words %q and no text", row.Words, row.Text, text)
			}
			if len(v.origins) != 1 || v.origins[0].Words != text {
				t.Fatalf("origins %+v, want one with words %q", v.origins, text)
			}
		}
		reads := rig.words.readCalls()
		if len(reads) != 2 {
			t.Fatalf("words read %d times, want 2", len(reads))
		}
		for _, r := range reads {
			if r.Conversation != conv || r.Run != c.Run {
				t.Fatalf("words read for %s run %s, want %s run %s", r.Conversation, r.Run, conv, c.Run)
			}
		}
	})

	t.Run("read inside the registering transaction", func(t *testing.T) {
		rig := newControlRig(t)
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		c := controlCaller(tenantA, conv)
		boom := errors.New("words unavailable")
		rig.words.answer("the words")
		rig.words.hook = func(tx *gorm.DB) error {
			if err := tx.Create(&intake.PositionRow{Source: "words-probe", Position: "1", UpdatedAt: born}).Error; err != nil {
				return err
			}
			return boom
		}
		v := &controlInvokes{reply: applied}
		if _, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/p", true, v)); !errors.Is(err, boom) {
			t.Fatalf("run with failing words = %v, want %v", err, boom)
		}
		if n := countRows(t, ctx, rig.h, &intake.PositionRow{}); n != 0 || len(controlRows(t, ctx, rig.h, conv)) != 0 || len(v.origins) != 0 || intake.ControlBumps(rig.seq) != 0 {
			t.Fatalf("after failing words: %d probe rows, %d entries, %d invocations, %d bumps; want none",
				n, len(controlRows(t, ctx, rig.h, conv)), len(v.origins), intake.ControlBumps(rig.seq))
		}

		rig.words.hook = func(tx *gorm.DB) error {
			return tx.Create(&intake.PositionRow{Source: "words-probe", Position: "2", UpdatedAt: born}).Error
		}
		if _, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/p", true, v)); err != nil {
			t.Fatalf("run: %v", err)
		}
		if n := countRows(t, ctx, rig.h, &intake.PositionRow{}); n != 1 || controlOnlyRow(t, ctx, rig.h, conv).Words != "the words" {
			t.Fatalf("after the run: %d probe rows, want the probe committed with the entry", n)
		}
		for _, r := range rig.words.readCalls() {
			if !r.InTx {
				t.Fatal("words were read outside a transaction")
			}
		}
	})

	t.Run("a repeated call keeps the first words", func(t *testing.T) {
		rig := newControlRig(t)
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		c := controlCaller(tenantA, conv)
		rig.words.answer("first words", "later words")
		v := &controlInvokes{reply: intake.ControlReply{Outcome: intake.ControlPending}}
		first, err := rig.run(ctx, c, controlCallOf("k1", controlWithdraw, "r-1", true, v))
		if err != nil {
			t.Fatalf("first run: %v", err)
		}
		again, err := rig.run(ctx, c, controlCallOf("k1", controlWithdraw, "r-1", true, v))
		if err != nil {
			t.Fatalf("repeated run: %v", err)
		}
		if again.Entry != first.Entry || controlOnlyRow(t, ctx, rig.h, conv).Words != "first words" {
			t.Fatalf("repeated call: entry %d of %d, stored words %q; want the first entry with the first words",
				again.Entry, first.Entry, controlOnlyRow(t, ctx, rig.h, conv).Words)
		}
		if len(v.origins) != 2 || v.origins[1].Words != "first words" {
			t.Fatalf("origins %+v, want the first words twice", v.origins)
		}
		if n := len(rig.words.readCalls()); n != 1 {
			t.Fatalf("words read %d times, want once", n)
		}
	})
}

// TestControlSkeletonRegistersBeforeInvoking checks that the pending entry is
// committed before the provider is called, that a final reply settles it with
// the reason and a pending one leaves it pending, with one bump per committed
// change.
func TestControlSkeletonRegistersBeforeInvoking(t *testing.T) {
	cases := []struct {
		name    string
		control string
		reply   intake.ControlReply
		bumps   int
		reason  string
	}{
		{name: "applied", control: controlRegister, reply: intake.ControlReply{Outcome: intake.ControlApplied}, bumps: 2},
		{name: "not applied", control: controlRegister, reply: intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "no such directory"}, bumps: 2, reason: "no such directory"},
		{name: "pending", control: controlWithdraw, reply: intake.ControlReply{Outcome: intake.ControlPending, Reason: "ignored"}, bumps: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newControlRig(t)
			ctx := inTenant(t, tenantA)
			conv := controlConversation(t, ctx, rig.h, nil, nil)
			c := controlCaller(tenantA, conv)
			rig.words.answer("the words")
			var seen []intake.EntryRow
			v := &controlInvokes{reply: tc.reply, during: func(ctx context.Context) {
				if err := dbtx.ReadOnly(ctx, rig.h, nil, func(tx *gorm.DB) error {
					return tx.Where("conversation_id = ? AND kind = ?", string(conv), string(intake.EntryControl)).Find(&seen).Error
				}); err != nil {
					t.Errorf("read while invoked: %v", err)
				}
			}}
			rec, err := rig.run(ctx, c, controlCallOf("k1", tc.control, "/srv/p", true, v))
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if len(seen) != 1 || seen[0].Outcome != string(intake.ControlPending) || seen[0].Settled || seen[0].Words != "the words" || seen[0].RunID != string(c.Run) {
				t.Fatalf("entries seen while invoked = %+v, want one pending entry of the run with its words", seen)
			}
			outcome := tc.reply.Outcome
			if rec != (intake.ControlRecord{Entry: intake.EntryNo(seen[0].No), Outcome: outcome, Reason: tc.reason}) {
				t.Fatalf("record = %+v, want entry %d %q %q", rec, seen[0].No, outcome, tc.reason)
			}
			controlWantSettled(t, controlOnlyRow(t, ctx, rig.h, conv), outcome, tc.reason)
			if got := intake.ControlBumps(rig.seq); got != tc.bumps {
				t.Fatalf("bumps = %d, want %d", got, tc.bumps)
			}
		})
	}
}

// TestControlSkeletonIdempotentPerConversation checks that a key names one
// control entry per conversation, that a repeat is forwarded with the same
// scoped key, that reusing a key for another control or target is refused,
// and that a settled entry of an unkeyed provider is not forwarded again.
func TestControlSkeletonIdempotentPerConversation(t *testing.T) {
	rig := newControlRig(t)
	ctx := inTenant(t, tenantA)
	conv1 := controlConversation(t, ctx, rig.h, nil, nil)
	conv2 := controlConversation(t, ctx, rig.h, nil, nil)
	c1, c2 := controlCaller(tenantA, conv1), controlCaller(tenantA, conv2)
	rig.words.answer("the words")
	v := &controlInvokes{reply: intake.ControlReply{Outcome: intake.ControlApplied}}

	first, err := rig.run(ctx, c1, controlCallOf("k1", controlRegister, "/srv/p", true, v))
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	again, err := rig.run(ctx, c1, controlCallOf("k1", controlRegister, "/srv/p", true, v))
	if err != nil {
		t.Fatalf("repeated run: %v", err)
	}
	if again != first || len(controlRows(t, ctx, rig.h, conv1)) != 1 {
		t.Fatalf("repeat = %+v of %+v with %d entries, want the same single entry", again, first, len(controlRows(t, ctx, rig.h, conv1)))
	}
	scoped1 := ids.IdempotencyKey(string(conv1) + ":k1")
	if len(v.origins) != 2 || v.origins[0].Key != scoped1 || v.origins[1].Key != scoped1 || v.origins[1].Conversation != conv1 {
		t.Fatalf("origins %+v, want two with key %s", v.origins, scoped1)
	}
	if got := intake.ControlBumps(rig.seq); got != 2 {
		t.Fatalf("bumps = %d, want 2 (the repeat changed nothing)", got)
	}

	if _, err = rig.run(ctx, c2, controlCallOf("k1", controlRegister, "/srv/p", true, v)); err != nil {
		t.Fatalf("run in another conversation: %v", err)
	}
	if len(controlRows(t, ctx, rig.h, conv2)) != 1 || len(controlRows(t, ctx, rig.h, conv1)) != 1 {
		t.Fatal("the same key in another conversation did not make an entry of its own")
	}
	if got := v.origins[2].Key; got != ids.IdempotencyKey(string(conv2)+":k1") {
		t.Fatalf("scoped key in the other conversation = %s", got)
	}

	invoked := len(v.origins)
	for _, call := range []intake.ControlCall{
		controlCallOf("k1", controlWithdraw, "/srv/p", true, v),
		controlCallOf("k1", controlRegister, "/srv/q", true, v),
		controlCallOf("bad key", controlRegister, "/srv/p", true, v),
	} {
		if _, err = rig.run(ctx, c1, call); !errors.Is(err, intake.ErrInvalidRequest) || !strings.Contains(err.Error(), "key") {
			t.Fatalf("run %s at %s with key %q = %v, want ErrInvalidRequest naming the key", call.Control, call.Target, call.Key, err)
		}
	}
	if len(v.origins) != invoked || len(controlRows(t, ctx, rig.h, conv1)) != 1 {
		t.Fatal("a refused call was forwarded or recorded")
	}

	unkeyed, err := rig.run(ctx, c1, controlCallOf("k2", controlRegister, "/srv/p", false, v))
	if err != nil {
		t.Fatalf("unkeyed run: %v", err)
	}
	invoked = len(v.origins)
	v.reply = intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "changed its mind"}
	repeat, err := rig.run(ctx, c1, controlCallOf("k2", controlRegister, "/srv/p", false, v))
	if err != nil {
		t.Fatalf("repeated unkeyed run: %v", err)
	}
	if repeat != unkeyed || repeat.Outcome != intake.ControlApplied || len(v.origins) != invoked {
		t.Fatalf("repeated unkeyed run = %+v, invocations %d; want %+v without invoking", repeat, len(v.origins)-invoked, unkeyed)
	}
}

// TestControlSkeletonKeyConflictNamesNoTarget checks that refusing a key
// already used for another target names the key and the control but neither
// target, which for register-project are host directories.
func TestControlSkeletonKeyConflictNamesNoTarget(t *testing.T) {
	rig := newControlRig(t)
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, rig.h, nil, nil)
	c := controlCaller(tenantA, conv)
	v := &controlInvokes{reply: intake.ControlReply{Outcome: intake.ControlApplied}}
	if _, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/x", true, v)); err != nil {
		t.Fatalf("first run: %v", err)
	}
	_, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/other", true, v))
	if !errors.Is(err, intake.ErrInvalidRequest) {
		t.Fatalf("run with the key at another directory = %v, want ErrInvalidRequest", err)
	}
	text := err.Error()
	if strings.Contains(text, "/srv/x") || strings.Contains(text, "/srv/other") {
		t.Fatalf("error %q names a directory", text)
	}
	if !strings.Contains(text, "k1") || !strings.Contains(text, controlRegister) {
		t.Fatalf("error %q does not name the key and the control", text)
	}
}

// TestControlSkeletonKeepsFinalOutcome checks that a failed forwarding leaves
// the entry pending for a retry, and that an outcome another writer stored
// while the provider ran is neither overwritten nor hidden by the reply.
func TestControlSkeletonKeepsFinalOutcome(t *testing.T) {
	t.Run("invoke error", func(t *testing.T) {
		rig := newControlRig(t)
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		c := controlCaller(tenantA, conv)
		boom := errors.New("flow unavailable")
		v := &controlInvokes{err: boom}
		if _, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/p", true, v)); !errors.Is(err, boom) {
			t.Fatalf("run = %v, want %v", err, boom)
		}
		controlWantSettled(t, controlOnlyRow(t, ctx, rig.h, conv), intake.ControlPending, "")
		v.err, v.reply = nil, intake.ControlReply{Outcome: intake.ControlApplied}
		rec, err := rig.run(ctx, c, controlCallOf("k1", controlRegister, "/srv/p", true, v))
		if err != nil || rec.Outcome != intake.ControlApplied {
			t.Fatalf("retry = %+v, %v; want applied", rec, err)
		}
		controlWantSettled(t, controlOnlyRow(t, ctx, rig.h, conv), intake.ControlApplied, "")
	})

	for _, reply := range []intake.ControlReply{
		{Outcome: intake.ControlApplied},
		{Outcome: intake.ControlPending},
	} {
		t.Run("settled elsewhere, reply "+string(reply.Outcome), func(t *testing.T) {
			rig := newControlRig(t)
			ctx := inTenant(t, tenantA)
			conv := controlConversation(t, ctx, rig.h, nil, nil)
			c := controlCaller(tenantA, conv)
			v := &controlInvokes{reply: reply, during: func(ctx context.Context) {
				no := intake.EntryNo(controlOnlyRow(t, ctx, rig.h, conv).No)
				outcome, reason, settled := string(intake.ControlNotApplied), "refused by the result stream", true
				commit(t, ctx, rig.h, func(tx *gorm.DB) error {
					_, err := intake.UpdateEntry(ctx, tx, conv, no, intake.EntryChange{Outcome: &outcome, Reason: &reason, Settled: &settled})
					return err
				})
			}}
			rec, err := rig.run(ctx, c, controlCallOf("k1", controlWithdraw, "r-1", true, v))
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if rec.Outcome != intake.ControlNotApplied || rec.Reason != "refused by the result stream" {
				t.Fatalf("record = %+v, want the outcome stored by the other writer", rec)
			}
			controlWantSettled(t, controlOnlyRow(t, ctx, rig.h, conv), intake.ControlNotApplied, "refused by the result stream")
			if got := intake.ControlBumps(rig.seq); got != 1 {
				t.Fatalf("bumps = %d, want 1 (the reply changed nothing)", got)
			}
		})
	}
}

// TestControlSkeletonRefusesInvalidReply checks that a reply flow's contract
// does not allow is a failure of run that leaves the entry pending for a
// retry with the same key.
func TestControlSkeletonRefusesInvalidReply(t *testing.T) {
	refused := func(t *testing.T, control string, reply intake.ControlReply) {
		t.Helper()
		rig := newControlRig(t)
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		c := controlCaller(tenantA, conv)
		v := &controlInvokes{reply: reply}
		rec, err := rig.run(ctx, c, controlCallOf("k1", control, "/srv/p", true, v))
		if err == nil || errors.Is(err, intake.ErrInvalidRequest) {
			t.Fatalf("run with reply %+v = %+v, %v; want a failure that does not blame the request", reply, rec, err)
		}
		controlWantSettled(t, controlOnlyRow(t, ctx, rig.h, conv), intake.ControlPending, "")
		if got := intake.ControlBumps(rig.seq); got != 1 {
			t.Fatalf("bumps = %d, want 1 (only the registration)", got)
		}
		v.reply = intake.ControlReply{Outcome: intake.ControlApplied}
		if rec, err = rig.run(ctx, c, controlCallOf("k1", control, "/srv/p", true, v)); err != nil || rec.Outcome != intake.ControlApplied {
			t.Fatalf("retry = %+v, %v; want applied", rec, err)
		}
	}

	t.Run("an outcome other than applied, not applied or pending", func(t *testing.T) {
		for _, outcome := range []intake.ControlOutcome{"", "done"} {
			refused(t, controlWithdraw, intake.ControlReply{Outcome: outcome, Reason: "why"})
		}
	})
	t.Run("not applied without a reason", func(t *testing.T) {
		for _, reason := range []string{"", " \n\t"} {
			refused(t, controlWithdraw, intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: reason})
		}
	})
	t.Run("pending reply to register a project", func(t *testing.T) {
		refused(t, controlRegister, intake.ControlReply{Outcome: intake.ControlPending})
	})
	t.Run("pending reply to mark an anomaly as known", func(t *testing.T) {
		refused(t, "control_mark_known", intake.ControlReply{Outcome: intake.ControlPending})
	})
}

// TestControlSkeletonRefusesDiscardedConversation checks that a conversation
// being or already discarded, and a caller without a conversation, get no
// entry and no forwarding.
func TestControlSkeletonRefusesDiscardedConversation(t *testing.T) {
	rig := newControlRig(t)
	ctx := inTenant(t, tenantA)
	at := born.Add(time.Hour)
	discarding := controlConversation(t, ctx, rig.h, &at, nil)
	discarded := controlConversation(t, ctx, rig.h, &at, &at)
	v := &controlInvokes{reply: intake.ControlReply{Outcome: intake.ControlApplied}}
	for _, conv := range []ids.ConversationID{discarding, discarded} {
		if _, err := rig.run(ctx, controlCaller(tenantA, conv), controlCallOf("k1", controlRegister, "/srv/p", true, v)); !errors.Is(err, intake.ErrConversationDiscarded) {
			t.Fatalf("run in %s = %v, want ErrConversationDiscarded", conv, err)
		}
		if n := len(controlRows(t, ctx, rig.h, conv)); n != 0 {
			t.Fatalf("%d entries in %s, want none", n, conv)
		}
	}
	if _, err := rig.run(ctx, controlCaller(tenantA, ""), controlCallOf("k1", controlRegister, "/srv/p", true, v)); !errors.Is(err, intake.ErrNotAssistant) {
		t.Fatalf("run without a conversation = %v, want ErrNotAssistant", err)
	}
	if len(v.origins) != 0 || len(rig.words.readCalls()) != 0 || intake.ControlBumps(rig.seq) != 0 {
		t.Fatalf("a refused call was forwarded (%d), read words (%d) or bumped (%d)",
			len(v.origins), len(rig.words.readCalls()), intake.ControlBumps(rig.seq))
	}
}

// TestControlSkeletonTenantIsolation checks that a caller cannot record a
// control in another tenant's conversation.
func TestControlSkeletonTenantIsolation(t *testing.T) {
	rig := newControlRig(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	conv := controlConversation(t, ctxA, rig.h, nil, nil)
	v := &controlInvokes{reply: intake.ControlReply{Outcome: intake.ControlApplied}}
	if _, err := rig.run(ctxB, controlCaller(tenantB, conv), controlCallOf("k1", controlRegister, "/srv/p", true, v)); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Fatalf("run from tenant B = %v, want ErrConversationNotFound", err)
	}
	for _, ctx := range []context.Context{ctxA, ctxB} {
		if n := countRows(t, ctx, rig.h, &intake.EntryRow{}); n != 0 {
			t.Fatalf("%d entries after the refused call, want none", n)
		}
	}
	if len(v.origins) != 0 {
		t.Fatal("the refused call was forwarded")
	}
}

// TestControlToolEndToEnd checks control_register_project over HTTP with the
// real runner: the entry it records and the reply, and that a repeat returns
// the same entry.
func TestControlToolEndToEnd(t *testing.T) {
	h := openIntakeDB(t)
	seq := &intake.ControlSeq{}
	w := &controlWords{texts: []string{"please register /srv/p"}}
	r := intake.NewControlRunner(h, seq, clocktest.New(controlNow), w.read)
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, h, nil, nil)
	c := controlCaller(tenantA, conv)
	project := ids.New[ids.ProjectID]()
	f := intake.NewControlFlow(intake.ControlReply{Outcome: intake.ControlApplied}, project, "git@example.com:p.git")
	tl := intake.RegisterProjectControl(c, r, f)

	gin.SetMode(gin.TestMode)
	d := tl.Operation.Descriptor()
	router := gin.New()
	router.Handle(d.Method, d.Path, tl.Handler)
	call := func() map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(ctx, d.Method, d.Path, strings.NewReader(`{"key":"k1","directory":"/srv/p"}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
		out := map[string]any{}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("body %q: %v", rec.Body, err)
		}
		return out
	}

	first := call()
	row := controlOnlyRow(t, ctx, h, conv)
	if row.Key != "k1" || row.Control != controlRegister || row.Target != "/srv/p" || row.Words != "please register /srv/p" ||
		row.RunID != string(c.Run) || row.Text != "" || !row.CreatedAt.Equal(controlNow) {
		t.Fatalf("entry = %+v", row)
	}
	controlWantSettled(t, row, intake.ControlApplied, "")
	if first["entry"] != float64(row.No) || first["outcome"] != string(intake.ControlApplied) ||
		first["project"] != string(project) || first["remote"] != "git@example.com:p.git" {
		t.Fatalf("output = %v", first)
	}
	wantOrigin := intake.ControlOrigin{Key: ids.IdempotencyKey(string(conv) + ":k1"), Conversation: conv, Words: "please register /srv/p"}
	if calls := intake.ControlFlowCalls(f); len(calls) != 1 || calls[0].Method != "RegisterProject" || calls[0].Origin != wantOrigin || calls[0].Args[0] != "/srv/p" {
		t.Fatalf("flow calls = %+v, want RegisterProject with %+v", calls, wantOrigin)
	}

	second := call()
	if second["entry"] != first["entry"] || len(controlRows(t, ctx, h, conv)) != 1 {
		t.Fatalf("repeat = %v, want entry %v and no new entry", second, first["entry"])
	}
	if calls := intake.ControlFlowCalls(f); len(calls) != 2 || calls[1].Origin != wantOrigin {
		t.Fatalf("flow calls after the repeat = %+v", calls)
	}
}
