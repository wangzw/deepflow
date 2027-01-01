package intake_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

const dispatchTail = "tail-1"

var dispatchNow = time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

// dispatchRig is a dispatcher over intake's tables with doubles for
// everything outside them.
type dispatchRig struct {
	h      *gorm.DB
	clock  *clocktest.Manual
	digest *intake.FakeDigester
	agent  *dispatchFakeAgent
	flow   *dispatchFakeFlow
	live   *intake.FakeLive
	seq    *intake.FakeSeq
	relay  *intake.FakeRelay
	d      *intake.Dispatcher
	// logs, when set, receives the records of the dispatchers startDispatcher
	// starts.
	logs *dispatchLogs
}

// newDispatchRig returns a rig over a database of one connection: concurrent
// transactions then wait for the connection, which a synctest bubble counts
// as blocked, not in SQLite's busy handler, whose sleep it does not.
func newDispatchRig(t *testing.T) *dispatchRig {
	t.Helper()
	h := openIntakeDB(t)
	pool, err := h.DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	pool.SetMaxOpenConns(1)
	r := &dispatchRig{
		h:      h,
		clock:  clocktest.New(dispatchNow),
		digest: intake.NewFakeDigester(dispatchTail, "digest"),
		agent:  &dispatchFakeAgent{},
		flow:   &dispatchFakeFlow{Default: intake.AssistantPolicy{Limit: 3}},
		live:   intake.NewFakeLive(),
		seq:    intake.NewFakeSeq(),
		relay:  &intake.FakeRelay{},
	}
	r.d = intake.BareDispatcher(intake.DispatchConfig{
		DB:          r.h,
		Agent:       r.agent,
		Flow:        r.flow,
		Tenants:     &dispatchFakeRoster{T: t, Tenants: []tenant.Tenant{{ID: tenantA}, {ID: tenantB}}},
		Digest:      r.digest,
		Live:        r.live,
		Relay:       r.relay,
		Seq:         r.seq,
		Clock:       r.clock,
		GlobalLimit: 3,
	})
	return r
}

// conversation registers conv in the tenant of ctx.
func (r *dispatchRig) conversation(t *testing.T, ctx context.Context, conv ids.ConversationID) {
	t.Helper()
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		return tx.Create(&intake.ConversationRow{ID: string(conv), CreateKey: "create-" + string(conv), CreatedAt: born, ActiveAt: born}).Error
	})
}

// say registers user words in conv and accepts them in the same transaction.
func (r *dispatchRig) say(t *testing.T, ctx context.Context, conv ids.ConversationID, text string) (intake.EntryNo, intake.Acceptance) {
	t.Helper()
	var (
		no  intake.EntryNo
		got intake.Acceptance
	)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		e, _, err := intake.AppendEntry(ctx, tx, words(conv, text, ""))
		if err != nil {
			return err
		}
		no = e.No
		got, err = intake.DispatchAccept(ctx, r.d, tx, conv, e.No)
		return err
	})
	return no, got
}

// endOpen ends the open row of conv as the run of session that received the
// row's entries; replied leaves the reply entry of a valid result.
func (r *dispatchRig) endOpen(t *testing.T, ctx context.Context, conv ids.ConversationID, session ids.SessionID, run ids.RunID, outcome intake.RunOutcome, replied bool) {
	t.Helper()
	open := dispatchOpenRun(t, ctx, r.h, conv)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		at := r.clock.Now()
		if err := tx.Model(&intake.RunRow{}).Where("key = ?", open.Key).Updates(map[string]any{
			"session_id": string(session), "run_id": string(run), "dispatched_at": at,
			"outcome": string(outcome), "ended_at": at,
		}).Error; err != nil {
			return err
		}
		if err := tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).
			Update("session_id", string(session)).Error; err != nil {
			return err
		}
		for _, no := range open.Words {
			if err := dispatchDeliver(ctx, tx, conv, no, run); err != nil {
				return err
			}
		}
		if replied {
			_, _, err := intake.AppendEntry(ctx, tx, intake.NewEntry{Conversation: conv, Kind: intake.EntryReply, Time: at, Text: "reply", Run: run, Settled: true})
			return err
		}
		return nil
	})
}

// dispatchDeliver records that run received user entry no.
func dispatchDeliver(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no intake.EntryNo, run ids.RunID) error {
	delivered, settled := intake.DeliveryDelivered, true
	_, err := intake.UpdateEntry(ctx, tx, conv, no, intake.EntryChange{Run: &run, Delivery: &delivered, Settled: &settled})
	return err
}

// dispatchRun is a stored row of intake_runs with its key, entries and note
// decoded.
type dispatchRun struct {
	intake.RunRow
	N     int
	Words []intake.EntryNo
	Note  intake.RunNote
}

// dispatchRuns returns the rows of conv in the tenant of ctx by attempt.
func dispatchRuns(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) []dispatchRun {
	t.Helper()
	var rows []intake.RunRow
	if err := h.WithContext(ctx).Where("conversation_id = ?", string(conv)).Find(&rows).Error; err != nil {
		t.Fatalf("read runs: %v", err)
	}
	out := make([]dispatchRun, len(rows))
	for i, row := range rows {
		owner, n, err := intake.ParseRunKey(ids.IdempotencyKey(row.Key))
		if err != nil || owner != conv {
			t.Fatalf("run key %q: conversation %s, %v", row.Key, owner, err)
		}
		out[i] = dispatchRun{RunRow: row, N: n}
		if err := json.Unmarshal([]byte(row.Entries), &out[i].Words); err != nil {
			t.Fatalf("entries of %s: %v", row.Key, err)
		}
		if err := json.Unmarshal([]byte(row.Note), &out[i].Note); err != nil {
			t.Fatalf("note of %s: %v", row.Key, err)
		}
	}
	slices.SortFunc(out, func(a, b dispatchRun) int { return a.N - b.N })
	return out
}

// dispatchOpenRun returns the one row of conv without an outcome.
func dispatchOpenRun(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) dispatchRun {
	t.Helper()
	var open []dispatchRun
	for _, run := range dispatchRuns(t, ctx, h, conv) {
		if run.Outcome == "" {
			open = append(open, run)
		}
	}
	if len(open) != 1 {
		t.Fatalf("open rows of %s = %d, want 1", conv, len(open))
	}
	return open[0]
}

func dispatchConversationRow(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) intake.ConversationRow {
	t.Helper()
	var row intake.ConversationRow
	if err := h.WithContext(ctx).Where("id = ?", string(conv)).Take(&row).Error; err != nil {
		t.Fatalf("read conversation %s: %v", conv, err)
	}
	return row
}

// dispatchCheckPending fails unless user entry no waits to be sent to the
// open row's run: received, with no run, and not handed by the row.
func dispatchCheckPending(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, no intake.EntryNo) {
	t.Helper()
	row := storedRow(t, ctx, h, conv, no)
	if row.Delivery != string(intake.DeliveryReceived) || row.RunID != "" {
		t.Errorf("entry %d: delivery %q run %q, want received and no run", no, row.Delivery, row.RunID)
	}
	if open := dispatchOpenRun(t, ctx, h, conv); slices.Contains(open.Words, no) {
		t.Errorf("entry %d is handed by the open row %s", no, open.Key)
	}
}

// TestAcceptPlansStartForFirstWords checks the row planned for the first
// words of a conversation.
func TestAcceptPlansStartForFirstWords(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)

	no, got := r.say(t, ctx, conv, "hello")
	if got != intake.AcceptResume {
		t.Fatalf("accept = %v, want AcceptResume", got)
	}
	runs := dispatchRuns(t, ctx, r.h, conv)
	if len(runs) != 1 {
		t.Fatalf("rows = %d, want 1", len(runs))
	}
	run := runs[0]
	wantKey, err := intake.RunKey(conv, 1)
	if err != nil {
		t.Fatal(err)
	}
	if run.Key != string(wantKey) || run.SessionID != "" || run.RunID != "" || run.DispatchedAt != nil || run.Outcome != "" || run.EndedAt != nil {
		t.Errorf("row = %+v, want key %s, planned only", run.RunRow, wantKey)
	}
	if !slices.Equal(run.Words, []intake.EntryNo{no}) || run.DigestTo != dispatchTail || run.Note.Kind != intake.NoteFirstStart {
		t.Errorf("row hands %v to %q with note %q, want [%d] to %q with %q", run.Words, run.DigestTo, run.Note.Kind, no, dispatchTail, intake.NoteFirstStart)
	}
	if !run.PlannedAt.Equal(dispatchNow) {
		t.Errorf("planned at %v, want %v", run.PlannedAt, dispatchNow)
	}
	if c := dispatchConversationRow(t, ctx, r.h, conv); !c.ActiveAt.Equal(dispatchNow) || c.SessionID != "" {
		t.Errorf("conversation active at %v session %q, want %v and none", c.ActiveAt, c.SessionID, dispatchNow)
	}
	if n := len(intake.DigesterTailTxs(r.digest)); n != 1 {
		t.Errorf("tail calls = %d, want 1", n)
	}
	if got := intake.DispatchTenantsOf(r.d, conv); !slices.Equal(got, []tenant.ID{tenantA}) {
		t.Errorf("tenants of the conversation = %v, want [%s]", got, tenantA)
	}
}

// TestAcceptMarksWordsForActiveRun checks that words said while a row is
// open, planned or running, wait for that run and plan nothing.
func TestAcceptMarksWordsForActiveRun(t *testing.T) {
	for _, running := range []bool{false, true} {
		name := map[bool]string{false: "planned", true: "running"}[running]
		t.Run(name, func(t *testing.T) {
			r := newDispatchRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			first, _ := r.say(t, ctx, conv, "first")
			if running {
				open := dispatchOpenRun(t, ctx, r.h, conv)
				commit(t, ctx, r.h, func(tx *gorm.DB) error {
					if err := tx.Model(&intake.RunRow{}).Where("key = ?", open.Key).Updates(map[string]any{
						"session_id": "session-1", "run_id": "run-1", "dispatched_at": r.clock.Now(),
					}).Error; err != nil {
						return err
					}
					return dispatchDeliver(ctx, tx, conv, first, "run-1")
				})
			}
			r.clock.Advance(time.Minute)

			second, got := r.say(t, ctx, conv, "second")
			if got != intake.AcceptDeliver {
				t.Fatalf("accept = %v, want AcceptDeliver", got)
			}
			if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || !slices.Equal(runs[0].Words, []intake.EntryNo{first}) {
				t.Errorf("rows = %+v, want the one row handing [%d]", runs, first)
			}
			dispatchCheckPending(t, ctx, r.h, conv, second)
			if c := dispatchConversationRow(t, ctx, r.h, conv); !c.ActiveAt.Equal(r.clock.Now()) {
				t.Errorf("active at %v, want %v", c.ActiveAt, r.clock.Now())
			}
			if n := len(intake.DigesterTailTxs(r.digest)); n != 1 {
				t.Errorf("tail calls = %d, want 1", n)
			}
		})
	}
}

// TestAcceptPlansResumeWithUnansweredWords checks that a resume hands every
// user entry no valid result answered, in order, and none that one did.
func TestAcceptPlansResumeWithUnansweredWords(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)

	first, _ := r.say(t, ctx, conv, "first")
	midRun, got := r.say(t, ctx, conv, "said while the first run runs")
	if got != intake.AcceptDeliver {
		t.Fatalf("accept while running = %v, want AcceptDeliver", got)
	}
	r.endOpen(t, ctx, conv, "session-1", "run-1", intake.OutcomeValidResult, true)
	commit(t, ctx, r.h, func(tx *gorm.DB) error { return dispatchDeliver(ctx, tx, conv, midRun, "run-1") })

	second, got := r.say(t, ctx, conv, "second")
	if got != intake.AcceptResume {
		t.Fatalf("accept after a valid result = %v, want AcceptResume", got)
	}
	if open := dispatchOpenRun(t, ctx, r.h, conv); open.N != 2 || !slices.Equal(open.Words, []intake.EntryNo{second}) || open.Note.Kind != intake.NoteNewWords {
		t.Errorf("row after a valid result: attempt %d hands %v with note %q, want 2, [%d], %q", open.N, open.Words, open.Note.Kind, second, intake.NoteNewWords)
	}
	r.endOpen(t, ctx, conv, "session-1", "run-2", intake.OutcomeInvalidResult, false)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		key, err := intake.RunKey(conv, 3)
		if err != nil {
			return err
		}
		entries, err := json.Marshal([]intake.EntryNo{second})
		if err != nil {
			return err
		}
		note, err := json.Marshal(intake.RunNote{Kind: intake.NoteNewWords})
		if err != nil {
			return err
		}
		return tx.Create(&intake.RunRow{Key: string(key), ConversationID: string(conv), Entries: string(entries), Note: string(note), PlannedAt: r.clock.Now()}).Error
	})
	r.endOpen(t, ctx, conv, "session-1", "run-3", intake.OutcomeLoginExpired, false)

	third, got := r.say(t, ctx, conv, "third")
	if got != intake.AcceptResume {
		t.Fatalf("accept after login expired = %v, want AcceptResume", got)
	}
	open := dispatchOpenRun(t, ctx, r.h, conv)
	if want := []intake.EntryNo{second, third}; open.N != 4 || !slices.Equal(open.Words, want) {
		t.Errorf("row after an invalid result: attempt %d hands %v, want 4, %v (not %d or %d)", open.N, open.Words, want, first, midRun)
	}
	if open.Note.Kind != intake.NoteAfterLoginOrQuota || open.SessionID != "" {
		t.Errorf("row after login expired: note %q session %q, want %q and none", open.Note.Kind, open.SessionID, intake.NoteAfterLoginOrQuota)
	}
}

// TestAcceptResumesOnceAtLimit checks that words in a conversation stuck at
// the limit plan one resume whose note says so, and no second one while it is
// open.
func TestAcceptResumesOnceAtLimit(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	first, _ := r.say(t, ctx, conv, "first")
	r.endOpen(t, ctx, conv, "session-1", "run-1", intake.OutcomeInvalidResult, false)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).
			Updates(map[string]any{"failures": 3, "stuck_raised": true, "stuck_run_id": "run-1"}).Error
	})

	second, got := r.say(t, ctx, conv, "second")
	if got != intake.AcceptResume {
		t.Fatalf("accept at the limit = %v, want AcceptResume", got)
	}
	open := dispatchOpenRun(t, ctx, r.h, conv)
	if open.N != 2 || open.Note.Kind != intake.NoteAfterLimit || !slices.Equal(open.Words, []intake.EntryNo{first, second}) {
		t.Errorf("row at the limit: attempt %d note %q hands %v, want 2, %q, [%d %d]", open.N, open.Note.Kind, open.Words, intake.NoteAfterLimit, first, second)
	}
	if _, got := r.say(t, ctx, conv, "third"); got != intake.AcceptDeliver {
		t.Errorf("accept while the resume is open = %v, want AcceptDeliver", got)
	}
	if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 2 {
		t.Errorf("rows = %d, want 2", len(runs))
	}
	if c := dispatchConversationRow(t, ctx, r.h, conv); c.Failures != 3 || !c.StuckRaised {
		t.Errorf("failures %d stuck %v, want 3 and true", c.Failures, c.StuckRaised)
	}
	if p := r.flow.Proposals(); len(p) != 0 {
		t.Errorf("proposals = %v, want none", p)
	}
}

// TestAcceptRefusesDiscarding checks that a conversation being or already
// discarded, or unknown, is refused without a write.
func TestAcceptRefusesDiscarding(t *testing.T) {
	cases := []struct {
		name   string
		column string
		want   error
		text   string
	}{
		{"discarding", "discard_requested_at", intake.ErrConversationDiscarded, string(intake.StateDiscarding)},
		{"discarded", "discarded_at", intake.ErrConversationDiscarded, string(intake.StateDiscarded)},
		{"unknown", "", intake.ErrConversationNotFound, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newDispatchRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			if tc.column != "" {
				r.conversation(t, ctx, conv)
				commit(t, ctx, r.h, func(tx *gorm.DB) error {
					return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).Update(tc.column, born).Error
				})
			}
			err := db.Transact(ctx, r.h, func(_ context.Context, tx *gorm.DB) error {
				_, err := intake.DispatchAccept(ctx, r.d, tx, conv, 1)
				return err
			})
			if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("accept = %v, want %v saying %q", err, tc.want, tc.text)
			}
			if n := countRows(t, ctx, r.h, &intake.RunRow{}); n != 0 {
				t.Errorf("rows = %d, want 0", n)
			}
			if tc.column != "" {
				if c := dispatchConversationRow(t, ctx, r.h, conv); !c.ActiveAt.Equal(born) {
					t.Errorf("active at %v, want %v", c.ActiveAt, born)
				}
			}
			if n := len(intake.DigesterTailTxs(r.digest)); n != 0 {
				t.Errorf("tail calls = %d, want 0", n)
			}
			if got := intake.DispatchTenantsOf(r.d, conv); len(got) != 0 {
				t.Errorf("tenants of the conversation = %v, want none", got)
			}
		})
	}
}

// TestAcceptWritesOnlyInCallerTx checks that accept writes nothing a rolled
// back caller transaction does not take back, reads the digest tail in that
// transaction, and calls nothing outside it.
func TestAcceptWritesOnlyInCallerTx(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)

	errRollback := errors.New("roll back")
	var caller *gorm.DB
	err := db.Transact(ctx, r.h, func(_ context.Context, tx *gorm.DB) error {
		caller = tx
		e, _, err := intake.AppendEntry(ctx, tx, words(conv, "hello", ""))
		if err != nil {
			return err
		}
		got, err := intake.DispatchAccept(ctx, r.d, tx, conv, e.No)
		if err != nil {
			return err
		}
		if got != intake.AcceptResume {
			t.Errorf("accept = %v, want AcceptResume", got)
		}
		var n int64
		if err := tx.Model(&intake.RunRow{}).Count(&n).Error; err != nil || n != 1 {
			t.Errorf("rows inside the transaction = %d (%v), want 1", n, err)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("transaction = %v, want %v", err, errRollback)
	}
	if n := countRows(t, ctx, r.h, &intake.RunRow{}); n != 0 {
		t.Errorf("rows after the rollback = %d, want 0", n)
	}
	if c := dispatchConversationRow(t, ctx, r.h, conv); !c.ActiveAt.Equal(born) {
		t.Errorf("active at after the rollback %v, want %v", c.ActiveAt, born)
	}
	if txs := intake.DigesterTailTxs(r.digest); len(txs) != 1 || txs[0] != caller {
		t.Errorf("tail transactions = %v, want only the caller's %p", txs, caller)
	}
	if calls := r.agent.Calls(); len(calls) != 0 {
		t.Errorf("agent calls = %+v, want none", calls)
	}
	if n := len(r.flow.PolicyTxs()) + len(r.flow.Proposals()) + len(r.flow.Clears()) + len(r.flow.Discards()); n != 0 {
		t.Errorf("flow calls = %d, want none", n)
	}
	if w := intake.LiveWatches(r.live); len(w) != 0 {
		t.Errorf("live watches = %v, want none", w)
	}
	if n := intake.SeqBumps(r.seq); n != 0 {
		t.Errorf("bumps = %d, want 0", n)
	}
	if c := r.relay.Calls(); len(c) != 0 {
		t.Errorf("relay calls = %v, want none", c)
	}
}

// TestAcceptTenantScoped checks that accept plans in the tenant of its
// context only, and fails without a tenant.
func TestAcceptTenantScoped(t *testing.T) {
	r := newDispatchRig(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctxA, conv)
	r.conversation(t, ctxB, conv)

	if _, got := r.say(t, ctxA, conv, "in A"); got != intake.AcceptResume {
		t.Fatalf("accept in A = %v, want AcceptResume", got)
	}
	if runs := dispatchRuns(t, ctxB, r.h, conv); len(runs) != 0 {
		t.Errorf("rows of B after A's words = %d, want 0", len(runs))
	}
	if c := dispatchConversationRow(t, ctxB, r.h, conv); !c.ActiveAt.Equal(born) {
		t.Errorf("active at of B after A's words %v, want %v", c.ActiveAt, born)
	}
	if got := intake.DispatchTenantsOf(r.d, conv); !slices.Equal(got, []tenant.ID{tenantA}) {
		t.Errorf("tenants after A's words = %v, want [%s]", got, tenantA)
	}

	if _, got := r.say(t, ctxB, conv, "in B"); got != intake.AcceptResume {
		t.Fatalf("accept in B = %v, want AcceptResume", got)
	}
	wantKey, err := intake.RunKey(conv, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, ctx := range []context.Context{ctxA, ctxB} {
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].Key != string(wantKey) || !slices.Equal(runs[0].Words, []intake.EntryNo{1}) {
			t.Errorf("rows = %+v, want one row %s handing [1]", runs, wantKey)
		}
	}
	if got := intake.DispatchTenantsOf(r.d, conv); !slices.Equal(got, []tenant.ID{tenantA, tenantB}) {
		t.Errorf("tenants after both = %v, want [%s %s]", got, tenantA, tenantB)
	}

	if _, err := intake.DispatchAccept(context.Background(), r.d, r.h, conv, 1); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("accept without a tenant = %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}
