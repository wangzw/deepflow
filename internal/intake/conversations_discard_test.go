package intake_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var _ intake.DiscardFlow = (*convCommittedFlow)(nil)

// convStartSession stores a dispatched run of conv and the session it got, as
// the dispatcher does once agent answered, and returns the session.
func convStartSession(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) ids.SessionID {
	t.Helper()
	session := ids.New[ids.SessionID]()
	dispatched := born
	convSeedRun(t, ctx, h, intake.RunRow{
		ConversationID: string(conv),
		SessionID:      string(session),
		RunID:          string(ids.New[ids.RunID]()),
		DispatchedAt:   &dispatched,
	})
	convSetSession(t, ctx, h, conv, session)
	return session
}

// convSetSession stores session as the session of conv.
func convSetSession(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, session ids.SessionID) {
	t.Helper()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).Update("session_id", string(session)).Error
	})
}

// convDiscard discards conv with key and fails the test unless Discard
// returns want without an error.
func convDiscard(t *testing.T, ctx context.Context, svc *intake.ConversationsService, conv ids.ConversationID, key ids.IdempotencyKey, want intake.ConversationState) {
	t.Helper()
	got, err := svc.Discard(ctx, conv, key)
	if err != nil || got != want {
		t.Fatalf("discard %s with %q = %q, %v; want %q", conv, key, got, err, want)
	}
}

// convCommittedFlow passes every call on to next after reading through h,
// outside any transaction, whether the conversation's discard key is
// committed.
type convCommittedFlow struct {
	next      intake.DiscardFlow
	h         *gorm.DB
	mu        sync.Mutex
	committed []bool
	errs      []error
}

func (f *convCommittedFlow) DiscardConversation(ctx context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error {
	var n int64
	err := f.h.WithContext(ctx).Model(&intake.ConversationRow{}).
		Where("id = ? AND discard_key = ? AND discard_requested_at IS NOT NULL", string(conv), string(key)).Count(&n).Error
	f.mu.Lock()
	f.committed = append(f.committed, n == 1)
	if err != nil {
		f.errs = append(f.errs, err)
	}
	f.mu.Unlock()
	return f.next.DiscardConversation(ctx, conv, session, key)
}

func (f *convCommittedFlow) recorded() ([]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.committed), errors.Join(f.errs...)
}

// TestDiscardWithoutSession checks that a conversation with no dispatched run
// is discarded at once, with its key and time stored, without a call to flow
// but with a wake, and drops out of the list.
func TestDiscardWithoutSession(t *testing.T) {
	for _, c := range []struct {
		name    string
		prepare func(t *testing.T, ctx context.Context, f *convFixture, conv ids.ConversationID)
	}{
		{"no run", func(*testing.T, context.Context, *convFixture, ids.ConversationID) {}},
		{"planned run not dispatched", func(t *testing.T, ctx context.Context, f *convFixture, conv ids.ConversationID) {
			convSay(t, ctx, f.svc, conv, "words-1", "hello")
			convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: string(conv), Entries: "[1]"})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newConvFixture(t)
			ctx := inTenant(t, tenantA)
			conv := convCreate(t, ctx, f, "page-key-1", "")
			c.prepare(t, ctx, f, conv)
			f.clock.Advance(time.Minute)
			now := f.clock.Now()
			wakes := len(intake.ConversationsWakes(f.dispatch))

			convDiscard(t, ctx, f.svc, conv, "discard-1", intake.StateDiscarded)
			stored := convStored(t, ctx, f.db, conv)
			if stored.DiscardKey != "discard-1" || stored.DiscardRequestedAt == nil || !stored.DiscardRequestedAt.Equal(now) ||
				stored.DiscardedAt == nil || !stored.DiscardedAt.Equal(now) {
				t.Errorf("stored = %+v, want the key and both discard times at %v", stored, now)
			}
			if calls := f.flow.recorded(); len(calls) != 0 {
				t.Errorf("flow calls = %+v, want none", calls)
			}
			if got := intake.ConversationsWakes(f.dispatch)[wakes:]; !slices.Equal(got, []ids.ConversationID{conv}) {
				t.Errorf("wakes = %v, want %s once", got, conv)
			}
			list, err := f.svc.List(ctx, nil, "")
			if err != nil || len(list) != 0 {
				t.Errorf("list = %+v, %v; want nothing", list, err)
			}
		})
	}
}

// TestDiscardHandsSessionToFlow checks that a conversation with a session
// becomes discarding and is handed to flow after the commit with the stored
// key, and that after a failing hand-over, which is returned with the state
// committed, a later Discard with another key hands it again with the first
// key.
func TestDiscardHandsSessionToFlow(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	flow := &convCommittedFlow{next: f.flow, h: f.db}
	c := convConfig(f)
	c.Flow = flow
	svc := convService(t, c)
	handed := convCreate(t, ctx, f, "page-key-1", "")
	failing := convCreate(t, ctx, f, "page-key-2", "")
	handedSession := convStartSession(t, ctx, f.db, handed)
	failingSession := convStartSession(t, ctx, f.db, failing)
	f.clock.Advance(time.Minute)
	now := f.clock.Now()

	convDiscard(t, ctx, svc, handed, "discard-1", intake.StateDiscarding)
	stored := convStored(t, ctx, f.db, handed)
	if stored.DiscardKey != "discard-1" || stored.DiscardRequestedAt == nil || !stored.DiscardRequestedAt.Equal(now) || stored.DiscardedAt != nil {
		t.Errorf("stored = %+v, want the key, the request time %v and no discarded time", stored, now)
	}
	if got := intake.ConversationsWakes(f.dispatch); !slices.Equal(got, []ids.ConversationID{handed}) {
		t.Errorf("wakes = %v, want %s once", got, handed)
	}

	down := errors.New("flow down")
	f.flow.failOn(failing, down)
	state, err := svc.Discard(ctx, failing, "discard-2")
	if !errors.Is(err, down) {
		t.Errorf("discard with a failing hand-over = %q, %v; want %v", state, err, down)
	}
	if stored := convStored(t, ctx, f.db, failing); stored.DiscardKey != "discard-2" || stored.DiscardRequestedAt == nil || stored.DiscardedAt != nil {
		t.Errorf("stored after the failing hand-over = %+v, want discarding with discard-2", stored)
	}
	f.clock.Advance(time.Minute)
	if _, err = svc.Discard(ctx, failing, "discard-3"); !errors.Is(err, down) {
		t.Errorf("repeat while flow fails = %v, want %v", err, down)
	}
	f.flow.failOn(failing, nil)
	convDiscard(t, ctx, svc, failing, "discard-4", intake.StateDiscarding)
	if stored := convStored(t, ctx, f.db, failing); stored.DiscardKey != "discard-2" || !stored.DiscardRequestedAt.Equal(now) {
		t.Errorf("stored after the repeats = %+v, want discard-2 requested at %v", stored, now)
	}

	want := []convFlowCall{
		{tenantA, handed, handedSession, "discard-1"},
		{tenantA, failing, failingSession, "discard-2"},
		{tenantA, failing, failingSession, "discard-2"},
		{tenantA, failing, failingSession, "discard-2"},
	}
	if got := f.flow.recorded(); !slices.Equal(got, want) {
		t.Errorf("flow calls = %+v, want %+v", got, want)
	}
	committed, err := flow.recorded()
	if err != nil {
		t.Fatalf("read at a hand-over: %v", err)
	}
	if want := []bool{true, true, true, true}; !slices.Equal(committed, want) {
		t.Errorf("discard committed at each hand-over = %v, want %v", committed, want)
	}
	if n := intake.ConversationsBumps(f.seq); n != 4 {
		t.Errorf("bumps = %d, want two creates and two first discards", n)
	}
}

// TestDiscardDispatchedWithoutSessionWaits checks that a dispatched
// conversation whose session is not recorded yet becomes discarding without a
// call to flow, and is handed with the first key by a later Discard once the
// session is recorded.
func TestDiscardDispatchedWithoutSessionWaits(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := convCreate(t, ctx, f, "page-key-1", "")
	convSay(t, ctx, f.svc, conv, "words-1", "hello")
	dispatched := born
	convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: string(conv), Entries: "[1]", DispatchedAt: &dispatched})

	convDiscard(t, ctx, f.svc, conv, "discard-1", intake.StateDiscarding)
	if stored := convStored(t, ctx, f.db, conv); stored.DiscardKey != "discard-1" || stored.DiscardRequestedAt == nil || stored.DiscardedAt != nil {
		t.Errorf("stored = %+v, want discarding with discard-1", stored)
	}
	if calls := f.flow.recorded(); len(calls) != 0 {
		t.Errorf("flow calls = %+v, want none", calls)
	}
	if got := intake.ConversationsWakes(f.dispatch); !slices.Equal(got, []ids.ConversationID{conv, conv}) {
		t.Errorf("wakes = %v, want the words' and the discard's", got)
	}

	session := ids.New[ids.SessionID]()
	convSetSession(t, ctx, f.db, conv, session)
	convDiscard(t, ctx, f.svc, conv, "discard-2", intake.StateDiscarding)
	if got, want := f.flow.recorded(), []convFlowCall{{tenantA, conv, session, "discard-1"}}; !slices.Equal(got, want) {
		t.Errorf("flow calls after the session was recorded = %+v, want %+v", got, want)
	}
}

// TestDiscardRepeatReturnsCurrentState checks that a repeated Discard, with
// the same key or another, writes nothing, does not bump and returns the
// conversation's current state, and that malformed or foreign requests are
// refused.
func TestDiscardRepeatReturnsCurrentState(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	discarded := convCreate(t, ctx, f, "page-key-1", "")
	waiting := convCreate(t, ctx, f, "page-key-2", "")
	dispatched := born
	convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: string(waiting), DispatchedAt: &dispatched})
	convDiscard(t, ctx, f.svc, discarded, "discard-1", intake.StateDiscarded)
	convDiscard(t, ctx, f.svc, waiting, "discard-2", intake.StateDiscarding)
	before := map[ids.ConversationID]intake.ConversationRow{
		discarded: convStored(t, ctx, f.db, discarded),
		waiting:   convStored(t, ctx, f.db, waiting),
	}
	bumps := intake.ConversationsBumps(f.seq)
	f.clock.Advance(time.Hour)

	for _, key := range []ids.IdempotencyKey{"discard-1", "discard-2", "discard-9"} {
		convDiscard(t, ctx, f.svc, discarded, key, intake.StateDiscarded)
		convDiscard(t, ctx, f.svc, waiting, key, intake.StateDiscarding)
	}
	for conv, want := range before {
		got := convStored(t, ctx, f.db, conv)
		if got.DiscardKey != want.DiscardKey || !got.DiscardRequestedAt.Equal(*want.DiscardRequestedAt) ||
			(got.DiscardedAt == nil) != (want.DiscardedAt == nil) {
			t.Errorf("stored %s after the repeats = %+v, want %+v", conv, got, want)
		}
	}

	ended := f.clock.Now()
	commit(t, ctx, f.db, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(waiting)).Update("discarded_at", ended).Error
	})
	convDiscard(t, ctx, f.svc, waiting, "discard-2", intake.StateDiscarded)

	if n := intake.ConversationsBumps(f.seq); n != bumps {
		t.Errorf("bumps after the repeats = %d, want %d", n, bumps)
	}
	if calls := f.flow.recorded(); len(calls) != 0 {
		t.Errorf("flow calls = %+v, want none", calls)
	}
	if n := len(intake.ConversationsWakes(f.dispatch)); n != 2+6+1 {
		t.Errorf("wakes = %d, want one per Discard", n)
	}

	for _, c := range []struct {
		name string
		ctx  context.Context
		conv ids.ConversationID
		key  ids.IdempotencyKey
		want error
	}{
		{"empty key", ctx, discarded, "", intake.ErrInvalidRequest},
		{"key too long", ctx, discarded, ids.IdempotencyKey(strings.Repeat("k", 256)), intake.ErrInvalidRequest},
		{"unknown conversation", ctx, ids.New[ids.ConversationID](), "discard-1", intake.ErrConversationNotFound},
		{"another tenant's conversation", inTenant(t, tenantB), waiting, "discard-1", intake.ErrConversationNotFound},
		{"no tenant", context.Background(), waiting, "discard-1", tenant.ErrNoTenantInContext},
	} {
		if state, err := f.svc.Discard(c.ctx, c.conv, c.key); !errors.Is(err, c.want) {
			t.Errorf("%s: %q, %v; want %v", c.name, state, err, c.want)
		}
	}
	if n := intake.ConversationsBumps(f.seq); n != bumps {
		t.Errorf("bumps after the refusals = %d, want %d", n, bumps)
	}
}

// TestResumeDiscardsHandsPendingToFlow checks that the start pass hands every
// discarding conversation with a session of the context's tenant to flow with
// its stored key, tries them all when some fail and returns every failure.
func TestResumeDiscardsHandsPendingToFlow(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	requested := born.Add(time.Minute)
	seed := func(ctx context.Context, key, session string, discarded bool) ids.ConversationID {
		row := intake.ConversationRow{SessionID: session}
		if key != "" {
			row.DiscardKey = key
			row.DiscardRequestedAt = &requested
		}
		if discarded {
			row.DiscardedAt = &requested
		}
		return ids.ConversationID(convSeed(t, ctx, f.db, row).ID)
	}
	sessions := make([]string, 6)
	for i := range sessions {
		sessions[i] = string(ids.New[ids.SessionID]())
	}
	handed := seed(ctxA, "discard-1", sessions[0], false)
	failingX := seed(ctxA, "discard-2", sessions[1], false)
	failingY := seed(ctxA, "discard-3", sessions[2], false)
	seed(ctxA, "discard-4", "", false)
	seed(ctxA, "discard-5", sessions[3], true)
	seed(ctxA, "", sessions[4], false)
	seed(ctxB, "discard-6", sessions[5], false)
	downX, downY := errors.New("flow down for x"), errors.New("flow down for y")
	f.flow.failOn(failingX, downX)
	f.flow.failOn(failingY, downY)

	err := intake.ConversationsResumeDiscards(f.svc, ctxA)
	if !errors.Is(err, downX) || !errors.Is(err, downY) {
		t.Errorf("resume = %v, want both failures", err)
	}
	got := f.flow.recorded()
	slices.SortFunc(got, func(a, b convFlowCall) int { return strings.Compare(string(a.Key), string(b.Key)) })
	want := []convFlowCall{
		{tenantA, handed, ids.SessionID(sessions[0]), "discard-1"},
		{tenantA, failingX, ids.SessionID(sessions[1]), "discard-2"},
		{tenantA, failingY, ids.SessionID(sessions[2]), "discard-3"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("flow calls = %+v, want %+v", got, want)
	}
	if n := intake.ConversationsBumps(f.seq); n != 0 {
		t.Errorf("bumps = %d, want 0", n)
	}
	if n := len(intake.ConversationsWakes(f.dispatch)); n != 0 {
		t.Errorf("wakes = %d, want 0", n)
	}

	f.flow.failOn(failingX, nil)
	f.flow.failOn(failingY, nil)
	if err := intake.ConversationsResumeDiscards(f.svc, ctxA); err != nil {
		t.Errorf("resume after the failures cleared: %v", err)
	}
	if n := len(f.flow.recorded()); n != 6 {
		t.Errorf("flow calls after the second pass = %d, want 6", n)
	}
	if err := intake.ConversationsResumeDiscards(f.svc, context.Background()); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("resume without a tenant = %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}
