package intake_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var _ changeseq.Seq = (*convWriteSeq)(nil)

// convConfig returns the configuration f's service was built with.
func convConfig(f *convFixture) intake.ConversationsConfig {
	return intake.ConversationsConfig{
		DB:       f.db,
		Projects: f.projects,
		Flow:     f.flow,
		Dispatch: f.dispatch,
		Digest:   f.digest,
		Live:     f.live,
		Seq:      f.seq,
		Clock:    f.clock,
	}
}

// convService returns the conversation service over c.
func convService(t *testing.T, c intake.ConversationsConfig) *intake.ConversationsService {
	t.Helper()
	svc, err := intake.NewConversations(c)
	if err != nil {
		t.Fatalf("new conversations: %v", err)
	}
	return svc
}

// convSay says text under key in conv and fails the test on an error.
func convSay(t *testing.T, ctx context.Context, svc *intake.ConversationsService, conv ids.ConversationID, key ids.IdempotencyKey, text string) intake.Entry {
	t.Helper()
	e, err := svc.Say(ctx, intake.SayRequest{Conversation: conv, Key: key, Text: text})
	if err != nil {
		t.Fatalf("say %q in %s: %v", key, conv, err)
	}
	return e
}

// convEntries returns the stored entries of conv in the tenant of ctx,
// ascending by number.
func convEntries(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) []intake.EntryRow {
	t.Helper()
	var rows []intake.EntryRow
	if err := h.WithContext(ctx).Where("conversation_id = ?", string(conv)).Order("no").Find(&rows).Error; err != nil {
		t.Fatalf("read entries of %s: %v", conv, err)
	}
	return rows
}

// convMarkDiscarding stores a discard request with key on conv, as Discard
// does for a conversation that started a session.
func convMarkDiscarding(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, key string) {
	t.Helper()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).
			Updates(map[string]any{"discard_key": key, "discard_requested_at": born}).Error
	})
}

// convWrites is what the tenant has stored at one bump.
type convWrites struct {
	Words, Discards int64
}

// convWriteSeq is a change sequence that, at each bump, counts the user
// entries and discard requests of the tenant of ctx through h outside any
// transaction, so a bump before the commit sees fewer than were written.
type convWriteSeq struct {
	ctx  context.Context
	h    *gorm.DB
	mu   sync.Mutex
	seen []convWrites
	errs []error
}

func (s *convWriteSeq) ChangeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.seen))
}

func (s *convWriteSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if cur := s.ChangeSeq(); cur > seen {
		return cur, nil
	}
	<-ctx.Done()
	return s.ChangeSeq(), ctx.Err()
}

func (s *convWriteSeq) Bump() {
	var w convWrites
	db := s.h.WithContext(s.ctx)
	err := errors.Join(
		db.Model(&intake.EntryRow{}).Where("kind = ?", string(intake.EntryUser)).Count(&w.Words).Error,
		db.Model(&intake.ConversationRow{}).Where("discard_requested_at IS NOT NULL").Count(&w.Discards).Error,
	)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen = append(s.seen, w)
	if err != nil {
		s.errs = append(s.errs, err)
	}
}

func (s *convWriteSeq) recorded() ([]convWrites, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen), errors.Join(s.errs...)
}

// TestSayRegistersAndAccepts checks that new words are registered as a
// received, unsettled user entry, accepted by the dispatcher in the same
// transaction, followed by one bump and a wake after the commit, and that
// Say leaves active_at alone.
func TestSayRegistersAndAccepts(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := convCreate(t, ctx, f, "page-key-1", "")
	f.clock.Advance(time.Minute)
	said := f.clock.Now()

	type acceptSeen struct {
		Conv            ids.ConversationID
		No              intake.EntryNo
		InTx, Committed int64
	}
	var (
		accepts  []acceptSeen
		wakeSeen []int64
		probeErr error
	)
	countWords := func(db *gorm.DB, key string) int64 {
		var n int64
		q := db.Model(&intake.EntryRow{}).Where("conversation_id = ? AND key = ?", string(conv), key)
		probeErr = errors.Join(probeErr, q.Count(&n).Error)
		return n
	}
	svc := convService(t, intake.ConversationsProbeDispatch(convConfig(f),
		func(_ context.Context, tx *gorm.DB, c ids.ConversationID, no intake.EntryNo) {
			accepts = append(accepts, acceptSeen{Conv: c, No: no, InTx: countWords(tx, "words-1"), Committed: countWords(f.db.WithContext(ctx), "words-1")})
		},
		func(ids.ConversationID) { wakeSeen = append(wakeSeen, countWords(f.db.WithContext(ctx), "words-1")) },
	))

	got := convSay(t, ctx, svc, conv, "words-1", "hello there")
	if probeErr != nil {
		t.Fatalf("probe: %v", probeErr)
	}
	want := intake.Entry{
		No:   1,
		Kind: intake.EntryUser,
		Time: said,
		Text: "hello there",
		User: &intake.UserWords{Key: "words-1", Delivery: intake.DeliveryReceived},
	}
	if got.No != want.No || got.Kind != want.Kind || !got.Time.Equal(want.Time) || got.Text != want.Text || got.Settled ||
		got.User == nil || *got.User != *want.User {
		t.Errorf("entry = %+v (user %+v), want %+v (user %+v)", got, got.User, want, want.User)
	}
	rows := convEntries(t, ctx, f.db, conv)
	if len(rows) != 1 || rows[0].Kind != string(intake.EntryUser) || rows[0].Key != "words-1" || rows[0].Text != "hello there" ||
		rows[0].Delivery != string(intake.DeliveryReceived) || rows[0].Settled || !rows[0].CreatedAt.Equal(said) {
		t.Errorf("stored entries = %+v, want the received, unsettled words", rows)
	}
	if want := []acceptSeen{{Conv: conv, No: 1, InTx: 1, Committed: 0}}; !slices.Equal(accepts, want) {
		t.Errorf("accepts = %+v, want one for entry 1 in the transaction that wrote it, before the commit", accepts)
	}
	if calls := intake.ConversationsAccepts(f.dispatch); len(calls) != 1 || calls[0].Tx == nil || calls[0].Conv != conv || calls[0].No != 1 {
		t.Errorf("dispatcher accepts = %+v, want one for entry 1 with a transaction", calls)
	}
	if want := []int64{1}; !slices.Equal(wakeSeen, want) {
		t.Errorf("committed words seen at each wake = %v, want %v", wakeSeen, want)
	}
	if got := intake.ConversationsWakes(f.dispatch); !slices.Equal(got, []ids.ConversationID{conv}) {
		t.Errorf("wakes = %v, want %s once", got, conv)
	}
	if n := intake.ConversationsBumps(f.seq); n != 2 {
		t.Errorf("bumps = %d, want the create's and the words'", n)
	}
	if stored := convStored(t, ctx, f.db, conv); !stored.ActiveAt.Equal(born) {
		t.Errorf("active_at = %v, want the create's %v", stored.ActiveAt, born)
	}

	if next := convSay(t, ctx, svc, conv, "words-2", "and more"); next.No != 2 {
		t.Errorf("second words numbered %d, want 2", next.No)
	}

	refused := []struct {
		name string
		ctx  context.Context
		req  intake.SayRequest
		want error
	}{
		{"empty text", ctx, intake.SayRequest{Conversation: conv, Key: "words-3", Text: " \n"}, intake.ErrInvalidRequest},
		{"unknown conversation", ctx, intake.SayRequest{Conversation: ids.New[ids.ConversationID](), Key: "words-3", Text: "hi"}, intake.ErrConversationNotFound},
		{"another tenant's conversation", inTenant(t, tenantB), intake.SayRequest{Conversation: conv, Key: "words-3", Text: "hi"}, intake.ErrConversationNotFound},
		{"no tenant", context.Background(), intake.SayRequest{Conversation: conv, Key: "words-3", Text: "hi"}, tenant.ErrNoTenantInContext},
	}
	for _, c := range refused {
		if _, err := svc.Say(c.ctx, c.req); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
	if n := len(convEntries(t, ctx, f.db, conv)); n != 2 {
		t.Errorf("entries after the refusals = %d, want 2", n)
	}
	if n := len(intake.ConversationsAccepts(f.dispatch)); n != 2 {
		t.Errorf("accepts after the refusals = %d, want 2", n)
	}
}

// TestSaySameKeyReturnsFirstEntry checks that words repeated with a known key
// return the first entry, with other text and after the conversation became
// discarding, without accepting, waking or bumping.
func TestSaySameKeyReturnsFirstEntry(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := convCreate(t, ctx, f, "page-key-1", "")
	first := convSay(t, ctx, f.svc, conv, "words-1", "first text")
	f.clock.Advance(time.Minute)

	check := func(name string) {
		t.Helper()
		again := convSay(t, ctx, f.svc, conv, "words-1", "other text")
		if again.No != first.No || again.Text != "first text" || !again.Time.Equal(first.Time) || again.User == nil || again.User.Key != "words-1" {
			t.Errorf("%s: repeat = %+v, want the first entry %+v", name, again, first)
		}
	}
	check("repeat")
	convMarkDiscarding(t, ctx, f.db, conv, "discard-1")
	check("repeat while discarding")

	if n := len(convEntries(t, ctx, f.db, conv)); n != 1 {
		t.Errorf("entries = %d, want 1", n)
	}
	if n := len(intake.ConversationsAccepts(f.dispatch)); n != 1 {
		t.Errorf("accepts = %d, want the first words' only", n)
	}
	if n := len(intake.ConversationsWakes(f.dispatch)); n != 1 {
		t.Errorf("wakes = %d, want the first words' only", n)
	}
	if n := intake.ConversationsBumps(f.seq); n != 2 {
		t.Errorf("bumps = %d, want the create's and the first words'", n)
	}
}

// TestSayRejectedWhileDiscarding checks that new words for a discarding or
// discarded conversation are refused and write nothing.
func TestSayRejectedWhileDiscarding(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	discarding := convCreate(t, ctx, f, "page-key-1", "")
	discarded := convCreate(t, ctx, f, "page-key-2", "")
	convSay(t, ctx, f.svc, discarding, "words-1", "before the discard")
	convMarkDiscarding(t, ctx, f.db, discarding, "discard-1")
	if state, err := f.svc.Discard(ctx, discarded, "discard-2"); err != nil || state != intake.StateDiscarded {
		t.Fatalf("discard = %q, %v; want %q", state, err, intake.StateDiscarded)
	}
	bumps := intake.ConversationsBumps(f.seq)

	for _, c := range []struct {
		name string
		conv ids.ConversationID
		want int
	}{{"discarding", discarding, 1}, {"discarded", discarded, 0}} {
		_, err := f.svc.Say(ctx, intake.SayRequest{Conversation: c.conv, Key: "words-2", Text: "too late"})
		if !errors.Is(err, intake.ErrConversationDiscarded) {
			t.Errorf("%s: %v, want %v", c.name, err, intake.ErrConversationDiscarded)
		}
		if n := len(convEntries(t, ctx, f.db, c.conv)); n != c.want {
			t.Errorf("%s: entries = %d, want %d", c.name, n, c.want)
		}
	}
	if n := len(intake.ConversationsAccepts(f.dispatch)); n != 1 {
		t.Errorf("accepts = %d, want the words before the discard only", n)
	}
	if n := intake.ConversationsBumps(f.seq); n != bumps {
		t.Errorf("bumps = %d, want %d", n, bumps)
	}
}

// TestSayRollsBackWhenAcceptFails checks that a failing accept leaves no
// entry, no bump and no wake, and that its error is returned.
func TestSayRollsBackWhenAcceptFails(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := convCreate(t, ctx, f, "page-key-1", "")
	down := errors.New("dispatcher down")
	intake.ConversationsFailAccept(f.dispatch, down)

	if _, err := f.svc.Say(ctx, intake.SayRequest{Conversation: conv, Key: "words-1", Text: "hello"}); !errors.Is(err, down) {
		t.Errorf("say with a failing accept = %v, want %v", err, down)
	}
	if n := len(convEntries(t, ctx, f.db, conv)); n != 0 {
		t.Errorf("entries = %d, want 0", n)
	}
	if n := len(intake.ConversationsAccepts(f.dispatch)); n != 1 {
		t.Errorf("accepts = %d, want 1", n)
	}
	if n := len(intake.ConversationsWakes(f.dispatch)); n != 0 {
		t.Errorf("wakes = %d, want 0", n)
	}
	if n := intake.ConversationsBumps(f.seq); n != 1 {
		t.Errorf("bumps = %d, want the create's only", n)
	}

	intake.ConversationsFailAccept(f.dispatch, nil)
	if e := convSay(t, ctx, f.svc, conv, "words-1", "hello"); e.No != 1 {
		t.Errorf("words after the failure numbered %d, want 1", e.No)
	}
}

// TestSayAndDiscardBumpAfterCommitOnly checks that Say and Discard bump once
// per committed write, after the commit, and never for a repeat, a refusal or
// a rollback.
func TestSayAndDiscardBumpAfterCommitOnly(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	quiet := convCreate(t, ctx, f, "page-key-1", "")
	started := convCreate(t, ctx, f, "page-key-2", "")
	convStartSession(t, ctx, f.db, started)
	f.flow.failOn(started, errors.New("flow down"))
	seq := &convWriteSeq{ctx: ctx, h: f.db}
	c := convConfig(f)
	c.Seq = seq
	svc := convService(t, c)
	say := func(conv ids.ConversationID, key ids.IdempotencyKey) error {
		_, err := svc.Say(ctx, intake.SayRequest{Conversation: conv, Key: key, Text: "words"})
		return err
	}

	if err := say(quiet, "words-1"); err != nil {
		t.Fatalf("say: %v", err)
	}
	if err := say(quiet, "words-1"); err != nil {
		t.Errorf("repeated words: %v", err)
	}
	intake.ConversationsFailAccept(f.dispatch, errors.New("dispatcher down"))
	if err := say(quiet, "words-2"); err == nil {
		t.Error("say with a failing accept succeeded")
	}
	intake.ConversationsFailAccept(f.dispatch, nil)
	if err := say(ids.New[ids.ConversationID](), "words-3"); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("unknown conversation: %v, want %v", err, intake.ErrConversationNotFound)
	}
	if _, err := svc.Discard(ctx, quiet, "discard-1"); err != nil {
		t.Fatalf("discard: %v", err)
	}
	if _, err := svc.Discard(ctx, quiet, "discard-1"); err != nil {
		t.Errorf("repeated discard: %v", err)
	}
	if _, err := svc.Discard(ctx, ids.New[ids.ConversationID](), "discard-2"); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("unknown conversation: %v, want %v", err, intake.ErrConversationNotFound)
	}
	if _, err := svc.Discard(ctx, started, "discard-3"); err == nil {
		t.Error("discard with a failing hand-over succeeded")
	}
	if err := say(started, "words-4"); !errors.Is(err, intake.ErrConversationDiscarded) {
		t.Errorf("words for a discarding conversation: %v, want %v", err, intake.ErrConversationDiscarded)
	}

	seen, err := seq.recorded()
	if err != nil {
		t.Fatalf("count at a bump: %v", err)
	}
	if want := []convWrites{{1, 0}, {1, 1}, {1, 2}}; !slices.Equal(seen, want) {
		t.Errorf("words and discards seen from another connection at each bump = %+v, want %+v", seen, want)
	}
}
