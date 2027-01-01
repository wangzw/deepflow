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

var _ changeseq.Seq = (*convCommitSeq)(nil)

// convCreate creates a conversation and fails the test unless Create returns a
// well-formed identifier.
func convCreate(t *testing.T, ctx context.Context, f *convFixture, key ids.IdempotencyKey, project ids.ProjectID) ids.ConversationID {
	t.Helper()
	conv, err := f.svc.Create(ctx, intake.CreateRequest{Key: key, Project: project})
	if err != nil {
		t.Fatalf("create %q in project %q: %v", key, project, err)
	}
	if _, err := ids.Parse[ids.ConversationID](string(conv)); err != nil {
		t.Fatalf("create %q: identifier %q: %v", key, conv, err)
	}
	return conv
}

// convStored returns the stored row of conv in the tenant of ctx.
func convStored(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) intake.ConversationRow {
	t.Helper()
	var row intake.ConversationRow
	if err := h.WithContext(ctx).Where("id = ?", string(conv)).Take(&row).Error; err != nil {
		t.Fatalf("read conversation %s: %v", conv, err)
	}
	return row
}

// convPending makes p know project in tenant id with its registration not in
// effect, which is how the module assembly answers for a first registration
// still pending.
func convPending(p *convProjects, id tenant.ID, project ids.ProjectID) {
	p.register(id, project)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registered[id][project] = false
}

// convCommitSeq is a change sequence that, at each bump, counts the
// conversations of the tenant of ctx through h outside any transaction, so a
// bump before the commit sees fewer rows than the writer wrote.
type convCommitSeq struct {
	ctx  context.Context
	h    *gorm.DB
	mu   sync.Mutex
	seen []int64
	errs []error
}

func (s *convCommitSeq) ChangeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.seen))
}

func (s *convCommitSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if cur := s.ChangeSeq(); cur > seen {
		return cur, nil
	}
	<-ctx.Done()
	return s.ChangeSeq(), ctx.Err()
}

func (s *convCommitSeq) Bump() {
	var n int64
	err := s.h.WithContext(s.ctx).Model(&intake.ConversationRow{}).Count(&n).Error
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen = append(s.seen, n)
	if err != nil {
		s.errs = append(s.errs, err)
	}
}

func (s *convCommitSeq) recorded() ([]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen), errors.Join(s.errs...)
}

// convServiceWithSeq returns a conversation service over f's database and
// doubles with seq as its change sequence.
func convServiceWithSeq(t *testing.T, f *convFixture, seq changeseq.Seq) *intake.ConversationsService {
	t.Helper()
	svc, err := intake.NewConversations(intake.ConversationsConfig{
		DB:       f.db,
		Projects: f.projects,
		Flow:     f.flow,
		Dispatch: f.dispatch,
		Digest:   f.digest,
		Live:     f.live,
		Seq:      seq,
		Clock:    f.clock,
	})
	if err != nil {
		t.Fatalf("new conversations: %v", err)
	}
	return svc
}

// TestCreateSameKeyReturnsSameConversation checks that a repeated or
// concurrent Create with one key returns the first conversation and writes
// nothing more, whatever project the repeat names.
func TestCreateSameKeyReturnsSameConversation(t *testing.T) {
	t.Run("sequential", func(t *testing.T) {
		f := newConvFixture(t)
		ctx := inTenant(t, tenantA)
		mine, unregistered := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
		f.projects.register(tenantA, mine)

		first := convCreate(t, ctx, f, "page-key-1", mine)
		f.clock.Advance(time.Minute)
		for _, project := range []ids.ProjectID{mine, unregistered, ""} {
			if got := convCreate(t, ctx, f, "page-key-1", project); got != first {
				t.Errorf("repeat with project %q = %s, want %s", project, got, first)
			}
		}

		if n := countRows(t, ctx, f.db, &intake.ConversationRow{}); n != 1 {
			t.Errorf("conversations = %d, want 1", n)
		}
		stored := convStored(t, ctx, f.db, first)
		if stored.ProjectID != string(mine) || !stored.CreatedAt.Equal(born) || !stored.ActiveAt.Equal(born) {
			t.Errorf("stored after the repeats = %+v, want the first create's project and time", stored)
		}
		if calls := f.projects.recorded(); len(calls) != 1 {
			t.Errorf("project checks = %+v, want the first create's only", calls)
		}
		if n := len(intake.ConversationsTailTxs(f.digest)); n != 1 {
			t.Errorf("tail calls = %d, want 1", n)
		}
		if n := intake.ConversationsBumps(f.seq); n != 1 {
			t.Errorf("bumps = %d, want 1", n)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		f := newConvFixture(t)
		ctx := inTenant(t, tenantA)
		const callers = 8
		got := make([]ids.ConversationID, callers)
		errs := make([]error, callers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				<-start
				got[i], errs[i] = f.svc.Create(ctx, intake.CreateRequest{Key: "page-key-2"})
			})
		}
		close(start)
		wg.Wait()

		for i := range callers {
			if errs[i] != nil || got[i] != got[0] {
				t.Errorf("caller %d = %s, %v; want %s", i, got[i], errs[i], got[0])
			}
		}
		if n := countRows(t, ctx, f.db, &intake.ConversationRow{}); n != 1 {
			t.Errorf("conversations = %d, want 1", n)
		}
		if n := intake.ConversationsBumps(f.seq); n != 1 {
			t.Errorf("bumps = %d, want 1", n)
		}
	})
}

// TestCreateStoresDigestTail checks that a new conversation stores the
// digester's tail read in Create's transaction and the clock's time, and that
// a failing tail leaves nothing behind.
func TestCreateStoresDigestTail(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	project := ids.New[ids.ProjectID]()
	f.projects.register(tenantA, project)
	f.clock.Advance(time.Hour)
	now := f.clock.Now()

	conv := convCreate(t, ctx, f, "page-key-1", project)
	stored := convStored(t, ctx, f.db, conv)
	if stored.DigestPosition != convDigestTail {
		t.Errorf("digest position = %q, want %q", stored.DigestPosition, convDigestTail)
	}
	if stored.CreateKey != "page-key-1" || stored.ProjectID != string(project) {
		t.Errorf("key and project = %q, %q; want page-key-1, %q", stored.CreateKey, stored.ProjectID, project)
	}
	if !stored.CreatedAt.Equal(now) || !stored.ActiveAt.Equal(now) {
		t.Errorf("created and active = %v, %v; want %v", stored.CreatedAt, stored.ActiveAt, now)
	}
	if stored.SessionID != "" || stored.Failures != 0 || stored.StuckRaised || stored.DiscardKey != "" ||
		stored.DiscardRequestedAt != nil || stored.DiscardedAt != nil {
		t.Errorf("stored = %+v, want no session, failure or discard", stored)
	}
	txs := intake.ConversationsTailTxs(f.digest)
	if len(txs) != 1 || txs[0] == nil {
		t.Fatalf("tail transactions = %v, want one non-nil", txs)
	}
	if calls := f.projects.recorded(); len(calls) != 1 || calls[0].Tx != txs[0] {
		t.Errorf("project checks = %+v, want one in the transaction tail read in", calls)
	}

	down := errors.New("digest down")
	intake.ConversationsFailTail(f.digest, down)
	if _, err := f.svc.Create(ctx, intake.CreateRequest{Key: "page-key-2"}); !errors.Is(err, down) {
		t.Errorf("create with a failing tail = %v, want %v", err, down)
	}
	if n := countRows(t, ctx, f.db, &intake.ConversationRow{}); n != 1 {
		t.Errorf("conversations after the failing tail = %d, want 1", n)
	}
	if n := intake.ConversationsBumps(f.seq); n != 1 {
		t.Errorf("bumps after the failing tail = %d, want 1", n)
	}

	intake.ConversationsFailTail(f.digest, nil)
	if again := convCreate(t, ctx, f, "page-key-2", ""); again == conv {
		t.Errorf("create after the failure = %s, want a new conversation", again)
	}
}

// TestCreateRefusesUnregisteredProject checks that a project conversation
// needs a project registered in the tenant, that a global one asks nothing,
// and that a failing check is returned.
func TestCreateRefusesUnregisteredProject(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	unknown, pending, theirs := ids.New[ids.ProjectID](), ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	convPending(f.projects, tenantA, pending)
	f.projects.register(tenantB, theirs)

	refused := []struct {
		name    string
		key     ids.IdempotencyKey
		project ids.ProjectID
	}{
		{"unknown", "page-key-unknown", unknown},
		{"pending", "page-key-pending", pending},
		{"another tenant's", "page-key-theirs", theirs},
	}
	for _, c := range refused {
		if _, err := f.svc.Create(ctx, intake.CreateRequest{Key: c.key, Project: c.project}); !errors.Is(err, intake.ErrProjectNotRegistered) {
			t.Errorf("%s project: %v, want %v", c.name, err, intake.ErrProjectNotRegistered)
		}
	}
	calls := f.projects.recorded()
	if len(calls) != len(refused) {
		t.Fatalf("project checks = %+v, want %d", calls, len(refused))
	}
	for i, call := range calls {
		if call.Tenant != tenantA || call.Tx == nil || call.Project != refused[i].project {
			t.Errorf("project check %d = %+v, want tenant %s, a transaction and %s", i, call, tenantA, refused[i].project)
		}
	}
	if n := countRows(t, ctx, f.db, &intake.ConversationRow{}); n != 0 {
		t.Errorf("conversations after the refusals = %d, want 0", n)
	}

	convCreate(t, ctx, f, "page-key-global", "")
	if n := len(f.projects.recorded()); n != len(refused) {
		t.Errorf("project checks after a global create = %d, want %d", n, len(refused))
	}

	down := errors.New("external down")
	registered := ids.New[ids.ProjectID]()
	f.projects.register(tenantA, registered)
	f.projects.fail(down)
	_, err := f.svc.Create(ctx, intake.CreateRequest{Key: "page-key-down", Project: registered})
	if !errors.Is(err, down) || errors.Is(err, intake.ErrProjectNotRegistered) {
		t.Errorf("create with a failing check = %v, want %v", err, down)
	}
	if n := countRows(t, ctx, f.db, &intake.ConversationRow{}); n != 1 {
		t.Errorf("conversations after the failing check = %d, want the global one", n)
	}
}

// TestCreateBumpsAfterCommitOnly checks that Create bumps the sequence once,
// after its transaction committed, for a new conversation and never for a
// repeat or a failure.
func TestCreateBumpsAfterCommitOnly(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	seq := &convCommitSeq{ctx: ctx, h: f.db}
	svc := convServiceWithSeq(t, f, seq)
	create := func(key ids.IdempotencyKey, project ids.ProjectID) error {
		_, err := svc.Create(ctx, intake.CreateRequest{Key: key, Project: project})
		return err
	}

	if err := create("page-key-1", ""); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := create("page-key-1", ""); err != nil {
		t.Errorf("repeat: %v", err)
	}
	if err := create("page-key-2", ids.New[ids.ProjectID]()); !errors.Is(err, intake.ErrProjectNotRegistered) {
		t.Errorf("unregistered project: %v, want %v", err, intake.ErrProjectNotRegistered)
	}
	if err := create("", ""); !errors.Is(err, intake.ErrInvalidRequest) {
		t.Errorf("empty key: %v, want %v", err, intake.ErrInvalidRequest)
	}
	down := errors.New("digest down")
	intake.ConversationsFailTail(f.digest, down)
	if err := create("page-key-3", ""); !errors.Is(err, down) {
		t.Errorf("failing tail: %v, want %v", err, down)
	}
	intake.ConversationsFailTail(f.digest, nil)
	if err := create("page-key-4", ""); err != nil {
		t.Fatalf("second create: %v", err)
	}

	seen, err := seq.recorded()
	if err != nil {
		t.Fatalf("count at a bump: %v", err)
	}
	if want := []int64{1, 2}; !slices.Equal(seen, want) {
		t.Errorf("conversations seen from another connection at each bump = %v, want %v", seen, want)
	}
}

// TestCreateTenantScoped checks that create keys belong to the tenant of the
// context and that Create needs a tenant.
func TestCreateTenantScoped(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)

	mine := convCreate(t, ctxA, f, "page-key-1", "")
	theirs := convCreate(t, ctxB, f, "page-key-1", "")
	if mine == theirs {
		t.Fatalf("the same key in two tenants gave one conversation %s", mine)
	}
	for _, c := range []struct {
		ctx  context.Context
		conv ids.ConversationID
	}{{ctxA, mine}, {ctxB, theirs}} {
		var rows []intake.ConversationRow
		if err := f.db.WithContext(c.ctx).Find(&rows).Error; err != nil {
			t.Fatalf("read conversations: %v", err)
		}
		if len(rows) != 1 || rows[0].ID != string(c.conv) {
			t.Errorf("tenant's conversations = %+v, want %s only", rows, c.conv)
		}
	}
	if again := convCreate(t, ctxB, f, "page-key-1", ""); again != theirs {
		t.Errorf("repeat in tenant B = %s, want %s", again, theirs)
	}

	if _, err := f.svc.Create(context.Background(), intake.CreateRequest{Key: "page-key-2"}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("create without a tenant = %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}
