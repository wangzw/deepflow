package intake_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
)

var (
	_ intake.RegisteredProjects = (*convProjects)(nil)
	_ intake.DiscardFlow        = (*convFlow)(nil)
)

type convProjectCall struct {
	Tenant  tenant.ID
	Tx      *gorm.DB
	Project ids.ProjectID
}

// convProjects answers ProjectRegistered from a registered set per tenant,
// or with a programmed error, and records every call.
type convProjects struct {
	mu         sync.Mutex
	registered map[tenant.ID]map[ids.ProjectID]bool
	err        error
	calls      []convProjectCall
}

func (p *convProjects) ProjectRegistered(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error) {
	id, _ := tenant.FromContext(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, convProjectCall{Tenant: id, Tx: tx, Project: project})
	if p.err != nil {
		return false, p.err
	}
	return p.registered[id][project], nil
}

func (p *convProjects) register(id tenant.ID, project ids.ProjectID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.registered == nil {
		p.registered = map[tenant.ID]map[ids.ProjectID]bool{}
	}
	if p.registered[id] == nil {
		p.registered[id] = map[ids.ProjectID]bool{}
	}
	p.registered[id][project] = true
}

// fail makes every later call return err; nil makes them answer again.
func (p *convProjects) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.err = err
}

func (p *convProjects) recorded() []convProjectCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.calls)
}

type convFlowCall struct {
	Tenant  tenant.ID
	Conv    ids.ConversationID
	Session ids.SessionID
	Key     ids.IdempotencyKey
}

// convFlow records every DiscardConversation call and fails the calls for
// the conversations it was told to fail.
type convFlow struct {
	mu    sync.Mutex
	fails map[ids.ConversationID]error
	calls []convFlowCall
}

func (f *convFlow) DiscardConversation(ctx context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error {
	id, _ := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, convFlowCall{Tenant: id, Conv: conv, Session: session, Key: key})
	return f.fails[conv]
}

// failOn makes later calls for conv return err; nil makes them succeed again.
func (f *convFlow) failOn(conv ids.ConversationID, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fails == nil {
		f.fails = map[ids.ConversationID]error{}
	}
	f.fails[conv] = err
}

func (f *convFlow) recorded() []convFlowCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// convFixture is the conversation service over intake's tables with a double
// for every dependency and a manual clock starting at born.
type convFixture struct {
	db       *gorm.DB
	svc      *intake.ConversationsService
	projects *convProjects
	flow     *convFlow
	dispatch *intake.ConversationsDispatcher
	digest   *intake.ConversationsDigester
	live     *intake.ConversationsLive
	seq      *intake.ConversationsSeq
	clock    *clocktest.Manual
}

// convDigestTail is the position the fixture's digester answers for tail.
const convDigestTail = "digest-tail-1"

func newConvFixture(t *testing.T) *convFixture {
	t.Helper()
	return convFixtureOn(t, openIntakeDB(t))
}

// newConvFixtureLogged is newConvFixture with speed's log records written to
// t, for tests that provoke failing statements on purpose.
func newConvFixtureLogged(t *testing.T) *convFixture {
	t.Helper()
	declared := core.Module{Name: intake.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared).DB()
	return convFixtureOn(t, h)
}

func convFixtureOn(t *testing.T, h *gorm.DB) *convFixture {
	t.Helper()
	f := &convFixture{
		db:       h,
		projects: &convProjects{},
		flow:     &convFlow{},
		dispatch: intake.ConversationsDispatcherFake(),
		digest:   intake.ConversationsDigesterFake(convDigestTail),
		live:     intake.ConversationsLiveFake(),
		seq:      intake.ConversationsSeqFake(),
		clock:    clocktest.New(born),
	}
	svc, err := intake.NewConversations(intake.ConversationsConfig{
		DB:       h,
		Projects: f.projects,
		Flow:     f.flow,
		Dispatch: f.dispatch,
		Digest:   f.digest,
		Live:     f.live,
		Seq:      f.seq,
		Clock:    f.clock,
	})
	if err != nil {
		t.Fatalf("new conversations: %v", err)
	}
	f.svc = svc
	return f
}

// convSeed writes row in the tenant of ctx and returns it as written. An empty
// ID gets a new identifier, an empty CreateKey one derived from the ID, a
// zero CreatedAt born and a zero ActiveAt the CreatedAt.
func convSeed(t *testing.T, ctx context.Context, h *gorm.DB, row intake.ConversationRow) intake.ConversationRow {
	t.Helper()
	if row.ID == "" {
		row.ID = string(ids.New[ids.ConversationID]())
	}
	if row.CreateKey == "" {
		row.CreateKey = "create-" + row.ID
	}
	if row.CreatedAt.IsZero() {
		row.CreatedAt = born
	}
	if row.ActiveAt.IsZero() {
		row.ActiveAt = row.CreatedAt
	}
	commit(t, ctx, h, func(tx *gorm.DB) error { return tx.Create(&row).Error })
	return row
}

// convSeedRun writes row, a run of row.ConversationID, in the tenant of ctx
// and returns it as written. An empty Key gets the next run key of the
// conversation, empty Entries the empty list and a zero PlannedAt born.
func convSeedRun(t *testing.T, ctx context.Context, h *gorm.DB, row intake.RunRow) intake.RunRow {
	t.Helper()
	if row.ConversationID == "" {
		t.Fatal("seed run: no conversation")
	}
	if row.Entries == "" {
		row.Entries = "[]"
	}
	if row.PlannedAt.IsZero() {
		row.PlannedAt = born
	}
	commit(t, ctx, h, func(tx *gorm.DB) error {
		if row.Key == "" {
			var n int64
			if err := tx.Model(&intake.RunRow{}).Where("conversation_id = ?", row.ConversationID).Count(&n).Error; err != nil {
				return err
			}
			row.Key = fmt.Sprintf("intake:%s:%d", row.ConversationID, n+1)
		}
		return tx.Create(&row).Error
	})
	return row
}

// TestConversationsFakesRecordWhatTheyReceive checks the doubles of the two
// exported ports, the fixture's wiring and the seeding helpers.
func TestConversationsFakesRecordWhatTheyReceive(t *testing.T) {
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	project := ids.New[ids.ProjectID]()
	tx := &gorm.DB{}

	projects := &convProjects{}
	projects.register(tenantA, project)
	if ok, err := projects.ProjectRegistered(ctxA, tx, project); err != nil || !ok {
		t.Errorf("registered project in its tenant = %v, %v; want true", ok, err)
	}
	if ok, err := projects.ProjectRegistered(ctxB, tx, project); err != nil || ok {
		t.Errorf("registered project in another tenant = %v, %v; want false", ok, err)
	}
	down := errors.New("external down")
	projects.fail(down)
	if _, err := projects.ProjectRegistered(ctxA, tx, project); !errors.Is(err, down) {
		t.Errorf("failing port error = %v, want %v", err, down)
	}
	wantCalls := []convProjectCall{{tenantA, tx, project}, {tenantB, tx, project}, {tenantA, tx, project}}
	if got := projects.recorded(); !slices.Equal(got, wantCalls) {
		t.Errorf("project calls = %+v, want %+v", got, wantCalls)
	}

	flow := &convFlow{}
	convX, convY := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
	session := ids.New[ids.SessionID]()
	flow.failOn(convX, down)
	if err := flow.DiscardConversation(ctxA, convX, session, "discard-1"); !errors.Is(err, down) {
		t.Errorf("failing hand-over error = %v, want %v", err, down)
	}
	if err := flow.DiscardConversation(ctxB, convY, session, "discard-2"); err != nil {
		t.Errorf("hand-over of another conversation: %v", err)
	}
	flow.failOn(convX, nil)
	if err := flow.DiscardConversation(ctxA, convX, session, "discard-1"); err != nil {
		t.Errorf("hand-over after the failure was cleared: %v", err)
	}
	wantFlow := []convFlowCall{
		{tenantA, convX, session, "discard-1"},
		{tenantB, convY, session, "discard-2"},
		{tenantA, convX, session, "discard-1"},
	}
	if got := flow.recorded(); !slices.Equal(got, wantFlow) {
		t.Errorf("flow calls = %+v, want %+v", got, wantFlow)
	}

	for name, open := range map[string]func(*testing.T) *convFixture{"plain": newConvFixture, "logged": newConvFixtureLogged} {
		t.Run(name, func(t *testing.T) {
			f := open(t)
			ctx := inTenant(t, tenantA)
			conv := convSeed(t, ctx, f.db, intake.ConversationRow{ProjectID: string(project)})
			later := born.Add(time.Minute)
			first := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: conv.ID, Outcome: "valid-result", EndedAt: convPtr(born)})
			second := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: conv.ID, Entries: "[1]", PlannedAt: later})
			if first.Key != "intake:"+conv.ID+":1" || second.Key != "intake:"+conv.ID+":2" {
				t.Errorf("run keys = %q, %q; want the conversation's runs 1 and 2", first.Key, second.Key)
			}
			if _, err := ids.ParseKey(first.Key); err != nil {
				t.Errorf("run key %q: %v", first.Key, err)
			}

			var stored intake.ConversationRow
			if err := f.db.WithContext(ctx).Where("id = ?", conv.ID).Take(&stored).Error; err != nil {
				t.Fatalf("read seeded conversation: %v", err)
			}
			if stored.CreateKey == "" || !stored.CreatedAt.Equal(born) || !stored.ActiveAt.Equal(born) || stored.ProjectID != string(project) {
				t.Errorf("seeded conversation = %+v, want a create key, born and the project", stored)
			}
			var runs []intake.RunRow
			if err := f.db.WithContext(ctx).Order("key").Find(&runs).Error; err != nil {
				t.Fatalf("read seeded runs: %v", err)
			}
			if len(runs) != 2 || runs[0].Entries != "[]" || !runs[0].PlannedAt.Equal(born) || runs[1].Entries != "[1]" || !runs[1].PlannedAt.Equal(later) {
				t.Errorf("seeded runs = %+v, want the two runs with their entries and times", runs)
			}
			if n := countRows(t, inTenant(t, tenantB), f.db, &intake.ConversationRow{}); n != 0 {
				t.Errorf("conversations in another tenant = %d, want 0", n)
			}

			if f.svc == nil || !f.clock.Now().Equal(born) || f.svc.ChangeSeq() != 0 {
				t.Errorf("fixture: service %v, clock %v, sequence %d", f.svc, f.clock.Now(), f.svc.ChangeSeq())
			}
			if f.projects == nil || f.flow == nil || f.dispatch == nil || f.digest == nil || f.live == nil || f.seq == nil {
				t.Error("fixture without a double")
			}
		})
	}
}
