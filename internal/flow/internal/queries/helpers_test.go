package queries_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	projectA ids.ProjectID = "00000000-0000-0000-0000-0000000000a1"
	unitA    ids.ItemID    = "00000000-0000-0000-0000-0000000000c1"
)

func at(n int) time.Time { return time.Unix(1_700_000_000+int64(n)*60, 0).UTC() }

// stateCall is one call State received, with what its context and
// transaction were.
type stateCall struct {
	method  string
	items   flow.ItemQuery
	project ids.ProjectID
	reports []ids.ReportID
	// tenant is true when the context carried a tenant, inTx when the handle
	// was a transaction, and readOnly when SQLite's query_only was on in it,
	// which speed turns on for a read-only transaction; pool is the handle's
	// connection.
	tenant, inTx, readOnly bool
	pool                   gorm.ConnPool
}

// fakeState answers with what its fields hold, or err, and records each call.
type fakeState struct {
	mu          sync.Mutex
	calls       []stateCall
	items       []flow.ItemView
	queues      flow.QueueView
	waits       []flow.SessionWait
	reportWaits map[ids.ReportID][]flow.WaitRecord
	err         error
}

func (s *fakeState) record(ctx context.Context, tx *gorm.DB, c stateCall) error {
	_, c.tenant = tenant.FromContext(ctx)
	if tx != nil {
		_, c.inTx = tx.Statement.ConnPool.(gorm.TxCommitter)
		c.pool = tx.Statement.ConnPool
		var queryOnly int
		if err := tx.Raw("PRAGMA query_only").Scan(&queryOnly).Error; err != nil {
			return err
		}
		c.readOnly = queryOnly == 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	return s.err
}

func (s *fakeState) got() []stateCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func (s *fakeState) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	if err := s.record(ctx, tx, stateCall{method: "Items", items: q}); err != nil {
		return nil, err
	}
	return s.items, nil
}

func (s *fakeState) Queues(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (flow.QueueView, error) {
	if err := s.record(ctx, tx, stateCall{method: "Queues", project: project}); err != nil {
		return flow.QueueView{}, err
	}
	return s.queues, nil
}

func (s *fakeState) SessionWaits(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.SessionWait, error) {
	if err := s.record(ctx, tx, stateCall{method: "SessionWaits", project: project}); err != nil {
		return nil, err
	}
	return s.waits, nil
}

func (s *fakeState) ReportWaits(ctx context.Context, tx *gorm.DB, reports []ids.ReportID) (map[ids.ReportID][]flow.WaitRecord, error) {
	if err := s.record(ctx, tx, stateCall{method: "ReportWaits", reports: reports}); err != nil {
		return nil, err
	}
	return s.reportWaits, nil
}

// rig is Queries over the real store on in-memory SQLite, with the doubles of
// the ports and of State, a clock at at(0) and a context with a tenant.
type rig struct {
	t      *testing.T
	db     *gorm.DB
	store  *store.Store
	ledger *porttest.Ledger
	agent  *porttest.Agent
	clock  *clocktest.Manual
	state  *fakeState
	q      *queries.Queries
	ctx    context.Context
}

func open(t *testing.T) rig {
	t.Helper()
	db := storetest.Open(t)
	s, err := store.New(store.Config{DB: db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r := rig{
		t: t, db: db, store: s, ledger: &porttest.Ledger{}, agent: &porttest.Agent{}, clock: clocktest.New(at(0)),
		state: &fakeState{}, ctx: tenanttest.Enter(t, t.Context(), "tenant-one"),
	}
	if r.q, err = queries.New(r.config()); err != nil {
		t.Fatalf("queries.New: %v", err)
	}
	return r
}

func (r rig) config() queries.Config {
	return queries.Config{DB: r.db, Store: r.store, Ledger: r.ledger, Agent: r.agent, Clock: r.clock, State: r.state}
}

// inTx runs fn in a write transaction of the store.
func (r rig) inTx(fn func(ctx context.Context, tx *gorm.DB) error) error {
	return r.store.Transact(r.ctx, fn)
}
