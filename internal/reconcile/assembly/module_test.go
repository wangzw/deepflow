package assembly

import (
	"bytes"
	"context"
	"reflect"
	"runtime"
	"runtime/pprof"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

const (
	moduleInterval = 5 * time.Minute
	moduleWait     = 10 * time.Second
)

var moduleOptions = reconcile.Options{
	CheckInterval:        moduleInterval,
	LeftoverSandboxGrace: 10 * time.Minute,
	AssistantSilentFor:   30 * time.Minute,
	AssistantStopGrace:   5 * time.Minute,
}

// emptyLedger is a ledger double whose reads find nothing.
func emptyLedger() *ledgertest.Fake {
	return &ledgertest.Fake{
		ListItemsFunc: func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
			return ledger.ItemPage{}, nil
		},
		ConstraintsFunc: func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
			return nil, nil
		},
		HoldsFunc: func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) { return nil, nil },
		PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
			return ledger.PendingPage{}, nil
		},
	}
}

// roster is a tenant roster of one active tenant that reports each listing
// on lists.
type roster struct {
	tenant.Catalog
	t     *testing.T
	lists chan struct{}
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	select {
	case r.lists <- struct{}{}:
	default:
	}
	return []tenant.Tenant{{ID: "tenant-a", Status: tenant.StatusActive}}, nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// flowSpy is a flow double that reports each read of the items on items.
type flowSpy struct {
	*flowtest.Fake
	items chan struct{}
}

func (f *flowSpy) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	select {
	case f.items <- struct{}{}:
	default:
	}
	return f.Fake.Items(ctx, tx, q)
}

// moduleRig is a registry with the reconcile module over doubles of every
// lower module and a manual clock.
type moduleRig struct {
	t      *testing.T
	clock  *clocktest.Manual
	roster *roster
	flow   *flowSpy
	reg    *core.Registry
	names  []string
}

func provide(name string, instance any, tokens ...core.Token) core.Module {
	m := core.Module{Name: name, New: func(context.Context, *core.Registry) (any, error) { return instance, nil }}
	for _, tok := range tokens {
		m.Provides = append(m.Provides, core.Provision{Token: tok})
	}
	return m
}

func newModuleRig(t *testing.T) *moduleRig {
	t.Helper()
	r := &moduleRig{
		t: t, clock: clocktest.New(t0),
		roster: &roster{t: t, lists: make(chan struct{}, 64)},
		flow:   &flowSpy{Fake: &flowtest.Fake{}, items: make(chan struct{}, 64)},
		reg:    core.New(),
	}
	module := Module(moduleOptions)
	database := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(),
		core.Module{Name: reconcile.ModuleName, Resources: module.Resources})
	for _, m := range []core.Module{
		provide("test-db", database, (*db.Database)(nil)),
		provide("test-roster", r.roster, (*tenant.Catalog)(nil)),
		provide("test-clock", clock.Clock(r.clock), (*clock.Clock)(nil)),
		provide("test-flow", r.flow, (*flow.Service)(nil)),
		provide("test-ledger", emptyLedger(), (*ledger.Reader)(nil)),
		provide("test-agent", agenttest.New(), (*agent.Reads)(nil)),
		provide("test-train", &traintest.Fake{}, (*train.Reader)(nil)),
		provide("test-exec", exectest.New().Sandboxes(), (*exec.Sandboxes)(nil)),
		provide("test-external", externaltest.New(), (*external.Projects)(nil), (*external.Observations)(nil)),
		module,
	} {
		r.reg.Register(m)
		r.names = append(r.names, m.Name)
	}
	return r
}

// drive starts the module, runs action and stops it again.
func (r *moduleRig) drive(action func(ctx context.Context, reg *core.Registry)) {
	r.t.Helper()
	err := r.reg.Drive(r.t.Context(), core.Drive{
		Depth: core.StageStart, Participants: r.names,
		Action: func(ctx context.Context, reg *core.Registry) error { action(ctx, reg); return nil },
	})
	if err != nil {
		r.t.Fatalf("drive: %v", err)
	}
}

// loopGoroutines returns the number of goroutines that run one of speed's
// loops.
func loopGoroutines() int {
	var b bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&b, 1); err != nil {
		return -1
	}
	return bytes.Count(b.Bytes(), []byte("speed/pkg/loop."))
}

// TestReconcileModule checks the descriptor, that the registry resolves
// reconcile.Service and reconcile's four query kinds, that Start starts the
// loops and Stop ends them all.
func TestReconcileModule(t *testing.T) {
	m := Module(moduleOptions)
	if m.Name != reconcile.ModuleName {
		t.Errorf("name = %q, want %q", m.Name, reconcile.ModuleName)
	}
	wantProvides := []core.Provision{{Token: (*reconcile.Service)(nil)}, {Token: (*querykind.Source)(nil)}}
	if !reflect.DeepEqual(m.Provides, wantProvides) {
		t.Errorf("Provides = %+v, want %+v", m.Provides, wantProvides)
	}
	wantRequires := []core.Token{
		(*db.Database)(nil), (*tenant.Catalog)(nil), (*clock.Clock)(nil), (*log.Logger)(nil), (*flow.Service)(nil),
		(*ledger.Reader)(nil), (*agent.Reads)(nil), (*train.Reader)(nil), (*exec.Sandboxes)(nil),
		(*external.Projects)(nil), (*external.Observations)(nil),
	}
	var gotRequires []core.Token
	for _, q := range m.Requires {
		gotRequires = append(gotRequires, q.Token)
		if optional := q.Token == core.Token((*clock.Clock)(nil)) || q.Token == core.Token((*log.Logger)(nil)); q.Optional != optional {
			t.Errorf("requirement %T: Optional = %v, want %v", q.Token, q.Optional, optional)
		}
	}
	if !reflect.DeepEqual(gotRequires, wantRequires) {
		t.Errorf("Requires = %v, want %v", gotRequires, wantRequires)
	}
	if len(m.Resources) != 1 {
		t.Errorf("Resources = %v, want reconcile's migrations", m.Resources)
	}

	r := newModuleRig(t)
	if n := loopGoroutines(); n != 0 {
		t.Fatalf("%d loop goroutines before the drive, want 0", n)
	}
	r.drive(func(_ context.Context, reg *core.Registry) {
		if _, err := core.Resolve[reconcile.Service](reg); err != nil {
			t.Errorf("resolving reconcile.Service: %v", err)
		}
		sources := core.ResolveAll[querykind.Source](reg)
		if len(sources) != 1 {
			t.Fatalf("%d query sources, want 1", len(sources))
		}
		var got, want []string
		for _, k := range sources[0].Kinds() {
			got = append(got, k.Descriptor().Name)
		}
		for _, k := range querykinds.Kinds() {
			want = append(want, k.Descriptor().Name)
		}
		if len(got) != 4 || !slices.Equal(got, want) {
			t.Errorf("kinds = %v, want the four of reconcile %v", got, want)
		}
		started := false
		for deadline := time.Now().Add(moduleWait); !started && time.Now().Before(deadline); runtime.Gosched() {
			started = loopGoroutines() > 0
		}
		if !started {
			t.Error("no loop goroutine while started")
		}
	})
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); runtime.Gosched() {
		if loopGoroutines() == 0 {
			return
		}
	}
	t.Errorf("%d loop goroutines after Stop, want 0", loopGoroutines())
}

// TestModuleFirstCheckAfterInterval checks that the first check comes one
// interval after Start, not at Start, and is saved then.
func TestModuleFirstCheckAfterInterval(t *testing.T) {
	r := newModuleRig(t)
	r.drive(func(ctx context.Context, reg *core.Registry) {
		svc, err := core.Resolve[reconcile.Service](reg)
		if err != nil {
			t.Fatalf("resolving reconcile.Service: %v", err)
		}
		tctx := tenanttest.Enter(t, ctx, "tenant-a")
		waitFor(t, r.roster.lists, "the alive loop's first run")
		if n := len(r.flow.items); n != 0 {
			t.Fatalf("%d checks before the interval, want 0", n)
		}
		if cur, err := svc.Current(tctx, nil); err != nil || !cur.CheckedAt.IsZero() {
			t.Fatalf("Current before the interval = %+v, %v; want no check", cur, err)
		}

		limit := time.Now().Add(moduleWait)
		for r.clock.Waiters() < 2 && time.Now().Before(limit) {
			runtime.Gosched()
		}
		if got, want := r.clock.Deadlines(), []time.Time{t0.Add(moduleInterval), t0.Add(moduleInterval)}; !slices.EqualFunc(got, want, time.Time.Equal) {
			t.Fatalf("the loops wait until %v, want both until %v", got, want)
		}

		seen := svc.ChangeSeq()
		r.clock.Advance(moduleInterval)
		waitFor(t, r.flow.items, "the first check")

		wctx, cancel := context.WithTimeout(ctx, moduleWait)
		defer cancel()
		for {
			cur, err := svc.Current(tctx, nil)
			if err != nil {
				t.Fatalf("Current: %v", err)
			}
			if !cur.CheckedAt.IsZero() {
				if want := t0.Add(moduleInterval); !cur.CheckedAt.Equal(want) {
					t.Errorf("CheckedAt = %v, want %v", cur.CheckedAt, want)
				}
				if n := len(r.flow.items); n != 0 {
					t.Errorf("%d more checks than the one at the interval", n)
				}
				return
			}
			if seen, err = svc.WaitChange(wctx, seen); err != nil {
				t.Fatalf("waiting for the first check to be saved: %v", err)
			}
		}
	})
}

func waitFor(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(moduleWait):
		t.Fatalf("waited for %s", what)
	}
}

// spySandboxes is exec's sandboxes noting the tenant of each List.
type spySandboxes struct {
	exec.Sandboxes
	mu      sync.Mutex
	tenants []tenant.ID
}

func (s *spySandboxes) List(ctx context.Context, q exec.ListQuery) ([]exec.ListedSandbox, error) {
	id, _ := tenant.FromContext(ctx)
	s.mu.Lock()
	s.tenants = append(s.tenants, id)
	s.mu.Unlock()
	return s.Sandboxes.List(ctx, q)
}

// TestAdaptersCarryTenant runs one check of a tenant with one confirmed
// project through the real adapters over the doubles, and checks that every
// read of every double saw the tenant's ctx and that every read of the
// collector ran in one and the same transaction.
func TestAdaptersCarryTenant(t *testing.T) {
	tr := newTrainRig(t)
	tr.confirm(projA, "alpha")
	ledgerRig := newLedgerRig(t)
	flowRec := &tenantRecorder{Fake: &flowtest.Fake{}}
	agentRec := &agentRecords{}
	sandboxes := &spySandboxes{Sandboxes: exectest.New().Sandboxes()}
	database := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(),
		core.Module{Name: reconcile.ModuleName, Resources: Module(moduleOptions).Resources})

	m, err := build(moduleOptions, database.DB(), clocktest.New(t0), lower{
		roster: &roster{t: t, lists: make(chan struct{}, 1)}, flow: flowRec, ledger: ledgerRig.led, agent: agentRec,
		train: tr.fake, sandboxes: sandboxes, projects: tr.ext, observations: tr.ext,
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	if err := m.checker.Check(ctx); err != nil {
		t.Fatalf("Check: %v", err)
	}

	txs := map[*gorm.DB]bool{}
	noteTx := func(who string, tx *gorm.DB) {
		if tx == nil {
			t.Errorf("%s read without a transaction", who)
		}
		txs[tx] = true
	}
	var tenants []tenant.ID
	for _, c := range tr.calls {
		noteTx("train", c.tx)
		tenants = append(tenants, c.tenant)
	}
	for _, c := range agentRec.calls {
		noteTx("agent", c.tx)
		tenants = append(tenants, c.tenant)
	}
	for _, c := range ledgerRig.led.Calls() {
		noteTx("ledger", c.Tx)
	}
	for _, c := range tr.ext.Calls() {
		noteTx("external", c.Tx)
	}
	for _, c := range flowRec.Calls() {
		if c.TxNil {
			t.Errorf("flow %s read without a transaction", c.Method)
		}
	}
	tenants = append(tenants, ledgerRig.tenants...)
	tenants = append(tenants, flowRec.tenants...)
	tenants = append(tenants, sandboxes.tenants...)
	if len(tr.calls) == 0 || len(agentRec.calls) == 0 || len(ledgerRig.tenants) == 0 || len(flowRec.tenants) == 0 || len(sandboxes.tenants) == 0 {
		t.Errorf("a double was not read: train %d, agent %d, ledger %d, flow %d, exec %d",
			len(tr.calls), len(agentRec.calls), len(ledgerRig.tenants), len(flowRec.tenants), len(sandboxes.tenants))
	}
	for _, id := range tenants {
		if id != "tenant-a" {
			t.Errorf("a read ran in tenant %q, want tenant-a", id)
		}
	}
	if len(txs) != 1 {
		t.Errorf("the collector's reads ran in %d transactions, want 1", len(txs))
	}
}
