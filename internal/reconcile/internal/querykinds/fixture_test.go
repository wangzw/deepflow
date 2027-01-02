package querykinds

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
	"github.com/wangzw/deepflow/internal/reconcile/migrations"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

var t0 = time.Date(2027, 1, 1, 5, 17, 15, 123456789, time.UTC)

// at returns the instant minutes after t0.
func at(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

func ptr[T any](v T) *T { return &v }

// projectID returns the canonical identifier text of project n.
func projectID(n int) ids.ProjectID {
	return ids.ProjectID(fmt.Sprintf("00000000-0000-4000-8000-%012d", n))
}

// itemID returns the canonical identifier text of item n.
func itemID(n int) ids.ItemID {
	return ids.ItemID(fmt.Sprintf("00000000-0000-4000-9000-%012d", n))
}

// item returns item n of project p as an object.
func item(p ids.ProjectID, n int) reconcile.Object {
	return reconcile.Object{Project: p, Kind: reconcile.ObjectItem, ID: string(itemID(n))}
}

// mustKey returns a function that takes a cause key constructor's results
// and fails the test when the key could not be built.
func mustKey(t *testing.T) func(reconcile.CauseKey, error) reconcile.CauseKey {
	return func(k reconcile.CauseKey, err error) reconcile.CauseKey {
		t.Helper()
		if err != nil {
			t.Fatalf("building a cause key: %v", err)
		}
		return k
	}
}

// fixture is a migrated database with reconcile's tables, the store that
// writes them, and two tenants.
type fixture struct {
	db     *gorm.DB
	clock  *clocktest.Manual
	stalls *reconciletest.FakeStallSource
	store  *store.Store
	// ctx carries tenant-a, other carries tenant-b.
	ctx   context.Context
	other context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	module := core.Module{
		Name:      reconcile.ModuleName,
		Resources: []any{db.Migrations{FS: migrations.FS}},
	}
	handle := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), module).DB()
	clock := clocktest.New(t0)
	stalls := &reconciletest.FakeStallSource{}
	s, err := store.New(store.Config{DB: handle, Seq: changeseq.New(), Stalls: stalls, Clock: clock})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return &fixture{
		db:     handle,
		clock:  clock,
		stalls: stalls,
		store:  s,
		ctx:    tenanttest.Enter(t, context.Background(), "tenant-a"),
		other:  tenanttest.Enter(t, context.Background(), "tenant-b"),
	}
}

// saveCheck stores r for the tenant in ctx through the store's write path.
func (f *fixture) saveCheck(t *testing.T, ctx context.Context, r store.CheckResult) {
	t.Helper()
	if err := f.store.SaveCheck(ctx, r); err != nil {
		t.Fatalf("SaveCheck at %v: %v", r.At, err)
	}
}

// recordAlive records the alive instant when, and gap when not nil, for the
// tenant in ctx.
func (f *fixture) recordAlive(t *testing.T, ctx context.Context, when time.Time, gap *reconcile.Period) {
	t.Helper()
	if err := f.store.RecordAlive(ctx, when, gap); err != nil {
		t.Fatalf("RecordAlive at %v: %v", when, err)
	}
}

// markKnown marks the present anomaly with key known at when, for the tenant
// in ctx, and fails the test when the mark is not applied.
func (f *fixture) markKnown(t *testing.T, ctx context.Context, when time.Time, key reconcile.CauseKey, reason string) {
	t.Helper()
	f.clock.Set(when)
	res, err := f.store.MarkKnown(ctx, key, reason)
	if err != nil || !res.Applied {
		t.Fatalf("MarkKnown(%s) = %+v, %v; want it applied", key, res, err)
	}
}

// read runs fn in a read-only transaction of the tenant in ctx, as intake
// runs a kind, and returns fn's error.
func (f *fixture) read(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return dbtx.ReadOnly(ctx, f.db, nil, fn)
}
