package querykinds

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/migrations"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
)

var t0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// fixture is a migrated database and one context per tenant.
type fixture struct {
	handle     *gorm.DB
	ctxA, ctxB context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	tables := core.Module{Name: "agent-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
	}, catalog.Module(), tables).DB()
	return &fixture{
		handle: handle,
		ctxA:   tenanttest.Enter(t, context.Background(), tenantA),
		ctxB:   tenanttest.Enter(t, context.Background(), tenantB),
	}
}

// put writes rows in the tenant of ctx.
func (f *fixture) put(t *testing.T, ctx context.Context, rows ...any) {
	t.Helper()
	for _, r := range rows {
		if err := f.handle.WithContext(ctx).Create(r).Error; err != nil {
			t.Fatalf("create %T: %v", r, err)
		}
	}
}

// read runs fn in a read-only transaction of the tenant of ctx.
func (f *fixture) read(t *testing.T, ctx context.Context, fn func(tx *gorm.DB)) {
	t.Helper()
	err := dbtx.ReadOnly(ctx, f.handle, nil, func(tx *gorm.DB) error {
		fn(tx)
		return nil
	})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
}

func newSession(kind agent.SessionKind, project ids.ProjectID, item ids.ItemID, created time.Time) *store.SessionRow {
	return &store.SessionRow{
		ID: ids.New[ids.SessionID](), Kind: kind, ProjectID: project, ItemID: item,
		State: agent.SessionIdle, CreatedAt: created,
	}
}

func newRun(session ids.SessionID, started time.Time) *store.RunRow {
	return &store.RunRow{ID: ids.New[ids.RunID](), SessionID: session, StartedAt: started}
}
