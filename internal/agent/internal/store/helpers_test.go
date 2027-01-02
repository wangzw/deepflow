package store

import (
	"context"
	"net/url"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/migrations"
	"github.com/wangzw/deepflow/internal/base/dbtest"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
)

// openDB returns a handle on a fresh database with agent's tables, speed's
// tenant plugin installed and foreign keys on.
func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: "agent-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
	}, catalog.Module(), tables).DB()
}

// tenantContexts returns contexts of the two tenants.
func tenantContexts(t *testing.T) (a, b context.Context) {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenantA), tenanttest.Enter(t, context.Background(), tenantB)
}
