package store

import (
	"context"
	"errors"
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

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/migrations"
)

// openDB returns a handle on a fresh database with exec's tables, speed's
// tenant plugin installed and foreign keys on. The database's log records,
// among them one for each statement SQLite refuses, go to t's log.
func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
}

// tenants is a database opened by openDB and a context for each of two
// tenants.
type tenants struct {
	db     *gorm.DB
	first  context.Context
	second context.Context
}

// openTenants opens a database with openDB and enters two tenants, which are
// not registered in speed's tenant catalog.
func openTenants(t *testing.T) tenants {
	t.Helper()
	return tenants{
		db:     openDB(t),
		first:  tenanttest.Enter(t, t.Context(), "tenant-one"),
		second: tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
}

func insertRow[R any](t *testing.T, handle *gorm.DB, row R) {
	t.Helper()
	if err := handle.Create(&row).Error; err != nil {
		t.Fatalf("insert %T: %v", row, err)
	}
}

// TestTenantFixture checks that the fixture's two contexts are two tenants
// that do not see each other's rows, and that a scoped statement whose context
// carries no tenant is refused.
func TestTenantFixture(t *testing.T) {
	tn := openTenants(t)
	contexts := []context.Context{tn.first, tn.second}
	projects := []ids.ProjectID{ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()}
	row := newSandboxRow(Sandbox{
		ID:        ids.New[ids.SandboxID](),
		Key:       "key",
		Project:   projects[0],
		Kind:      exec.KindSession,
		State:     SandboxCreating,
		CreatedAt: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
	})

	insertRow(t, tn.db.WithContext(tn.first), row)
	var count int64
	if err := tn.db.WithContext(tn.second).Model(&sandboxRow{}).Count(&count).Error; err != nil {
		t.Fatalf("count in the second tenant: %v", err)
	}
	if count != 0 {
		t.Fatalf("second tenant sees %d sandbox rows, want 0", count)
	}

	row.ProjectID = projects[1]
	insertRow(t, tn.db.WithContext(tn.second), row)
	for i, ctx := range contexts {
		var got sandboxRow
		if err := tn.db.WithContext(ctx).Take(&got, "id = ?", row.ID).Error; err != nil {
			t.Fatalf("read in tenant %d: %v", i, err)
		}
		if got.ProjectID != projects[i] {
			t.Errorf("tenant %d reads project %q, want %q", i, got.ProjectID, projects[i])
		}
	}

	noTenant := tn.db.WithContext(t.Context())
	var rows []sandboxRow
	if err := noTenant.Find(&rows).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("read without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
	row.ID = ids.New[ids.SandboxID]()
	if err := noTenant.Create(&row).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("insert without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}
