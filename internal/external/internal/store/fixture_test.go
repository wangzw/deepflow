package store

import (
	"context"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

const (
	tenantA tenant.ID = "t_alpha"
	tenantB tenant.ID = "t_beta"
)

// fixture is a SQLite database with external's migrations applied and speed's
// tenant isolation installed, and a context in tenantA.
type fixture struct {
	db  db.Database
	ctx context.Context
}

// newFixture opens a fresh fixture. Failed statements are logged to t, so a
// test may provoke them on purpose.
func newFixture(t *testing.T) fixture {
	t.Helper()
	declared := core.Module{Name: external.ModuleName, Resources: []any{migrations.Migrations()}}
	d := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared)
	return fixture{db: d, ctx: enter(t, tenantA)}
}

// enter returns a context carrying tenant id.
func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}
