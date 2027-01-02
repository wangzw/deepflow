// Package storetest opens a database with the ledger's tables for the tests of
// the ledger's packages.
package storetest

import (
	"net/url"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/ledger/migrations"
)

// Open returns a handle on a fresh SQLite database of the test with the
// ledger's migrations applied, speed's tenant plugin installed and foreign keys
// on, as the service opens it. The database's log records, among them one for
// each statement SQLite refuses, go to t's log. Tests enter a tenant with
// speed's tenanttest.Enter.
func Open(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: "ledger-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
}
