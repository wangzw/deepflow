// Package storetest opens a database with flow's tables for the tests of flow's
// store and of the packages that use it.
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
	"github.com/wangzw/deepflow/internal/flow/migrations"
)

// Open returns a handle on a fresh SQLite database of speed's test fixture with
// flow's migrations applied, speed's tenant plugin installed and foreign keys
// on. The database's log records, among them one for each statement SQLite
// refuses, go to t's log; the database is closed when t ends. Tests enter a
// tenant themselves.
func Open(t testing.TB) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: "flow-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
}
