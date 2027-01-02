// Package storetest opens a database with train's tables for the tests of
// train's store and of the code that uses it.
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
	"github.com/wangzw/deepflow/internal/train/migrations"
)

// Open returns a handle on a fresh SQLite database of the test with train's
// migrations applied, speed's tenant plugin installed and foreign keys on, as
// the service opens it. Every statement on it needs a tenant in its context.
// The database's log records, among them one for each statement SQLite
// refuses, go to t's log. It fails the test when the database cannot be
// opened and closes it in the test's cleanup; call it on the test's goroutine.
func Open(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: "train-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
}
