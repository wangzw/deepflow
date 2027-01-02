// Package dbtest opens the SQLite databases of deepflow's tests through
// speed's test fixture with one slow-statement threshold for all of them.
package dbtest

import (
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
)

// SlowStatementThreshold is the duration above which a test database writes a
// statement as slow. It is well over what migrations take on a loaded host and
// stays finite, so a statement that is truly slow still shows.
const SlowStatementThreshold = 2 * time.Second

var openWith = sqlitetest.OpenWith

// Open is sqlitetest.Open with the test threshold.
func Open(t testing.TB, modules ...core.Module) db.Database {
	t.Helper()
	return OpenWith(t, sqlitetest.Options{}, modules...)
}

// OpenWith is sqlitetest.OpenWith with the test threshold, unless opts names
// another one.
func OpenWith(t testing.TB, opts sqlitetest.Options, modules ...core.Module) db.Database {
	t.Helper()
	if opts.SlowStatementThreshold == 0 {
		opts.SlowStatementThreshold = SlowStatementThreshold
	}
	return openWith(t, opts, modules...)
}

// Settings returns the db.sqlite settings of a test that assembles its own
// configuration: the locator and the test threshold.
func Settings(dsn string) map[string]any {
	return map[string]any{"dsn": dsn, "slow-statement-threshold": SlowStatementThreshold.String()}
}
