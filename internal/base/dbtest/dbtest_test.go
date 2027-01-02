package dbtest

import (
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
)

func TestThresholdIsBetweenSpeedsDefaultAndInfinity(t *testing.T) {
	if SlowStatementThreshold <= 200*time.Millisecond || SlowStatementThreshold <= 0 {
		t.Fatalf("SlowStatementThreshold = %v, want above speed's 200ms default", SlowStatementThreshold)
	}
}

func TestOpenPassesTheThreshold(t *testing.T) {
	cases := []struct {
		name string
		open func(testing.TB, *sqlitetest.Options)
		opts sqlitetest.Options
		want time.Duration
	}{
		{"Open", func(tb testing.TB, _ *sqlitetest.Options) { Open(tb) }, sqlitetest.Options{}, SlowStatementThreshold},
		{"OpenWith unset", func(tb testing.TB, o *sqlitetest.Options) { OpenWith(tb, *o) }, sqlitetest.Options{DeclarationsOnly: true}, SlowStatementThreshold},
		{"OpenWith named", func(tb testing.TB, o *sqlitetest.Options) { OpenWith(tb, *o) }, sqlitetest.Options{SlowStatementThreshold: time.Minute}, time.Minute},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var got []sqlitetest.Options
			previous := openWith
			openWith = func(_ testing.TB, opts sqlitetest.Options, _ ...core.Module) db.Database {
				got = append(got, opts)
				return nil
			}
			t.Cleanup(func() { openWith = previous })
			c.open(t, &c.opts)
			if len(got) != 1 || got[0].SlowStatementThreshold != c.want {
				t.Fatalf("options passed to sqlitetest = %+v, want one with threshold %v", got, c.want)
			}
			if got[0].DeclarationsOnly != c.opts.DeclarationsOnly {
				t.Errorf("DeclarationsOnly = %v, want %v", got[0].DeclarationsOnly, c.opts.DeclarationsOnly)
			}
		})
	}
}

func TestSettingsCarryTheLocatorAndTheThreshold(t *testing.T) {
	got := Settings("file:/x/y.db")
	if got["dsn"] != "file:/x/y.db" {
		t.Errorf("dsn = %v", got["dsn"])
	}
	if got["slow-statement-threshold"] != SlowStatementThreshold.String() {
		t.Errorf("slow-statement-threshold = %v, want %v", got["slow-statement-threshold"], SlowStatementThreshold.String())
	}
}
