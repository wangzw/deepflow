package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// backfill backfills run in a transaction the caller opens with db.Transact
// in ctx.
func (f *writeFixture) backfill(ctx context.Context, run ids.RunID, u agent.UsageBackfill) error {
	return db.Transact(ctx, f.handle, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.BackfillUsage(ctx, tx, run, u)
	})
}

// runSnapshot is a run's row and its usage rows.
type runSnapshot struct {
	Run   RunRow
	Usage []RunModelUsageRow
}

func (f *writeFixture) snapshot(t *testing.T, ctx context.Context, run ids.RunID) runSnapshot {
	t.Helper()
	return runSnapshot{Run: f.runRow(t, ctx, run), Usage: f.usageRows(t, ctx, run)}
}

// TestBackfillOnlyThisRun checks that a backfill writes only its own run,
// that it gives the same records before and after the next run ends, and that
// a second backfill replaces the first.
func TestBackfillOnlyThisRun(t *testing.T) {
	f := newWriteFixture(t)
	session := ids.New[ids.SessionID]()
	runs := []ids.RunID{ids.New[ids.RunID](), ids.New[ids.RunID](), ids.New[ids.RunID]()}
	fill := agent.UsageBackfill{Usage: *use(25, mu("opus", 2, 1), mu("opus", 1, 0)), PossiblyLow: true}
	// Tenant A backfills the killed run after the next run ends, tenant B
	// before, with the same identifiers.
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		f.beginIn(t, ctx, session, runs[0], true, true)
		f.recordEnd(t, ctx, runs[0], agent.OutcomeNoResult, use(100, mu("opus", 10, 1)), "")
		f.clock.Advance(time.Minute)
		f.beginIn(t, ctx, session, runs[1], false, false)
		f.recordEnd(t, ctx, runs[1], agent.OutcomeStopped, nil, port.EndValueNotLeft)
	}
	if err := f.backfill(f.ctxB, runs[1], fill); err != nil {
		t.Fatal(err)
	}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		f.clock.Advance(time.Minute)
		f.beginIn(t, ctx, session, runs[2], false, false)
		f.recordEnd(t, ctx, runs[2], agent.OutcomeNoResult, use(130, mu("opus", 13, 2)), "")
	}
	first, third := f.snapshot(t, f.ctxA, runs[0]), f.snapshot(t, f.ctxA, runs[2])
	if err := f.backfill(f.ctxA, runs[1], fill); err != nil {
		t.Fatal(err)
	}
	if got := f.snapshot(t, f.ctxA, runs[0]); !reflect.DeepEqual(got, first) {
		t.Errorf("the earlier run changed: %+v, want %+v", got, first)
	}
	if got := f.snapshot(t, f.ctxA, runs[2]); !reflect.DeepEqual(got, third) {
		t.Errorf("the later run changed: %+v, want %+v", got, third)
	}

	wants := []*agent.RunUsage{
		{Usage: *use(100, mu("opus", 10, 1)), Source: agent.UsageSourceTotal},
		{Usage: *use(25, mu("opus", 3, 1)), Source: agent.UsageSourceBackfill, PossiblyLow: true},
		{Usage: *use(30, mu("opus", 3, 1)), Source: agent.UsageSourceTotal},
	}
	for i, run := range runs {
		for k, ctx := range []context.Context{f.ctxA, f.ctxB} {
			if got := f.usageOf(t, ctx, run); !reflect.DeepEqual(got, wants[i]) {
				t.Errorf("tenant %d run %d: usage %+v, want %+v", k, i, got, wants[i])
			}
		}
	}

	second := agent.UsageBackfill{Usage: agent.Usage{Models: []agent.ModelUsage{mu("haiku", 5, 5)}, Cost: 7, NoCost: true}}
	if err := f.backfill(f.ctxA, runs[1], second); err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	want := &agent.RunUsage{Usage: second.Usage, Source: agent.UsageSourceBackfill}
	if got := f.usageOf(t, f.ctxA, runs[1]); !reflect.DeepEqual(got, want) {
		t.Errorf("after the second backfill: %+v, want %+v", got, want)
	}
	if got := f.usageOf(t, f.ctxB, runs[1]); !reflect.DeepEqual(got, wants[1]) {
		t.Errorf("tenant B's run after tenant A's second backfill: %+v, want %+v", got, wants[1])
	}
	if got := f.snapshot(t, f.ctxA, runs[2]); !reflect.DeepEqual(got, third) {
		t.Errorf("the later run changed after the second backfill: %+v", got)
	}
}

// TestBackfillRefusals checks the refusals of BackfillUsage, that a nil tx or
// one outside a transaction is refused before any statement, and that a
// refused call writes nothing and raises no sequence when the caller commits
// anyway.
func TestBackfillRefusals(t *testing.T) {
	f := newWriteFixture(t)
	session := ids.New[ids.SessionID]()
	total, open := ids.New[ids.RunID](), ids.New[ids.RunID]()
	f.beginIn(t, f.ctxA, session, total, true, true)
	f.recordEnd(t, f.ctxA, total, agent.OutcomeNoResult, use(100, mu("opus", 10, 1)), "")
	f.clock.Advance(time.Minute)
	f.beginIn(t, f.ctxA, session, open, false, false)
	fill := agent.UsageBackfill{Usage: *use(5, mu("opus", 1, 1))}
	before := []runSnapshot{f.snapshot(t, f.ctxA, total), f.snapshot(t, f.ctxA, open)}
	seq := f.changes.ChangeSeq()

	statements := 0
	count := func(*gorm.DB) { statements++ }
	cb := f.handle.Callback()
	for _, err := range []error{
		cb.Query().Before("gorm:query").Register("test:count-query", count),
		cb.Row().Before("gorm:row").Register("test:count-row", count),
		cb.Raw().Before("gorm:raw").Register("test:count-raw", count),
		cb.Create().Before("gorm:create").Register("test:count-create", count),
		cb.Update().Before("gorm:update").Register("test:count-update", count),
		cb.Delete().Before("gorm:delete").Register("test:count-delete", count),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for name, tx := range map[string]*gorm.DB{"nil tx": nil, "handle outside a transaction": f.handle} {
		statements = 0
		err := f.store.BackfillUsage(f.ctxA, tx, total, fill)
		if !errors.Is(err, dbtx.ErrNotTransaction) || !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrNotTransaction and ErrInvalidRequest", name, err)
		}
		if statements != 0 {
			t.Errorf("%s: %d statements before the refusal, want none", name, statements)
		}
	}
	for _, c := range []struct {
		name string
		ctx  context.Context
		run  ids.RunID
		want error
	}{
		{"unknown run", f.ctxA, ids.New[ids.RunID](), agent.ErrUnknownRun},
		{"run of the other tenant", f.ctxB, total, agent.ErrUnknownRun},
		{"run without an outcome", f.ctxA, open, agent.ErrNotBackfillable},
		{"run with a total", f.ctxA, total, agent.ErrNotBackfillable},
	} {
		var got error
		err := db.Transact(c.ctx, f.handle, func(ctx context.Context, tx *gorm.DB) error {
			got = f.store.BackfillUsage(ctx, tx, c.run, fill)
			return nil
		})
		if err != nil || !errors.Is(got, c.want) {
			t.Errorf("%s: err = %v, commit %v; want %v", c.name, got, err, c.want)
		}
	}
	if got := f.changes.ChangeSeq(); got != seq {
		t.Errorf("sequence after refused backfills %d, want %d", got, seq)
	}
	for i, run := range []ids.RunID{total, open} {
		if got := f.snapshot(t, f.ctxA, run); !reflect.DeepEqual(got, before[i]) {
			t.Errorf("run %d changed: %+v, want %+v", i, got, before[i])
		}
	}
}

// TestBackfillBumpsAfterCallerCommit checks that the change sequence rises
// after the caller's transaction commits, not inside it and not on rollback,
// and that a transaction not opened with db.Transact is refused.
func TestBackfillBumpsAfterCallerCommit(t *testing.T) {
	f := newWriteFixture(t)
	session, run := ids.New[ids.SessionID](), ids.New[ids.RunID]()
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		f.beginIn(t, ctx, session, run, true, true)
		f.recordEnd(t, ctx, run, agent.OutcomeLost, nil, port.EndValueNotLeft)
	}
	fill := agent.UsageBackfill{Usage: *use(5, mu("opus", 1, 1))}
	seq := f.changes.ChangeSeq()
	err := db.Transact(f.ctxA, f.handle, func(ctx context.Context, tx *gorm.DB) error {
		if berr := f.store.BackfillUsage(ctx, tx, run, fill); berr != nil {
			return berr
		}
		if got := f.changes.ChangeSeq(); got != seq {
			t.Errorf("sequence inside the caller's transaction %d, want %d", got, seq)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.changes.ChangeSeq(); got != seq+1 {
		t.Errorf("sequence after the caller's commit %d, want %d", got, seq+1)
	}
	committed := f.snapshot(t, f.ctxA, run)
	if committed.Run.UsageSource != agent.UsageSourceBackfill {
		t.Fatalf("usage source after the commit %q", committed.Run.UsageSource)
	}

	errRollback := errors.New("roll back")
	other := agent.UsageBackfill{Usage: *use(9, mu("haiku", 2, 2))}
	err = db.Transact(f.ctxA, f.handle, func(ctx context.Context, tx *gorm.DB) error {
		if berr := f.store.BackfillUsage(ctx, tx, run, other); berr != nil {
			return berr
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("rolled back backfill: err = %v", err)
	}
	//archtest:allow-direct-tx proves that a transaction db.Transact did not open refuses the backfill
	err = f.handle.WithContext(f.ctxA).Transaction(func(tx *gorm.DB) error {
		return f.store.BackfillUsage(tx.Statement.Context, tx, run, other)
	})
	if !errors.Is(err, db.ErrNoAfterCommit) {
		t.Errorf("backfill in a GORM transaction: err = %v, want db.ErrNoAfterCommit", err)
	}
	if got := f.changes.ChangeSeq(); got != seq+1 {
		t.Errorf("sequence after the rollback and the refusal %d, want %d", got, seq+1)
	}
	if got := f.snapshot(t, f.ctxA, run); !reflect.DeepEqual(got, committed) {
		t.Errorf("the run changed after the rollback and the refusal: %+v, want %+v", got, committed)
	}
	if got := f.usageOf(t, f.ctxB, run); got != nil {
		t.Errorf("tenant B's run has usage %+v", got)
	}
}
