package complete

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
)

// plain returns the test's context, logging to the rig, without a tenant.
func (r *rig) plain() context.Context {
	return log.WithLogger(r.t.Context(), r.logger())
}

// finish moves run from pending to state under tenant id.
func (r *rig) finish(id tenant.ID, run ids.RunID, state telemetry.CompletionState) {
	r.t.Helper()
	err := db.Transact(r.ctx(id), r.db, func(ctx context.Context, tx *gorm.DB) error {
		if err := changeseq.BumpAfterCommit(ctx, r.seq); err != nil {
			return err
		}
		return store.Complete(ctx, tx, run, state)
	})
	if err != nil {
		r.t.Fatalf("complete %s: %v", run, err)
	}
}

// failRuns makes every call of the agent fake return err; nil heals it.
func (r *rig) failRuns(err error) {
	r.runs.mu.Lock()
	defer r.runs.mu.Unlock()
	r.runs.err = err
}

// flagged reports whether run has a row under tenant id and whether that row
// is flagged possibly incomplete.
func (r *rig) flagged(id tenant.ID, run ids.RunID) (exists, flag bool) {
	r.t.Helper()
	d, ok := r.detail(id, run)
	return ok, d.PossiblyIncomplete
}

// endedAgo is a run that ended d before t0 with a total.
func endedAgo(run ids.RunID, d time.Duration) telemetry.RunInfo {
	return telemetry.RunInfo{Run: run, Ended: true, EndedAt: t0.Add(-d), HasTotal: true}
}

// TestMarkFlagsPendingRunningAndRecentEnded checks which runs the startup
// marking flags, that it creates the rows missing for them, and that each
// tenant's runs are marked under that tenant only.
func TestMarkFlagsPendingRunningAndRecentEnded(t *testing.T) {
	r := newRig(t)
	r.store(tenantA, "run-pending", bash(1, "T1", "ls"))
	r.store(tenantA, "run-final", bash(1, "T1", "ls"))
	r.finish(tenantA, "run-final", telemetry.StateIntact)
	r.store(tenantB, "run-b", bash(1, "T1", "ls"))
	r.runs.set(tenantA,
		telemetry.RunInfo{Run: "run-running"},
		endedAgo("run-recent", 10*time.Hour),
		endedAgo("run-old", 100*time.Hour),
		endedAgo("run-final", 10*time.Hour),
		telemetry.RunInfo{Run: "run-never", Ended: true, EndedAt: t0.Add(-10 * time.Hour), NeverStarted: true},
	)
	before := r.seq.ChangeSeq()

	if err := r.c.Mark(r.plain()); err != nil {
		t.Fatalf("Mark: %v", err)
	}

	for _, run := range []ids.RunID{"run-pending", "run-running", "run-recent"} {
		d, ok := r.detail(tenantA, run)
		if !ok || !d.PossiblyIncomplete || d.State != telemetry.StatePending {
			t.Errorf("%s: row %v, flagged %v, state %s; want a flagged pending row", run, ok, d.PossiblyIncomplete, d.State)
		}
	}
	for _, run := range []ids.RunID{"run-old", "run-never"} {
		if ok, _ := r.flagged(tenantA, run); ok {
			t.Errorf("%s got a row", run)
		}
	}
	if d := r.mustDetail(tenantA, "run-final"); d.PossiblyIncomplete || d.State != telemetry.StateIntact {
		t.Errorf("run-final: flagged %v, state %s; want an unflagged intact row", d.PossiblyIncomplete, d.State)
	}
	if ok, flag := r.flagged(tenantB, "run-b"); !ok || !flag {
		t.Errorf("tenant B's pending run: row %v, flagged %v; want a flagged row", ok, flag)
	}
	for _, run := range []ids.RunID{"run-pending", "run-running", "run-recent", "run-old", "run-final", "run-never"} {
		if ok, _ := r.flagged(tenantB, run); ok {
			t.Errorf("tenant A's %s has a row under tenant B", run)
		}
	}
	if ok, _ := r.flagged(tenantA, "run-b"); ok {
		t.Error("tenant B's run-b has a row under tenant A")
	}
	if got := r.seq.ChangeSeq(); got != before+2 {
		t.Errorf("change sequence %d, want %d: one rise per marked tenant", got, before+2)
	}
}

// TestMarkErrorIsReturned checks that a failure of listing the tenants, of
// agent or of the database is returned by Mark and leaves the tenant's runs
// unflagged.
func TestMarkErrorIsReturned(t *testing.T) {
	setup := func(t *testing.T) *rig {
		r := newRig(t)
		r.store(tenantA, "run-pending", bash(1, "T1", "ls"))
		r.runs.set(tenantA, telemetry.RunInfo{Run: "run-running"})
		return r
	}
	unflagged := func(t *testing.T, r *rig) {
		t.Helper()
		if _, flag := r.flagged(tenantA, "run-pending"); flag {
			t.Error("run-pending was flagged")
		}
		if ok, _ := r.flagged(tenantA, "run-running"); ok {
			t.Error("run-running got a row")
		}
	}

	t.Run("tenants", func(t *testing.T) {
		r := setup(t)
		refused := errors.New("catalog down")
		r.tenants.mu.Lock()
		r.tenants.err = refused
		r.tenants.mu.Unlock()
		if err := r.c.Mark(r.plain()); !errors.Is(err, refused) {
			t.Fatalf("Mark = %v, want %v", err, refused)
		}
		unflagged(t, r)
	})

	t.Run("agent", func(t *testing.T) {
		r := setup(t)
		refused := errors.New("agent down")
		r.failRuns(refused)
		if err := r.c.Mark(r.plain()); !errors.Is(err, refused) {
			t.Fatalf("Mark = %v, want %v", err, refused)
		}
		unflagged(t, r)
	})

	t.Run("database", func(t *testing.T) {
		r := setup(t)
		refused := errors.New("flag refused")
		var fail atomic.Bool
		fail.Store(true)
		err := r.db.Callback().Update().Before("gorm:update").Register("test:fail-flag", func(tx *gorm.DB) {
			if fail.Load() && tx.Statement.Table == "telemetry_runs" {
				_ = tx.AddError(refused)
			}
		})
		if err != nil {
			t.Fatalf("register callback: %v", err)
		}
		if err = r.c.Mark(r.plain()); !errors.Is(err, refused) {
			t.Fatalf("Mark = %v, want %v", err, refused)
		}
		unflagged(t, r)

		fail.Store(false)
		if err = r.c.Mark(r.plain()); err != nil {
			t.Fatalf("Mark after the database recovered: %v", err)
		}
		for _, run := range []ids.RunID{"run-pending", "run-running"} {
			if ok, flag := r.flagged(tenantA, run); !ok || !flag {
				t.Errorf("%s after recovery: row %v, flagged %v; want a flagged row", run, ok, flag)
			}
		}
	})
}
