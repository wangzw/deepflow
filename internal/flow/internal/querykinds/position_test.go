package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestPositionKind checks flow.position: service-level rows listed, the
// filters, the record and the tenant.
func TestPositionKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.position")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, p := range []store.Position{
			{Project: "p1", Source: "ledger", Position: 7, UpdatedAt: t0.Add(time.Minute)},
			{Project: "p1", Source: "agent", Position: 3, UpdatedAt: t0},
			{Project: "", Source: "ledger", Position: 11, UpdatedAt: t0.Add(2 * time.Minute)},
		} {
			if err := f.store.SetPosition(ctx, tx, p); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.SetPosition(ctx, tx, store.Position{Project: "p9", Source: "own", Position: 1, UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, ":ledger", "p1:agent", "p1:ledger")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:agent", "p1:ledger")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":ledger")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": false}, "p1:agent", "p1:ledger")
	wantIDs(t, f, f.ctxA, k, map[string]any{"source": "ledger"}, ":ledger", "p1:ledger")
	wantIDs(t, f, f.ctxB, k, nil, "p9:own")
	wantSummary(t, f, f.ctxA, k, map[string]any{"service_level": true},
		querykind.Summary{ID: ":ledger", Title: "ledger of the service level", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:ledger", querykind.Record{
		"id": "p1:ledger", "project": "p1", "source": "ledger", "position": int64(7), "updated_at": "2027-01-01T00:01:00Z",
	})
	wantRecord(t, f, f.ctxA, k, ":ledger", querykind.Record{
		"id": ":ledger", "project": "", "source": "ledger", "position": int64(11), "updated_at": "2027-01-01T00:02:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p9:own", "p1:own", "p1")
}
