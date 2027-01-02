package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestRunRecordKind checks flow.run_record: the records of each object and
// role ordered by their key, the filters, the summary, the record and the
// tenant.
func TestRunRecordKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.run_record")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.RunRecord{
			{Project: "p1", Object: store.Object{Kind: "unit", ID: "u-1"}, Role: "engineer", Run: "r-2", Processed: "r-1", RecordedAt: t0},
			{Project: "p1", Object: store.Object{Kind: "unit", ID: "u-1"}, Role: "reviewer", Processed: "r-3", RecordedAt: t0.Add(time.Minute)},
			{Project: "p1", Object: store.Object{Kind: "task", ID: "t-1"}, Role: "architect", Run: "r-4", RecordedAt: t0.Add(2 * time.Minute)},
			{Project: "p2", Object: store.Object{Kind: "report", ID: "rep-1"}, Role: "triager", RecordedAt: t0.Add(3 * time.Minute)},
		} {
			if err := f.store.PutRunRecord(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutRunRecord(ctx, tx, store.RunRecord{
			Project: "p1", Object: store.Object{Kind: "unit", ID: "u-9"}, Role: "engineer", Run: "r-9", RecordedAt: t0,
		})
	})

	all := []string{"p1:task:t-1:architect", "p1:unit:u-1:engineer", "p1:unit:u-1:reviewer", "p2:report:rep-1:triager"}
	wantIDs(t, f, f.ctxA, k, nil, all...)
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, all[:3]...)
	wantIDs(t, f, f.ctxA, k, map[string]any{"object_kind": "unit"}, all[1:3]...)
	wantIDs(t, f, f.ctxA, k, map[string]any{"object": "u-1", "session_kind": "reviewer"}, "p1:unit:u-1:reviewer")
	wantIDs(t, f, f.ctxA, k, map[string]any{"current": true}, all[:2]...)
	wantIDs(t, f, f.ctxA, k, map[string]any{"current": false}, all[2:]...)
	wantIDs(t, f, f.ctxB, k, nil, "p1:unit:u-9:engineer")
	wantSummary(t, f, f.ctxA, k, map[string]any{"session_kind": "engineer"},
		querykind.Summary{ID: "p1:unit:u-1:engineer", Title: "engineer of unit u-1", Status: "running", Time: t0})
	wantSummary(t, f, f.ctxA, k, map[string]any{"object_kind": "report"},
		querykind.Summary{ID: "p2:report:rep-1:triager", Title: "triager of report rep-1", Status: "idle", Time: t0.Add(3 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:unit:u-1:engineer", querykind.Record{
		"id": "p1:unit:u-1:engineer", "project": "p1", "object_kind": "unit", "object_id": "u-1",
		"session_kind": "engineer", "run": "r-2", "processed_run": "r-1", "recorded_at": "2027-01-01T00:00:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:unit:u-1:architect", "p1:unit:u-9:engineer", "p1:unit:u-1")
}
