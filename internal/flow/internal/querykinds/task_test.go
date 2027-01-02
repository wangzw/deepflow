package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestTaskRecordKind checks flow.task_record: the filters, the summary, the
// record with the architect's unconcluded runs decoded, null when there are
// none, and what the last of them lacked, and the tenant.
func TestTaskRecordKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.task_record")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.TaskRecord{
			{
				Project: "p1", Task: "t-1", ArchitectReturned: true, UnconcludedRuns: []ids.RunID{"r-1", "r-2"},
				UnconcludedMissing: "the plan is missing", UpdatedAt: t0.Add(time.Minute),
			},
			{Project: "p1", Task: "t-2", UpdatedAt: t0},
			{Project: "p2", Task: "t-3", UpdatedAt: t0},
		} {
			if err := f.store.PutTaskRecord(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutTaskRecord(ctx, tx, store.TaskRecord{Project: "p1", Task: "t-1", UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "t-1", "t-2", "t-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "t-1", "t-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"task": []any{"t-2", "t-3"}}, "t-2", "t-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"architect_returned": true}, "t-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"architect_returned": false}, "t-2", "t-3")
	wantIDs(t, f, f.ctxB, k, nil, "t-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"task": "t-1"},
		querykind.Summary{ID: "t-1", Title: "t-1", Status: "architect returned", Time: t0.Add(time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"task": "t-2"},
		querykind.Summary{ID: "t-2", Title: "t-2", Time: t0})
	wantRecord(t, f, f.ctxA, k, "t-1", querykind.Record{
		"id": "t-1", "project": "p1", "task": "t-1", "architect_returned": true,
		"unconcluded_runs": []any{"r-1", "r-2"}, "unconcluded_missing": "the plan is missing", "updated_at": "2027-01-01T00:01:00Z",
	})
	rec, err := f.get(t, f.ctxA, k, "t-2")
	if runs, ok := rec["unconcluded_runs"]; err != nil || !ok || runs != nil || rec["unconcluded_missing"] != "" {
		t.Errorf("t-2: got %#v, %v; want null unconcluded runs and nothing missing", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "t-9")
}
