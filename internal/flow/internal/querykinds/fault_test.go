package querykinds_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestBranchFaultKind checks flow.branch_fault: the evidence and cause
// decoded, branch names with a slash or colon in the identifier, the filters,
// the record and the tenant.
func TestBranchFaultKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.branch_fault")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, bf := range []store.BranchFault{
			{
				Project: "p1", TargetBranch: "release/1:x", Step: "repairing", Evidence: json.RawMessage(`{"e":1}`),
				Cause: json.RawMessage(`{"c":"x"}`), CauseAt: &t0, Task: "t-1", RepairUnits: []ids.ItemID{"u-1"},
				Pending: "pd-1", OpenedAt: t0, UpdatedAt: t0.Add(time.Hour),
			},
			{Project: "p1", TargetBranch: "main", Step: "analysing", OpenedAt: t0, UpdatedAt: t0.Add(time.Minute)},
			{Project: "p2", TargetBranch: "main", Step: "repairing", Task: "t-2", OpenedAt: t0, UpdatedAt: t0},
		} {
			if err := f.store.PutBranchFault(ctx, tx, bf); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutBranchFault(ctx, tx, store.BranchFault{Project: "p1", TargetBranch: "main", OpenedAt: t0, UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:main", "p1:release/1:x", "p2:main")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:main", "p1:release/1:x")
	wantIDs(t, f, f.ctxA, k, map[string]any{"target_branch": "main"}, "p1:main", "p2:main")
	wantIDs(t, f, f.ctxA, k, map[string]any{"step": "repairing"}, "p1:release/1:x", "p2:main")
	wantIDs(t, f, f.ctxA, k, map[string]any{"task": "t-2"}, "p2:main")
	wantIDs(t, f, f.ctxB, k, nil, "p1:main")
	wantSummary(t, f, f.ctxA, k, map[string]any{"step": "analysing"},
		querykind.Summary{ID: "p1:main", Title: "main", Status: "analysing", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:release/1:x", querykind.Record{
		"id": "p1:release/1:x", "project": "p1", "target_branch": "release/1:x", "step": "repairing",
		"evidence": map[string]any{"e": 1.0}, "cause": map[string]any{"c": "x"}, "cause_at": "2027-01-01T00:00:00Z",
		"task": "t-1", "repair_units": []any{"u-1"}, "pending": "pd-1", "opened_at": "2027-01-01T00:00:00Z",
		"updated_at": "2027-01-01T01:00:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:dev", "p1", "p3:main")
}
