package querykinds_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestPlanBatchKind checks flow.plan_batch: the members of Get in the order
// stored, the filters, the summary, the record and the tenant.
func TestPlanBatchKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.plan_batch")
	settled := t0.Add(time.Hour)
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, b := range []store.PlanBatch{
			{
				Project: "p1", Task: "t-1", Run: "r-1", Step: "applied", Reasons: json.RawMessage(`["new"]`),
				Members: []store.BatchMember{
					{Unit: "u-2", Version: 2, Conclusion: "accepted", Detail: json.RawMessage(`{"n":1}`)},
					{Unit: "u-1", Version: 1},
				},
				CreatedAt: t0, SettledAt: &settled,
			},
			{Project: "p1", Task: "t-2", Step: "compare", CreatedAt: t0.Add(time.Minute)},
			{Project: "p2", Task: "t-3", Step: "compare", CreatedAt: t0},
		} {
			if _, err := f.store.AddPlanBatch(ctx, tx, b); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.AddPlanBatch(ctx, tx, store.PlanBatch{Project: "p1", CreatedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"task": "t-3"}, "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"step": "compare"}, "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false}, "p1:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "p1:1", Title: "batch 1 of p1", Status: "settled", Time: t0})
	wantSummary(t, f, f.ctxA, k, map[string]any{"task": "t-2"},
		querykind.Summary{ID: "p1:2", Title: "batch 2 of p1", Status: "open", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "task": "t-1", "run": "r-1", "step": "applied",
		"reasons": []any{"new"}, "created_at": "2027-01-01T00:00:00Z", "settled_at": "2027-01-01T01:00:00Z",
		"members": []querykind.Record{
			{"unit": "u-2", "version": int64(2), "conclusion": "accepted", "detail": map[string]any{"n": 1.0}},
			{"unit": "u-1", "version": int64(1), "conclusion": "", "detail": nil},
		},
	})
	rec, err := f.get(t, f.ctxA, k, "p1:2")
	if members, ok := rec["members"].([]querykind.Record); err != nil || !ok || len(members) != 0 {
		t.Errorf("p1:2: got %#v, %v; want no members", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p1", "p1:x")
}

// TestDispatchEntryKind checks flow.dispatch_entry: the waiting, running and
// settled statuses, the filters, the record and the tenant.
func TestDispatchEntryKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.dispatch_entry")
	started, settled := t0.Add(time.Minute), t0.Add(time.Hour)
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, e := range []store.DispatchEntry{
			{
				Project: "p1", Kind: "compare", TargetBranch: "main", Batches: []int64{1, 2}, Session: "s-1",
				CreatedAt: t0, StartedAt: &started, SettledAt: &settled, Outcome: "ok",
			},
			{Project: "p1", Kind: "compare", TargetBranch: "dev", CreatedAt: t0.Add(time.Minute), StartedAt: &started},
			{Project: "p2", Kind: "check", TargetBranch: "main", CreatedAt: t0.Add(2 * time.Minute)},
		} {
			if _, err := f.store.AddDispatchEntry(ctx, tx, e); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.AddDispatchEntry(ctx, tx, store.DispatchEntry{Project: "p1", CreatedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "check"}, "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"target_branch": "main"}, "p1:1", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"session": "s-1"}, "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"started": false}, "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"outcome": "ok"}, "p1:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"outcome": "ok"},
		querykind.Summary{ID: "p1:1", Title: "compare on main", Status: "ok", Time: t0})
	wantSummary(t, f, f.ctxA, k, map[string]any{"target_branch": "dev"},
		querykind.Summary{ID: "p1:2", Title: "compare on dev", Status: "running", Time: t0.Add(time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"project": "p2"},
		querykind.Summary{ID: "p2:1", Title: "check on main", Status: "waiting", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "kind": "compare", "target_branch": "main",
		"batches": []any{1.0, 2.0}, "session": "s-1", "created_at": "2027-01-01T00:00:00Z",
		"started_at": "2027-01-01T00:01:00Z", "settled_at": "2027-01-01T01:00:00Z", "outcome": "ok",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p3:1")
}

// TestDispatcherRunKind checks flow.dispatcher_run: one record per project,
// the replaced record, the running and idle statuses, the filters, the record
// and the tenant.
func TestDispatcherRunKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.dispatcher_run")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.DispatcherRun{
			{Project: "p1", Run: "r-1", RecordedAt: t0},
			{Project: "p2", Processed: "r-2", RecordedAt: t0.Add(time.Minute)},
			{Project: "p1", Run: "r-3", Processed: "r-1", RecordedAt: t0.Add(2 * time.Minute)},
		} {
			if err := f.store.PutDispatcherRun(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutDispatcherRun(ctx, tx, store.DispatcherRun{Project: "p3", Run: "r-9", RecordedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1", "p2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p2"}, "p2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"run": "r-3"}, "p1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"run": "r-1"})
	wantIDs(t, f, f.ctxA, k, map[string]any{"processed_run": []any{"r-1", "r-2"}}, "p1", "p2")
	wantIDs(t, f, f.ctxB, k, nil, "p3")
	wantSummary(t, f, f.ctxA, k, nil,
		querykind.Summary{ID: "p1", Title: "dispatcher runs of p1", Status: "running", Time: t0.Add(2 * time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"project": "p2"},
		querykind.Summary{ID: "p2", Title: "dispatcher runs of p2", Status: "idle", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1", querykind.Record{
		"id": "p1", "project": "p1", "run": "r-3", "processed_run": "r-1", "recorded_at": "2027-01-01T00:02:00Z",
	})
	wantRecord(t, f, f.ctxA, k, "p2", querykind.Record{
		"id": "p2", "project": "p2", "run": "", "processed_run": "r-2", "recorded_at": "2027-01-01T00:01:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p3", "p1:1")
}
