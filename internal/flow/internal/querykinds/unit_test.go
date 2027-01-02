package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestWorktreeKind checks flow.worktree: the statuses, the filters, the
// record and the tenant.
func TestWorktreeKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.worktree")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, w := range []store.Worktree{
			{
				Project: "p1", Unit: "u-1", Needed: true, ChangesCode: true, RequestedBy: "engine", Ready: true,
				Path: "wt/u-1", Branch: "task/u-1", StartCommit: "abc", StartSource: "unit", StartUnit: "u-0",
				PreparedAt: &t0, UpdatedAt: t0.Add(time.Minute),
			},
			{Project: "p1", Unit: "u-2", Needed: true, Rebuild: true, StartSource: "target", UpdatedAt: t0},
			{Project: "p2", Unit: "u-3", UpdatedAt: t0},
		} {
			if err := f.store.PutWorktree(ctx, tx, w); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutWorktree(ctx, tx, store.Worktree{Project: "p1", Unit: "u-1", UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "u-1", "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p2"}, "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"unit": "u-2"}, "u-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"needed": true}, "u-1", "u-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"ready": false}, "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"rebuild": true}, "u-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"changes_code": true}, "u-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"start_source": "target"}, "u-2")
	wantIDs(t, f, f.ctxB, k, nil, "u-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"unit": "u-1"},
		querykind.Summary{ID: "u-1", Title: "u-1", Status: "ready", Time: t0.Add(time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"unit": "u-2"},
		querykind.Summary{ID: "u-2", Title: "u-2", Status: "needed", Time: t0})
	wantSummary(t, f, f.ctxA, k, map[string]any{"unit": "u-3"},
		querykind.Summary{ID: "u-3", Title: "u-3", Status: "not needed", Time: t0})
	wantRecord(t, f, f.ctxA, k, "u-1", querykind.Record{
		"id": "u-1", "project": "p1", "unit": "u-1", "needed": true, "changes_code": true, "requested_by": "engine",
		"ready": true, "rebuild": false, "path": "wt/u-1", "branch": "task/u-1", "start_commit": "abc",
		"start_source": "unit", "start_unit": "u-0", "prepared_at": "2027-01-01T00:00:00Z",
		"updated_at": "2027-01-01T00:01:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "u-9")
}

// TestUnitRecordKind checks flow.unit_record: the JSON columns decoded, null
// ones as null, the hold marks of Get in hold order with the credentials they
// wait for, the filters, the record and the tenant.
func TestUnitRecordKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.unit_record")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.UnitRecord{
			{
				Project: "p1", Unit: "u-1", HandedPlanVersion: 3,
				PendingReturn: &store.PendingReturn{Kind: "submit", Run: "r-1", At: t0},
				EngineCheck:   &store.EngineCheck{Submission: "sub-1", At: t0},
				CheckFailures: []store.CheckFailure{{At: t0, Reason: "lint"}},
				UrgentBranch:  "main", UpdatedAt: t0.Add(time.Minute),
				WithheldCredentials: &store.WithheldCredentials{Version: 3, Names: []string{"npm"}},
				Revisit: &store.Revisit{
					Key: "look-1", At: t0, Run: "r-1", Submission: "sub-1", Resumes: 2, First: t0, Pending: "pd-1",
				},
				Concluded: "s-review",
			},
			{Project: "p1", Unit: "u-2", UpdatedAt: t0},
			{Project: "p2", Unit: "u-3", UpdatedAt: t0},
		} {
			if err := f.store.PutUnitRecord(ctx, tx, r); err != nil {
				return err
			}
		}
		for _, m := range []store.HoldMark{
			{Project: "p1", Unit: "u-1", Hold: "h-2", Report: 4, ReReview: true},
			{Project: "p1", Unit: "u-1", Hold: "h-1", Loop: "review", Credentials: []string{"npm"}},
			{Project: "p1", Unit: "u-2", Hold: "h-3"},
		} {
			if err := f.store.PutHoldMark(ctx, tx, m); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutUnitRecord(ctx, tx, store.UnitRecord{Project: "p1", Unit: "u-1", UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "u-1", "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "u-1", "u-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"unit": "u-3"}, "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"urgent": true}, "u-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"urgent": false}, "u-2", "u-3")
	wantIDs(t, f, f.ctxB, k, nil, "u-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"unit": "u-1"},
		querykind.Summary{ID: "u-1", Title: "u-1", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "u-1", querykind.Record{
		"id": "u-1", "project": "p1", "unit": "u-1", "handed_plan_version": int64(3),
		"pending_return": map[string]any{"kind": "submit", "run": "r-1", "at": "2027-01-01T00:00:00Z"},
		"engine_check":   map[string]any{"submission": "sub-1", "at": "2027-01-01T00:00:00Z"},
		"check_failures": []any{map[string]any{"at": "2027-01-01T00:00:00Z", "reason": "lint"}},
		"urgent_branch":  "main", "updated_at": "2027-01-01T00:01:00Z",
		"withheld_credentials": map[string]any{"version": 3.0, "names": []any{"npm"}},
		"revisit": map[string]any{
			"key": "look-1", "at": "2027-01-01T00:00:00Z", "run": "r-1", "submission": "sub-1", "resumes": 2.0,
			"first": "2027-01-01T00:00:00Z", "pending": "pd-1",
		},
		"concluded": "s-review",
		"hold_marks": []querykind.Record{
			{"hold": "h-1", "report": int64(0), "re_review": false, "loop": "review", "credentials": []any{"npm"}},
			{"hold": "h-2", "report": int64(4), "re_review": true, "loop": "", "credentials": nil},
		},
	})
	rec, err := f.get(t, f.ctxA, k, "u-3")
	if marks, ok := rec["hold_marks"].([]querykind.Record); err != nil || !ok || len(marks) != 0 {
		t.Errorf("u-3: got %#v, %v; want no hold marks", rec, err)
	}
	if rec["withheld_credentials"] != nil || rec["revisit"] != nil || rec["concluded"] != "" {
		t.Errorf("u-3: got %#v; want null withheld credentials and revisit, no concluded session", rec)
	}
	wantNotFound(t, f, f.ctxA, k, "u-9")
}
