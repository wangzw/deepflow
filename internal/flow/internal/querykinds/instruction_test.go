package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestInstructionKind checks flow.instruction: deleted instructions are
// listed with their time, the filters, the record and the tenant.
func TestInstructionKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.instruction")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, d := range []store.Directive{
			{ID: "i-1", Project: "p1", Words: "keep commits small", Control: "c-1", AddedAt: t0.Add(time.Minute)},
			{ID: "i-2", Project: "p1", Words: "no force pushes", AddedAt: t0.Add(2 * time.Minute)},
			{ID: "i-3", Project: "p2", Words: "prefer tests", AddedAt: t0.Add(3 * time.Minute)},
		} {
			if _, _, err := f.store.AddDirective(ctx, tx, d); err != nil {
				return err
			}
		}
		_, err := f.store.DeleteDirective(ctx, tx, "i-1", t0.Add(time.Hour), "c-d")
		return err
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddDirective(ctx, tx, store.Directive{ID: "i-1", Project: "p1", Words: "other tenant", AddedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"deleted": true}, "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"deleted": false}, "p1:2", "p2:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"deleted": true},
		querykind.Summary{ID: "p1:1", Title: "keep commits small", Status: "deleted", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "instruction": "i-1", "project": "p1", "no": int64(1), "words": "keep commits small",
		"control": "c-1", "added_at": "2027-01-01T00:01:00Z", "deleted_at": "2027-01-01T01:00:00Z",
		"delete_control": "c-d",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p3:1", "i-1")
	wantNotFound(t, f, f.ctxB, k, "p1:2")
}
