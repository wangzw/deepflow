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

// TestTrainUnitKind checks flow.train_unit: the handed dependencies decoded,
// the reports of Get in number order, the filters, the record and the tenant.
func TestTrainUnitKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.train_unit")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, u := range []store.TrainUnit{
			{
				Project: "p1", Unit: "u-1", Approval: "ap-1", HandedAt: t0, HandedPriority: "high", HandedUrgent: true,
				HandedDependencies: []store.DependencyRef{
					{Kind: "unit", Waiting: "u-1", Counterpart: "u-2", Until: "landed", Blocks: "board"},
				},
				Hold: "h-1", Unboard: "withdraw", UnboardFor: "rework", UnboardBy: []string{"architect"},
				Rework: true, ReworkReport: 2, WorktreeOwner: "engine", UpdatedAt: t0.Add(time.Minute),
			},
			{Project: "p1", Unit: "u-2", HandedAt: t0, UpdatedAt: t0.Add(2 * time.Minute)},
			{Project: "p2", Unit: "u-3", Approval: "ap-3", HandedAt: t0, UpdatedAt: t0},
		} {
			if err := f.store.PutTrainUnit(ctx, tx, u); err != nil {
				return err
			}
		}
		for _, r := range []store.TrainReport{
			{
				Project: "p1", Unit: "u-1", No: 5, Kind: "failed", Reason: "tests", Segment: "s-1", Step: "handled",
				Related: true, Payload: json.RawMessage(`{"p":1}`), Answer: json.RawMessage(`{"a":2}`), AnsweredAt: &t0,
				Inapplicable: []store.InapplicableAnswer{{At: t0, Reason: "late"}}, Counted: true, ReceivedAt: t0,
			},
			{Project: "p1", Unit: "u-1", No: 3, Kind: "merged", ReceivedAt: t0.Add(time.Minute)},
			{Project: "p1", Unit: "u-2", No: 4, Kind: "merged", ReceivedAt: t0},
		} {
			if err := f.store.PutTrainReport(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutTrainUnit(ctx, tx, store.TrainUnit{Project: "p1", Unit: "u-1", HandedAt: t0, UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "u-1", "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "u-1", "u-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"unit": []any{"u-2", "u-3"}}, "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"approval": "ap-3"}, "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"held": true}, "u-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"held": false}, "u-2", "u-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"unboarding": true}, "u-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"rework": true}, "u-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"urgent": false}, "u-2", "u-3")
	wantIDs(t, f, f.ctxB, k, nil, "u-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"unit": "u-1"},
		querykind.Summary{ID: "u-1", Title: "u-1", Status: "withdraw", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "u-1", querykind.Record{
		"id": "u-1", "project": "p1", "unit": "u-1", "approval": "ap-1", "handed_at": "2027-01-01T00:00:00Z",
		"handed_priority": "high", "handed_urgent": true,
		"handed_dependencies": []any{map[string]any{
			"kind": "unit", "waiting": "u-1", "counterpart": "u-2", "until": "landed", "blocks": "board",
		}},
		"hold": "h-1", "unboard": "withdraw", "unboard_for": "rework", "unboard_by": []any{"architect"},
		"rework": true, "rework_report": int64(2), "worktree_owner": "engine", "updated_at": "2027-01-01T00:01:00Z",
		"reports": []querykind.Record{
			{
				"no": int64(3), "kind": "merged", "reason": "", "segment": "", "step": "", "related": false,
				"payload": nil, "answer": nil, "answered_at": nil, "inapplicable": nil, "counted": false,
				"received_at": "2027-01-01T00:01:00Z",
			},
			{
				"no": int64(5), "kind": "failed", "reason": "tests", "segment": "s-1", "step": "handled", "related": true,
				"payload": map[string]any{"p": 1.0}, "answer": map[string]any{"a": 2.0},
				"answered_at":  "2027-01-01T00:00:00Z",
				"inapplicable": []any{map[string]any{"at": "2027-01-01T00:00:00Z", "reason": "late"}},
				"counted":      true, "received_at": "2027-01-01T00:00:00Z",
			},
		},
	})
	wantNotFound(t, f, f.ctxA, k, "u-9", "")
}
