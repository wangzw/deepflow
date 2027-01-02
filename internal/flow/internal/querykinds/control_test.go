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

// TestControlKind checks flow.control: the request and result decoded, the
// records of Get in position order, the filters, the record and the tenant.
func TestControlKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.control")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, c := range []store.ControlResult{
			{
				ID: "c-1", Project: "p1", Conversation: "conv-1", Words: "pause the project\nnow", Kind: "pause-project",
				Request: json.RawMessage(`{"project":"p1"}`), Step: "applied", Outcome: "applied",
				Result: json.RawMessage(`{"no":1}`), Final: true, CreatedAt: t0, UpdatedAt: t0.Add(time.Minute),
			},
			{ID: "c-2", Project: "p1", Kind: "retry", Outcome: "pending", CreatedAt: t0, UpdatedAt: t0.Add(2 * time.Minute)},
			{
				ID: "c-3", Kind: "set-policy", Outcome: "not-applied", Reason: "invalid", Final: true,
				CreatedAt: t0, UpdatedAt: t0.Add(3 * time.Minute),
			},
		} {
			if _, _, err := f.store.AddControlResult(ctx, tx, c); err != nil {
				return err
			}
		}
		for _, r := range []store.ControlRecord{
			{Control: "c-1", ControlKind: "pause-project", Kind: "outcome", Target: "p1", Outcome: "pending", At: t0},
			{Control: "c-2", ControlKind: "retry", Kind: "outcome", Target: "u-1", Outcome: "pending", At: t0},
			{
				Control: "c-1", ControlKind: "pause-project", Kind: "outcome", Target: "p1", Outcome: "applied",
				Result: json.RawMessage(`{"no":1}`), At: t0.Add(time.Minute),
			},
		} {
			if _, err := f.store.AddControlRecord(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		c := store.ControlResult{ID: "c-1", Kind: "retry", CreatedAt: t0, UpdatedAt: t0}
		_, _, err := f.store.AddControlResult(ctx, tx, c)
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "c-1", "c-2", "c-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "c-1", "c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, "c-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"conversation": "conv-1"}, "c-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "retry"}, "c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"outcome": []any{"pending", "not-applied"}}, "c-2", "c-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"final": true}, "c-1", "c-3")
	wantIDs(t, f, f.ctxB, k, nil, "c-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"kind": "pause-project"},
		querykind.Summary{ID: "c-1", Title: "pause the project", Status: "applied", Time: t0.Add(time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"kind": "retry"},
		querykind.Summary{ID: "c-2", Title: "retry", Status: "pending", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "c-1", querykind.Record{
		"id": "c-1", "project": "p1", "conversation": "conv-1", "words": "pause the project\nnow", "kind": "pause-project",
		"request": map[string]any{"project": "p1"}, "step": "applied", "outcome": "applied", "reason": "",
		"result": map[string]any{"no": 1.0}, "final": true, "created_at": "2027-01-01T00:00:00Z",
		"updated_at": "2027-01-01T00:01:00Z", "position": int64(1),
		"records": []querykind.Record{
			{
				"position": int64(1), "control_kind": "pause-project", "kind": "outcome", "target": "p1",
				"outcome": "pending", "reason": "", "result": nil, "recorded_at": "2027-01-01T00:00:00Z",
			},
			{
				"position": int64(3), "control_kind": "pause-project", "kind": "outcome", "target": "p1",
				"outcome": "applied", "reason": "", "result": map[string]any{"no": 1.0}, "recorded_at": "2027-01-01T00:01:00Z",
			},
		},
	})
	rec, err := f.get(t, f.ctxA, k, "c-3")
	if records, ok := rec["records"].([]querykind.Record); err != nil || !ok || len(records) != 0 {
		t.Errorf("c-3: got %#v, %v; want no records", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "c-4", "")
}
