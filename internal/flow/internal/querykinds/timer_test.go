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

// TestTimerKind checks flow.timer: the payload decoded, the keys with a colon,
// the filters including the due time, the record and the tenant.
func TestTimerKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.timer")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, tm := range []store.Timer{
			{
				Project: "p1", Key: "silent:r-1", Kind: "run-silent", Object: store.Object{Kind: "run", ID: "r-1"},
				DueAt: t0.Add(time.Hour), Payload: json.RawMessage(`{"after":"1h"}`), CreatedAt: t0,
			},
			{Project: "p1", Key: "wake", Kind: "wake", DueAt: t0.Add(3 * time.Hour), CreatedAt: t0},
			{Project: "", Key: "sweep", Kind: "sweep", DueAt: t0.Add(2 * time.Hour), CreatedAt: t0},
		} {
			if err := f.store.PutTimer(ctx, tx, tm); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutTimer(ctx, tx, store.Timer{Project: "p1", Key: "wake", DueAt: t0, CreatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, ":sweep", "p1:silent:r-1", "p1:wake")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:silent:r-1", "p1:wake")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":sweep")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "wake"}, "p1:wake")
	wantIDs(t, f, f.ctxA, k, map[string]any{"object_kind": "run"}, "p1:silent:r-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"due_before": "2027-01-01T02:30:00Z"}, ":sweep", "p1:silent:r-1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:wake")
	wantSummary(t, f, f.ctxA, k, map[string]any{"kind": "sweep"},
		querykind.Summary{ID: ":sweep", Title: "sweep of the service level", Time: t0.Add(2 * time.Hour)})
	wantRecord(t, f, f.ctxA, k, "p1:silent:r-1", querykind.Record{
		"id": "p1:silent:r-1", "project": "p1", "key": "silent:r-1", "kind": "run-silent", "object_kind": "run",
		"object_id": "r-1", "due_at": "2027-01-01T01:00:00Z", "payload": map[string]any{"after": "1h"},
		"created_at": "2027-01-01T00:00:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:silent", "p2:wake")
}
