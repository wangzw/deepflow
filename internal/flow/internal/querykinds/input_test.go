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

// TestInputKind checks flow.input: the payload decoded, the numbers in the
// identifier, the filters, the record and the tenant.
func TestInputKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.input")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, in := range []store.Input{
			{Project: "p1", Kind: "event", Identity: "e-1", Payload: json.RawMessage(`{"n":1,"ok":true}`), At: t0},
			{Project: "p1", Kind: "tick", Identity: "t-1", At: t0.Add(time.Minute)},
			{Project: "", Kind: "event", Identity: "e-2", Payload: json.RawMessage(`[1]`), At: t0.Add(2 * time.Minute)},
		} {
			if _, _, err := f.store.AddInput(ctx, tx, in); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddInput(ctx, tx, store.Input{Project: "p1", Kind: "event", Identity: "e-1", At: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, ":1", "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": []any{"tick"}}, "p1:2")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"kind": "tick"},
		querykind.Summary{ID: "p1:2", Title: "tick t-1 of p1", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "seq": int64(1), "kind": "event", "identity": "e-1",
		"payload": map[string]any{"n": 1.0, "ok": true}, "at": "2027-01-01T00:00:00Z",
	})
	if rec, err := f.get(t, f.ctxA, k, "p1:2"); err != nil || rec["payload"] != nil {
		t.Errorf("p1:2: got %#v, %v; want a null payload", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p1:01", "p2:1")
}
