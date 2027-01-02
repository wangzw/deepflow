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

// TestStallKind checks flow.stall: cleared stalls listed, the deferred input
// and affected items decoded, the filters, the record and the tenant.
func TestStallKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.stall")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, s := range []store.Stall{
			{
				Project: "p1", Key: "k-1", Kind: "deferred-input", Object: store.Object{Kind: "unit", ID: "u-1"}, Run: "r-1",
				Situation: "input failed", Deferred: &store.InputRef{Source: "agent", Project: "p1", Position: 4, Identity: "i-4"},
				Affected: []ids.ItemID{"u-1", "u-2"}, Detail: "three failures", RecordedAt: t0,
			},
			{
				Project: "p1", Key: "k-2", Kind: "dispatch-stop", StopsDispatch: true, DispatchReason: "usage-limit",
				RecordedAt: t0.Add(time.Minute),
			},
			{Project: "", Key: "k-3", Kind: "assistant-invalid", RecordedAt: t0.Add(2 * time.Minute)},
		} {
			if _, _, err := f.store.AddStall(ctx, tx, s); err != nil {
				return err
			}
		}
		_, err := f.store.ClearStall(ctx, tx, "p1", "k-2", t0.Add(time.Hour))
		return err
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddStall(ctx, tx, store.Stall{Project: "p1", Key: "k-1", Kind: "impossible", RecordedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, ":1", "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, ":1", "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "dispatch-stop", "stops_dispatch": true}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"object": "u-1"}, "p1:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "p1:2", Title: "dispatch-stop of p1", Status: "cleared", Time: t0.Add(time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"service_level": true},
		querykind.Summary{ID: ":1", Title: "assistant-invalid of the service level", Status: "open", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "key": "k-1", "kind": "deferred-input", "object_kind": "unit",
		"object_id": "u-1", "run": "r-1", "situation": "input failed",
		"deferred":       map[string]any{"source": "agent", "project": "p1", "position": 4.0, "identity": "i-4"},
		"affected":       []any{"u-1", "u-2"},
		"stops_dispatch": false, "dispatch_reason": "", "detail": "three failures",
		"recorded_at": "2027-01-01T00:00:00Z", "cleared_at": nil,
	})
	rec, err := f.get(t, f.ctxA, k, "p1:2")
	if err != nil || rec["cleared_at"] != "2027-01-01T01:00:00Z" || rec["stops_dispatch"] != true ||
		rec["deferred"] != nil || rec["affected"] != nil {
		t.Errorf("p1:2: got %#v, %v; want its clearing, the dispatch stop and no input", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p2:1")
}
