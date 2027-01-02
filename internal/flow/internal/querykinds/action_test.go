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

// TestActionKind checks flow.action: finished actions listed, the count of
// advancing actions of the object in Get, the filters, the record and the
// tenant.
func TestActionKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.action")
	started, next, finished := t0.Add(time.Minute), t0.Add(time.Hour), t0.Add(2*time.Hour)
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		unit := store.Object{Kind: "unit", ID: "u-1"}
		for _, a := range []store.Action{
			{
				Key: "a-1", Project: "p1", Kind: "dispatch", Object: unit, Advancing: true, Purpose: "run the unit",
				Payload: json.RawMessage(`{"session":"s-1"}`), Status: "retrying", Tries: 2, Failures: 1, Counted: 1,
				StartedFailures: 1, Attempts: 3,
				RecordedAt: t0, StartedAt: &started, NextTryAt: &next, FirstFailureAt: &started,
				LastError: "sandbox busy", Cause: "sandbox",
			},
			{
				Key: "a-2", Project: "p1", Kind: "notify", Object: unit, Status: "done", RecordedAt: t0.Add(time.Minute),
				FinishedAt: &finished, Result: json.RawMessage(`{"sent":true}`),
			},
			{Key: "a-3", Kind: "sweep", Object: store.Object{Kind: "project", ID: "p2"}, Status: "pending", RecordedAt: t0.Add(2 * time.Minute)},
		} {
			if _, _, err := f.store.AddAction(ctx, tx, a); err != nil {
				return err
			}
		}
		for range 2 {
			if _, err := f.store.BumpActionSequence(ctx, tx, "p1", unit); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddAction(ctx, tx, store.Action{
			Key: "a-1", Project: "p1", Kind: "dispatch", Object: store.Object{Kind: "unit", ID: "u-1"}, Status: "pending",
			RecordedAt: t0,
		})
		if err != nil {
			return err
		}
		_, err = f.store.BumpActionSequence(ctx, tx, "p1", store.Object{Kind: "unit", ID: "u-1"})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "a-1", "a-2", "a-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "a-1", "a-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, "a-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "notify"}, "a-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"object_kind": "unit", "object": "u-1"}, "a-1", "a-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"status": []any{"retrying", "pending"}}, "a-1", "a-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"advancing": true}, "a-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, "a-1", "a-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false}, "a-2")
	wantIDs(t, f, f.ctxB, k, nil, "a-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "a-2", Title: "notify on unit u-1", Status: "done", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "a-1", querykind.Record{
		"id": "a-1", "key": "a-1", "seq": int64(1), "project": "p1", "kind": "dispatch", "object_kind": "unit",
		"object_id": "u-1", "advancing": true, "purpose": "run the unit", "payload": map[string]any{"session": "s-1"},
		"status": "retrying", "tries": int64(2), "failures": int64(1), "counted": int64(1),
		"started_failures": int64(1), "attempts": int64(3),
		"recorded_at": "2027-01-01T00:00:00Z", "started_at": "2027-01-01T00:01:00Z",
		"next_try_at": "2027-01-01T01:00:00Z", "first_failure_at": "2027-01-01T00:01:00Z", "finished_at": nil,
		"last_error": "sandbox busy", "cause": "sandbox", "result": nil, "advancing_count": int64(2),
	})
	rec, err := f.get(t, f.ctxA, k, "a-3")
	if err != nil || rec["advancing_count"] != int64(0) {
		t.Errorf("a-3: got %#v, %v; want no advancing actions counted", rec, err)
	}
	if rec, err = f.get(t, f.ctxB, k, "a-1"); err != nil || rec["advancing_count"] != int64(1) {
		t.Errorf("a-1 of the other tenant: got %#v, %v; want its own count of 1", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "a-4", "")
}
