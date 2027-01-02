package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestPolicyKind checks flow.policy: the document decoded, the filter, the
// record and the tenant.
func TestPolicyKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.policy")
	putPolicy(t, f, f.ctxA, "p1", `{"limits":{"sessions":3},"on":true}`, "c-1", t0.Add(time.Minute))
	putPolicy(t, f, f.ctxA, "p2", ``, "c-2", t0.Add(2*time.Minute))
	putPolicy(t, f, f.ctxB, "p3", `{}`, "c-3", t0)

	wantIDs(t, f, f.ctxA, k, nil, "p1", "p2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p2"}, "p2")
	wantIDs(t, f, f.ctxB, k, nil, "p3")
	wantSummary(t, f, f.ctxA, k, nil, querykind.Summary{ID: "p1", Title: "policy of p1", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1", querykind.Record{
		"id": "p1", "project": "p1", "control": "c-1", "updated_at": "2027-01-01T00:01:00Z",
		"document": map[string]any{"limits": map[string]any{"sessions": 3.0}, "on": true},
	})
	if rec, err := f.get(t, f.ctxA, k, "p2"); err != nil || rec["document"] != nil {
		t.Errorf("p2: got %#v, %v; want a null document", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "p3", "")
}

// TestPauseKind checks flow.pause: ended pauses are listed, the open filter,
// the integer number in the identifier, the record and the tenant.
func TestPauseKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.pause")
	addPause(t, f, f.ctxA, "p1", t0, false)
	addPause(t, f, f.ctxA, "p1", t0.Add(2*time.Hour), true)
	addPause(t, f, f.ctxA, "p2", t0.Add(time.Hour), false)
	addPause(t, f, f.ctxB, "p1", t0, true)

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false}, "p1:1", "p2:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": true},
		querykind.Summary{ID: "p1:2", Title: "pause 2 of p1", Status: "open", Time: t0.Add(2 * time.Hour)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "p1:1", Title: "pause 1 of p1", Status: "ended", Time: t0})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "started_at": "2027-01-01T00:00:00Z",
		"ended_at": "2027-01-01T00:30:00Z", "pause_control": "pause", "resume_control": "resume",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p1:02", "p3:1")
}

// TestDispatchStopKind checks flow.dispatch_stop: ended stops are listed, the
// reason and open filters, the record with its times and the object its
// latest retry dispatched, and the tenant.
func TestDispatchStopKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.dispatch_stop")
	retry, reset, trial := t0.Add(3*time.Hour), t0.Add(2*time.Hour), t0.Add(90*time.Minute)
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, d := range []store.DispatchStop{
			{
				Project: "p1", Reason: "usage-limit", StartedAt: t0, NextTryAt: &retry, ResetAt: &reset, Detail: "weekly limit",
				Trial: store.Object{Kind: "unit", ID: "u-7"}, TrialAt: &trial,
			},
			{Project: "p1", Reason: "login-expired", StartedAt: t0.Add(time.Minute)},
			{Project: "p2", Reason: "usage-limit", StartedAt: t0.Add(2 * time.Minute)},
		} {
			if _, err := f.store.StartDispatchStop(ctx, tx, d); err != nil {
				return err
			}
		}
		ended := t0.Add(time.Hour)
		return f.store.PutDispatchStop(ctx, tx, store.DispatchStop{
			Project: "p1", No: 2, Reason: "login-expired", StartedAt: t0.Add(time.Minute), EndedAt: &ended,
		})
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.StartDispatchStop(ctx, tx, store.DispatchStop{Project: "p1", Reason: "usage-limit", StartedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"reason": "usage-limit"}, "p1:1", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, "p1:1", "p2:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false, "reason": []any{"login-expired"}}, "p1:2")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "p1:2", Title: "login-expired stop 2 of p1", Status: "ended", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "reason": "usage-limit", "started_at": "2027-01-01T00:00:00Z",
		"ended_at": nil, "next_try_at": "2027-01-01T03:00:00Z", "reset_at": "2027-01-01T02:00:00Z", "detail": "weekly limit",
		"trial_kind": "unit", "trial_id": "u-7", "trial_at": "2027-01-01T01:30:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p3:1")
}
