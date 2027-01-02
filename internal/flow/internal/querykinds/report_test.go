package querykinds_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestReportKind checks flow.report: a report is found from either project
// filter, the progress filter, decoded JSON, the record and the tenant.
func TestReportKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.report")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.Report{
			{
				ID: "rp-1", Project: "p1", FromProject: "p2", FromTask: "t-9", Follows: "rp-0", Content: "please fix\nthe build",
				KnownItems: json.RawMessage(`["u-1"]`), Basis: []ids.DecisionID{"d-1", "d-2"}, Progress: "triaging",
				Completions: 2, ReceivedAt: t0.Add(time.Minute), UpdatedAt: t0.Add(2 * time.Minute),
			},
			{
				ID: "rp-2", Project: "p2", FromProject: "p1", Content: "done", Progress: "accepted",
				Conclusion: json.RawMessage(`{"item":"u-5"}`), UserAnswer: json.RawMessage(`{"ok":true}`),
				ReceivedAt: t0, UpdatedAt: t0.Add(3 * time.Minute),
			},
			{
				ID: "rp-3", Project: "p3", FromProject: "p1", Content: "later", Progress: "declined",
				ReceivedAt: t0, UpdatedAt: t0.Add(4 * time.Minute),
			},
		} {
			if err := f.store.PutReport(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutReport(ctx, tx, store.Report{ID: "rp-1", Project: "p1", FromProject: "p2", Progress: "triaging", ReceivedAt: t0, UpdatedAt: t0})
	})

	wantIDs(t, f, f.ctxA, k, nil, "rp-1", "rp-2", "rp-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "rp-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"from_project": "p1"}, "rp-2", "rp-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1", "from_project": "p1"})
	wantIDs(t, f, f.ctxA, k, map[string]any{"progress": []any{"accepted", "declined"}}, "rp-2", "rp-3")
	wantIDs(t, f, f.ctxB, k, nil, "rp-1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"progress": "accepted"},
		querykind.Summary{ID: "rp-2", Title: "done", Status: "accepted", Time: t0.Add(3 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "rp-1", querykind.Record{
		"id": "rp-1", "project": "p1", "from_project": "p2", "from_task": "t-9", "follows": "rp-0",
		"content": "please fix\nthe build", "known_items": []any{"u-1"}, "basis": []any{"d-1", "d-2"},
		"progress": "triaging", "conclusion": nil, "answer": nil, "completions": int64(2),
		"received_at": "2027-01-01T00:01:00Z", "updated_at": "2027-01-01T00:02:00Z", "withdrawn_at": nil,
	})
	rec, err := f.get(t, f.ctxA, k, "rp-2")
	if err != nil || len(rec["conclusion"].(map[string]any)) != 1 || rec["answer"].(map[string]any)["ok"] != true {
		t.Errorf("rp-2: got %#v, %v; want decoded conclusion and answer", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "rp-9", "")
	wantNotFound(t, f, f.ctxB, k, "rp-2")
}
