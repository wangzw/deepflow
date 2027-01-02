package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestRequirementKind checks flow.requirement: withdrawn requirements are
// listed, the filters, the summary, the record and the tenant.
func TestRequirementKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.requirement")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range []store.Requirement{
			{
				ID: "r1", Project: "p1", Words: "add a login page\nwith a form", Statement: "login", DesignDoc: "docs/login.md",
				TargetBranch: "main", Completion: "form works", Conversation: "conv-1", Control: "c-1", SubmittedAt: t0.Add(time.Minute),
			},
			{ID: "r2", Project: "p2", Words: "drop the cache", Control: "c-2", SubmittedAt: t0.Add(2 * time.Minute)},
			{ID: "r3", Project: "p1", Words: "rename the tool", Control: "c-3", SubmittedAt: t0.Add(3 * time.Minute)},
		} {
			if _, _, err := f.store.AddRequirement(ctx, tx, r); err != nil {
				return err
			}
		}
		_, err := f.store.WithdrawRequirement(ctx, tx, "r2", t0.Add(time.Hour), "c-w")
		return err
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddRequirement(ctx, tx, store.Requirement{
			ID: "r1", Project: "p1", Words: "other tenant", Control: "c-1", SubmittedAt: t0,
		})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "r1", "r2", "r3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "r1", "r3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": []any{"p1", "p2"}}, "r1", "r2", "r3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"withdrawn": true}, "r2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"withdrawn": false}, "r1", "r3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": []any{}})
	wantIDs(t, f, f.ctxB, k, nil, "r1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"withdrawn": true},
		querykind.Summary{ID: "r2", Title: "drop the cache", Status: "withdrawn", Time: t0.Add(2 * time.Minute)})
	wantSummary(t, f, f.ctxA, k, map[string]any{"project": "p1"},
		querykind.Summary{ID: "r1", Title: "add a login page", Status: "submitted", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "r1", querykind.Record{
		"id": "r1", "project": "p1", "words": "add a login page\nwith a form", "statement": "login",
		"design_doc": "docs/login.md", "target_branch": "main", "completion": "form works",
		"conversation": "conv-1", "control": "c-1", "submitted_at": "2027-01-01T00:01:00Z",
		"withdrawn_at": nil, "withdraw_control": "",
	})
	rec, err := f.get(t, f.ctxA, k, "r2")
	if err != nil || rec["withdrawn_at"] != "2027-01-01T01:00:00Z" || rec["withdraw_control"] != "c-w" {
		t.Errorf("r2: got %#v, %v; want its withdrawal", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "r9", "")
	wantNotFound(t, f, f.ctxB, k, "r2")
}
