package writestest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writestest"
)

func TestFakeStoreContract(t *testing.T) {
	writestest.RunStoreContract(t, func(t *testing.T) writestest.Fixture {
		return writestest.Fixture{
			Store: writestest.NewStore(),
			Enter: func(t *testing.T, id tenant.ID) context.Context {
				return tenanttest.Enter(t, context.Background(), id)
			},
		}
	})
}

func TestFakeStoreInjectsErrors(t *testing.T) {
	s := writestest.NewStore()
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	boom := errors.New("boom")
	rec := writes.Record{
		Key:     "k1",
		Project: "p",
		Op:      forge.Op{Kind: forge.OpOpenIssue, Item: "item"},
		State:   writes.StateSucceeded,
	}
	issue := &external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "i1"}, Open: true}

	s.FailNext(writestest.MethodPut, boom)
	if err := s.Put(ctx, rec, issue); !errors.Is(err, boom) {
		t.Fatalf("Put = %v, want the injected error", err)
	}
	if got := s.Records(ctx); len(got) != 0 {
		t.Errorf("Records after an injected Put error = %v, want none", got)
	}
	if got := s.Issues(ctx, "p"); len(got) != 0 {
		t.Errorf("Issues after an injected Put error = %v, want none", got)
	}
	if err := s.Put(ctx, rec, issue); err != nil {
		t.Fatalf("Put after the injected error: %v", err)
	}
	if got := s.Records(ctx); len(got) != 1 {
		t.Errorf("Records = %v, want one", got)
	}
	if got := s.Issues(ctx, "p"); len(got) != 1 || got[0].Issue.Ref != "i1" {
		t.Errorf("Issues = %v, want the recorded issue", got)
	}

	s.FailNext(writestest.MethodAddTargetBranch, boom)
	if err := s.AddTargetBranch(ctx, "p", "main"); !errors.Is(err, boom) {
		t.Fatalf("AddTargetBranch = %v, want the injected error", err)
	}
	if got := s.TargetBranches(ctx, "p"); len(got) != 0 {
		t.Errorf("TargetBranches after an injected error = %v, want none", got)
	}
	if err := s.AddTargetBranch(ctx, "p", "main"); err != nil {
		t.Fatal(err)
	}
	if got := s.TargetBranches(ctx, "p"); len(got) != 1 || got[0] != "main" {
		t.Errorf("TargetBranches = %v, want [main]", got)
	}
}
