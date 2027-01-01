package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestIdentifyAcrossTenants checks that Identify finds a run by identifier in
// whichever tenant holds it, with no tenant in ctx or with another one.
func TestIdentifyAcrossTenants(t *testing.T) {
	f := newFixture(t)
	project, item := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	sa := newSession(agent.KindEngineer, project, item, t0)
	ra := newRun(sa.ID, t0)
	sb := newSession(agent.KindReviewer, project, item, t0)
	sb.SubmissionID = ids.New[ids.SubmissionID]()
	rb := newRun(sb.ID, t0).end(t0.Add(time.Minute))
	f.put(t, f.ctxA, sa, ra)
	f.put(t, f.ctxB, sb, rb)

	for name, ctx := range map[string]context.Context{"no tenant": context.Background(), "tenant A": f.ctxA, "tenant B": f.ctxB} {
		got, err := f.store.Identify(ctx, ra.ID)
		want := agent.Caller{Tenant: tenantA, Run: ra.ID, Session: sa.ID, Kind: agent.KindEngineer, Owner: agent.Owner{Project: project, Item: item}, Live: true}
		if err != nil || got != want {
			t.Errorf("%s, run of A: %+v, %v; want %+v", name, got, err, want)
		}
		got, err = f.store.Identify(ctx, rb.ID)
		want = agent.Caller{Tenant: tenantB, Run: rb.ID, Session: sb.ID, Kind: agent.KindReviewer, Owner: agent.Owner{Project: project, Item: item, Submission: sb.SubmissionID}}
		if err != nil || got != want {
			t.Errorf("%s, run of B: %+v, %v; want %+v", name, got, err, want)
		}
		if _, err := f.store.Identify(ctx, "missing"); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("%s, unknown run: err = %v, want ErrUnknownRun", name, err)
		}
	}
	if _, err := f.store.Run(context.Background(), nil, ra.ID); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("a scoped read without a tenant: err = %v, want ErrNoTenantInContext", err)
	}
}

// TestIdentifyToken checks the identification by token digest: across
// tenants, live or ended, and that an empty or unknown digest finds nothing.
func TestIdentifyToken(t *testing.T) {
	f := newFixture(t)
	sa := newSession(agent.KindTriager, ids.New[ids.ProjectID](), "", t0)
	sa.ReportID = ids.New[ids.ReportID]()
	ra := newRun(sa.ID, t0)
	ra.TokenDigest = "digest-a"
	sb := newSession(agent.KindAssistant, "", "", t0)
	sb.ConversationID = ids.New[ids.ConversationID]()
	rb := newRun(sb.ID, t0).end(t0.Add(time.Minute))
	rb.TokenDigest = "digest-b"
	untokened := newRun(sb.ID, t0.Add(time.Hour))
	f.put(t, f.ctxA, sa, ra)
	f.put(t, f.ctxB, sb, rb, untokened)

	got, err := f.store.IdentifyToken(context.Background(), "digest-a")
	want := agent.Caller{Tenant: tenantA, Run: ra.ID, Session: sa.ID, Kind: agent.KindTriager, Owner: agent.Owner{Project: sa.ProjectID, Report: sa.ReportID}, Live: true}
	if err != nil || got != want {
		t.Errorf("digest-a: %+v, %v; want %+v", got, err, want)
	}
	got, err = f.store.IdentifyToken(f.ctxA, "digest-b")
	want = agent.Caller{Tenant: tenantB, Run: rb.ID, Session: sb.ID, Kind: agent.KindAssistant, Owner: agent.Owner{Conversation: sb.ConversationID}}
	if err != nil || got != want {
		t.Errorf("digest-b from tenant A: %+v, %v; want %+v", got, err, want)
	}
	for _, digest := range []string{"", "digest-c", "digest-"} {
		if _, err := f.store.IdentifyToken(f.ctxB, digest); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("digest %q: err = %v, want ErrUnknownRun", digest, err)
		}
	}
}
