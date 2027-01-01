package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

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
