package assembly

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/runner"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// digestLookup finds callers by the digest of their token.
type digestLookup map[string]agent.Caller

func (l digestLookup) IdentifyToken(_ context.Context, digest string) (agent.Caller, error) {
	c, ok := l[digest]
	if !ok {
		return agent.Caller{}, agent.ErrUnknownRun
	}
	return c, nil
}

// TestTokensIssuedVerify checks that the issuer returns a run token and its
// runtoken digest, that runtoken's verifier authenticates the token through a
// lookup on that digest while a second token stays unknown, and that no log
// line carries either value.
func TestTokensIssuedVerify(t *testing.T) {
	var issuer runner.Tokens = tokens{}
	value, digest, err := issuer.Issue()
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := issuer.Issue()
	if err != nil {
		t.Fatal(err)
	}
	if !runtoken.ValidShape(value) || digest != runtoken.Digest(value) || other == value {
		t.Fatalf("issued %d bytes with digest %q and a second token equal: %t; want a run token, its digest and a new value each time",
			len(value), digest, other == value)
	}

	at := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	caller := agent.Caller{
		Tenant: "tenant-a", Run: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](), Kind: agent.KindEngineer,
		Owner: agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()}, Live: true,
	}
	v := runtoken.NewVerifier(digestLookup{digest: caller}, clocktest.New(at))
	var logs bytes.Buffer
	ctx := log.WithLogger(context.Background(), slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	scheme := strings.ToLower(agent.RunScheme)
	want := authn.Authenticated(authn.Principal{
		Account:     authn.AccountID("run." + string(caller.Run)),
		Methods:     []authn.Method{authn.MethodClientSecret},
		Assurance:   authn.AssuranceSingle,
		AuthTime:    at,
		BoundTenant: string(caller.Tenant),
		Attributes: map[string]string{
			"deepflow.session": string(caller.Session), "deepflow.kind": string(caller.Kind),
			"deepflow.project": string(caller.Owner.Project), "deepflow.item": string(caller.Owner.Item),
		},
	})
	if got := v.Verify(ctx, authn.Credential{Scheme: scheme, Value: value}); fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
		t.Errorf("verdict on the issued token %#v, want %#v", got, want)
	}
	if got := v.Verify(ctx, authn.Credential{Scheme: scheme, Value: other}); fmt.Sprintf("%#v", got) == fmt.Sprintf("%#v", want) {
		t.Error("a second issued token authenticates as the first")
	}
	if strings.Contains(logs.String(), value) || strings.Contains(logs.String(), other) {
		t.Error("a log line carries an issued token")
	}
}
