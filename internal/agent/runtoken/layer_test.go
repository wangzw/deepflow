package runtoken

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/authn/authntest"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type fakeEnterer struct {
	t       *testing.T
	err     error
	entered []tenant.ID
}

func (f *fakeEnterer) Enter(ctx context.Context, id tenant.ID) (context.Context, error) {
	f.entered = append(f.entered, id)
	if f.err != nil {
		return nil, f.err
	}
	return tenanttest.Enter(f.t, ctx, id), nil
}

// nextHandler records whether the layer handed the request on and the context
// it handed on.
type nextHandler struct {
	ran bool
	ctx context.Context
}

func (n *nextHandler) handle(c *gin.Context) {
	n.ran = true
	n.ctx = c.Request.Context()
	c.Status(http.StatusNoContent)
}

const layerPath = "/api/tools/agent/probe"

func serveLayer(ctx context.Context, e Enterer, next *nextHandler) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST(layerPath, Layer(e).Handler, next.handle)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, layerPath, nil).WithContext(ctx))
	return rec
}

// runIdentity returns ctx carrying the identity the gateway stamps when the
// verifier authenticates c's token.
func runIdentity(t *testing.T, c agent.Caller) context.Context {
	t.Helper()
	return authntest.Context(t, context.Background(),
		authntest.WithAccount(authn.AccountID(accountPrefix+string(c.Run))),
		authntest.WithMethods(authn.MethodClientSecret),
		authntest.WithBoundTenant(string(c.Tenant)),
		authntest.WithAttributes(attributes(c)),
		authntest.WithBackend(VerifierName),
	)
}

func requireProblem(t *testing.T, rec *httptest.ResponseRecorder, status int, typ string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status %d, want %d; body %s", rec.Code, status, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
		t.Errorf("Content-Type %q, want application/problem+json", ct)
	}
	var p struct {
		Type   string `json:"type"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body, err)
	}
	if p.Type != typ || p.Status != status {
		t.Errorf("problem type %q status %d, want %q %d", p.Type, p.Status, typ, status)
	}
}

// TestLayerDeclaration checks the layer's name and its place inside the
// authentication gateway in the identify stage.
func TestLayerDeclaration(t *testing.T) {
	m := Layer(&fakeEnterer{t: t})
	if m.Name != LayerName {
		t.Errorf("Name = %q, want %q", m.Name, LayerName)
	}
	if m.Stage != speedhttp.StageIdentify {
		t.Errorf("Stage = %d, want StageIdentify", m.Stage)
	}
	if !slices.Contains(m.After, core.Token((*authn.Gate)(nil))) {
		t.Errorf("After = %v, does not name the authentication gateway", m.After)
	}
	if m.Handler == nil {
		t.Error("Handler is nil")
	}
}

// TestLayerEntersBoundTenant checks that a request verified by the run-token
// backend runs on in the bound tenant with the whole caller readable.
func TestLayerEntersBoundTenant(t *testing.T) {
	assistant := agent.Caller{
		Tenant:  tenant.ID("tenant-b"),
		Run:     ids.New[ids.RunID](),
		Session: ids.New[ids.SessionID](),
		Kind:    agent.KindAssistant,
		Owner:   agent.Owner{Conversation: ids.New[ids.ConversationID]()},
		Live:    true,
	}
	reviewer := agent.Caller{
		Tenant:  tenant.ID("tenant-c"),
		Run:     ids.New[ids.RunID](),
		Session: ids.New[ids.SessionID](),
		Kind:    agent.KindReviewer,
		Owner: agent.Owner{
			Project:    ids.New[ids.ProjectID](),
			Item:       ids.New[ids.ItemID](),
			Submission: ids.New[ids.SubmissionID](),
		},
		Live: true,
	}
	for name, want := range map[string]agent.Caller{
		"engineer":  liveEngineer(),
		"assistant": assistant,
		"reviewer":  reviewer,
	} {
		t.Run(name, func(t *testing.T) {
			e := &fakeEnterer{t: t}
			next := &nextHandler{}
			rec := serveLayer(runIdentity(t, want), e, next)
			if rec.Code != http.StatusNoContent || !next.ran {
				t.Fatalf("status %d, next ran %t; body %s", rec.Code, next.ran, rec.Body)
			}
			if !slices.Equal(e.entered, []tenant.ID{want.Tenant}) {
				t.Errorf("entered %v, want [%s]", e.entered, want.Tenant)
			}
			if got, ok := tenant.FromContext(next.ctx); !ok || got != want.Tenant {
				t.Errorf("next ran in tenant %q (%t), want %q", got, ok, want.Tenant)
			}
			got, err := CallerOf(next.ctx)
			if err != nil {
				t.Fatalf("CallerOf: %v", err)
			}
			if got != want {
				t.Errorf("CallerOf = %+v, want %+v", got, want)
			}
		})
	}
}

// TestLayerRefusesWithoutRunIdentity checks that a request without an identity
// the run-token backend verified is refused as having no caller.
func TestLayerRefusesWithoutRunIdentity(t *testing.T) {
	c := liveEngineer()
	account := authn.AccountID(accountPrefix + string(c.Run))
	cases := map[string]func(t *testing.T) context.Context{
		"no identity": func(*testing.T) context.Context { return context.Background() },
		"optional route without credential": func(t *testing.T) context.Context {
			return authntest.Anonymous(t, context.Background(), authn.AccessOptional)
		},
		"another backend": func(t *testing.T) context.Context {
			return authntest.Context(t, context.Background(),
				authntest.WithAccount(account),
				authntest.WithBoundTenant(string(c.Tenant)),
				authntest.WithAttributes(attributes(c)),
				authntest.WithBackend("other-backend"),
			)
		},
		"no bound tenant": func(t *testing.T) context.Context {
			return authntest.Context(t, context.Background(),
				authntest.WithAccount(account),
				authntest.WithAttributes(attributes(c)),
				authntest.WithBackend(VerifierName),
			)
		},
		"account outside run.": func(t *testing.T) context.Context {
			return authntest.Context(t, context.Background(),
				authntest.WithAccount(authn.AccountID("svc."+string(c.Run))),
				authntest.WithBoundTenant(string(c.Tenant)),
				authntest.WithAttributes(attributes(c)),
				authntest.WithBackend(VerifierName),
			)
		},
	}
	for name, ctx := range cases {
		t.Run(name, func(t *testing.T) {
			e := &fakeEnterer{t: t}
			next := &nextHandler{}
			rec := serveLayer(ctx(t), e, next)
			requireProblem(t, rec, http.StatusUnauthorized, "agent.no-caller")
			if next.ran {
				t.Error("the next handler ran")
			}
			if len(e.entered) != 0 {
				t.Errorf("entered %v, want no tenant entered", e.entered)
			}
		})
	}
}

// TestLayerMapsTenantErrors checks that a tenant the roster does not serve is
// a 404 and any other failure to enter it a 503.
func TestLayerMapsTenantErrors(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		typ    string
	}{
		{"invalid", tenant.ErrInvalidTenant, http.StatusNotFound, "agent.tenant-not-found"},
		{"disabled", tenant.ErrTenantDisabled, http.StatusNotFound, "agent.tenant-not-found"},
		{"deleted", tenant.ErrTenantDeleted, http.StatusNotFound, "agent.tenant-not-found"},
		{"disabled wrapped", fmt.Errorf("roster: %w", tenant.ErrTenantDisabled), http.StatusNotFound, "agent.tenant-not-found"},
		{"deleted wrapped", fmt.Errorf("roster: %w", tenant.ErrTenantDeleted), http.StatusNotFound, "agent.tenant-not-found"},
		{"roster unreachable", errors.New("roster unreachable"), http.StatusServiceUnavailable, "agent.tenant-unavailable"},
		{"deadline", context.DeadlineExceeded, http.StatusServiceUnavailable, "agent.tenant-unavailable"},
	}
	c := liveEngineer()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := &fakeEnterer{t: t, err: tc.err}
			next := &nextHandler{}
			rec := serveLayer(runIdentity(t, c), e, next)
			requireProblem(t, rec, tc.status, tc.typ)
			if next.ran {
				t.Error("the next handler ran")
			}
			if !slices.Equal(e.entered, []tenant.ID{c.Tenant}) {
				t.Errorf("entered %v, want [%s]", e.entered, c.Tenant)
			}
		})
	}
}
