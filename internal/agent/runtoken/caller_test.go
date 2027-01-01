package runtoken

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent"
)

// TestCallerOf checks that there is no caller without the layer, nor in a
// context whose tenant is not the caller's.
func TestCallerOf(t *testing.T) {
	want := liveEngineer()
	next := &nextHandler{}
	if rec := serveLayer(runIdentity(t, want), &fakeEnterer{t: t}, next); rec.Code != http.StatusNoContent {
		t.Fatalf("layer answered %d; body %s", rec.Code, rec.Body)
	}
	if got, err := CallerOf(next.ctx); err != nil || got != want {
		t.Fatalf("CallerOf behind the layer = %+v, %v; want %+v", got, err, want)
	}

	cases := map[string]context.Context{
		"no layer":              context.Background(),
		"tenant without layer":  tenanttest.Enter(t, context.Background(), want.Tenant),
		"another tenant":        tenanttest.Enter(t, next.ctx, tenant.ID("tenant-other")),
		"across tenants":        tenant.CrossTenant(next.ctx),
		"caller without tenant": withCaller(context.Background(), want),
	}
	for name, ctx := range cases {
		got, err := CallerOf(ctx)
		if !errors.Is(err, agent.ErrNoCaller) {
			t.Errorf("%s: CallerOf error = %v, want agent.ErrNoCaller", name, err)
		}
		if got != (agent.Caller{}) {
			t.Errorf("%s: CallerOf = %+v, want the zero caller", name, got)
		}
	}
}
