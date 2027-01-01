package runtoken

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
)

type callerKey struct{}

func withCaller(ctx context.Context, c agent.Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, c)
}

// CallerOf returns the caller Layer put into ctx. It returns an error wrapping
// agent.ErrNoCaller when ctx has no caller or when the tenant ctx carries is
// not the caller's.
func CallerOf(ctx context.Context) (agent.Caller, error) {
	c, ok := ctx.Value(callerKey{}).(agent.Caller)
	if !ok {
		return agent.Caller{}, fmt.Errorf("%w: the request passed no run-tenant layer", agent.ErrNoCaller)
	}
	if t, ok := tenant.FromContext(ctx); !ok || t != c.Tenant {
		return agent.Caller{}, fmt.Errorf("%w: the context is not in the caller's tenant", agent.ErrNoCaller)
	}
	return c, nil
}
