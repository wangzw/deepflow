// Package stepruntest provides a programmable double of steprun.Runner for
// the tests of the units that run script steps.
//
// Every call is recorded first. A call whose ctx carries no tenant then
// returns a zero Result and an error wrapping tenant.ErrNoTenantInContext
// without calling RunFunc; a call whose RunFunc is unset returns a zero
// Result and an error wrapping ErrNotScripted. The double is safe for
// concurrent use once RunFunc is set; setting it while calls are in flight is
// a data race.
package stepruntest

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
)

// ErrNotScripted is returned, wrapped, by Run when RunFunc is unset.
var ErrNotScripted = errors.New("stepruntest: Run not scripted")

// Fake is a double of steprun.Runner.
type Fake struct {
	RunFunc func(ctx context.Context, req steprun.Request) (steprun.Result, error)

	mu    sync.Mutex
	calls []steprun.Request
}

var _ steprun.Runner = (*Fake)(nil)

// Run implements steprun.Runner.
func (f *Fake) Run(ctx context.Context, req steprun.Request) (steprun.Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	f.mu.Unlock()
	if _, ok := tenant.FromContext(ctx); !ok {
		return steprun.Result{}, fmt.Errorf("stepruntest: Run: %w", tenant.ErrNoTenantInContext)
	}
	if f.RunFunc == nil {
		return steprun.Result{}, ErrNotScripted
	}
	return f.RunFunc(ctx, req)
}

// Calls returns every request so far, in order, failed calls included.
func (f *Fake) Calls() []steprun.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]steprun.Request(nil), f.calls...)
}
