package querykinds

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// tenantCtx returns a context that carries a tenant.
func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("tenant-a"))
}

// requireNoTenant reports a failure unless err is the error of a call whose
// context carries no tenant.
func requireNoTenant(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("a call without a tenant: got %v, want tenant.ErrNoTenantInContext", err)
	}
}

// testID returns the fixed identifier number n.
func testID[T ids.ID](n int) T {
	return T(fmt.Sprintf("00000000-0000-4000-8000-%012d", n))
}
