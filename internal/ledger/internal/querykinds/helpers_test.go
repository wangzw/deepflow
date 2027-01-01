package querykinds

import (
	"context"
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

// testID returns the fixed identifier number n.
func testID[T ids.ID](n int) T {
	return T(fmt.Sprintf("00000000-0000-4000-8000-%012d", n))
}
