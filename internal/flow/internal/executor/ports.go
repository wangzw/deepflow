package executor

import (
	"context"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// LineWaker wakes a project's processing line. The executor calls Wake after
// a commit that added an own input of project; project is empty for the
// service-level line, and ctx carries the tenant.
type LineWaker interface {
	Wake(ctx context.Context, project ids.ProjectID)
}

// SnapshotLoader loads the snapshot that Handler.Recheck reads for a before a
// is executed, inside the executor's write transaction tx.
type SnapshotLoader interface {
	RecheckSnapshot(ctx context.Context, tx *gorm.DB, a core.Action) (*core.Snapshot, error)
}

// TenantRoster lists the tenants whose actions the executor carries out and
// enters them. speed's tenant.Catalog satisfies it.
type TenantRoster interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

var _ TenantRoster = tenant.Catalog(nil)
