package complete

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
)

// CommandRecords implements telemetry.Reads.CommandRecords under the tenant of
// ctx. It completes the runs that ended first, with CompleteEnded, then reads
// the stored states and commands in a read-only transaction of its own, so
// the caller must not be in a transaction. A run with no row after that is
// absent: telemetry never heard of it and agent does not report it ended. A
// run still going, or one whose completion failed, comes back pending with
// the commands received so far. Only a failed read is an error.
func (c *Completer) CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, fmt.Errorf("telemetry/complete: %w", tenant.ErrNoTenantInContext)
	}
	c.CompleteEnded(ctx, runs)
	return readRuns(ctx, c.cfg.DB, runs, store.Commands)
}
