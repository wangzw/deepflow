package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// BackfillUsage is agent.TelemetrySupport's method. It runs in tx, bound to
// ctx, and opens no transaction of its own. A model named more than once in
// u.Usage is added up. A refused call writes nothing and registers no bump; the
// bump is registered with changeseq.BumpAfterCommit on ctx before the writes,
// and its error comes back unchanged.
func (s *Store) BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error {
	if tx == nil {
		return fmt.Errorf("%w: backfill of run %s without a transaction", agent.ErrInvalidRequest, run)
	}
	tx = tx.WithContext(ctx)
	r, err := runByID(tx, run)
	if err != nil {
		return err
	}
	if r.OutcomeKind == nil || r.UsageSource == agent.UsageSourceTotal {
		return fmt.Errorf("%w: run %s", agent.ErrNotBackfillable, run)
	}
	if err = changeseq.BumpAfterCommit(ctx, s.seq); err != nil {
		return err
	}
	if err = putModelUsage(tx, run, UsageRoleUsage, u.Usage); err != nil {
		return err
	}
	c := u.Usage.Cost
	set := RunRow{UsageCost: &c, UsageNoCost: u.Usage.NoCost, UsageSource: agent.UsageSourceBackfill, UsagePossiblyLow: u.PossiblyLow}
	return updateRun(tx, run, set, "usage_cost", "usage_no_cost", "usage_source", "usage_possibly_low")
}
