package complete

import (
	"context"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
)

// lookback is how long before a start the startup marking and the startup
// sweep look for runs that agent reports ended.
const lookback = 72 * time.Hour

// Mark flags possibly incomplete, under every tenant, the runs whose stored
// state is not final and that telemetry has pending, agent reports running,
// or agent reports ended within lookback and not never started; a flagged run
// without a row gets a pending one. Each tenant's flags are written in one
// transaction, which raises telemetry's change sequence after it commits. It
// returns the first error of listing the tenants, entering one, asking agent
// or writing; the tenants already marked stay marked.
func (c *Completer) Mark(ctx context.Context) error {
	tenants, err := c.cfg.Tenants.List(ctx)
	if err != nil {
		return fmt.Errorf("telemetry/complete: mark: list tenants: %w", err)
	}
	since := c.cfg.Clock.Now().Add(-lookback)
	for _, t := range tenants {
		tctx, err := c.cfg.Tenants.EnterRegistered(ctx, t.ID)
		if err != nil {
			return fmt.Errorf("telemetry/complete: mark tenant %s: %w", t.ID, err)
		}
		if err = c.markTenant(tctx, since); err != nil {
			return fmt.Errorf("telemetry/complete: mark tenant %s: %w", t.ID, err)
		}
	}
	return nil
}

func (c *Completer) markTenant(ctx context.Context, since time.Time) error {
	running, err := c.cfg.Runs.Running(ctx)
	if err != nil {
		return fmt.Errorf("read running runs: %w", err)
	}
	ended, err := c.cfg.Runs.EndedSince(ctx, since)
	if err != nil {
		return fmt.Errorf("read ended runs: %w", err)
	}
	fromAgent := running
	for _, info := range ended {
		if !info.NeverStarted {
			fromAgent = append(fromAgent, info.Run)
		}
	}
	return db.Transact(ctx, c.cfg.DB, func(ctx context.Context, tx *gorm.DB) error {
		pending, err := store.PendingRuns(ctx, tx)
		if err != nil {
			return err
		}
		candidates := distinct(append(pending, fromAgent...))
		stored, err := store.RunDetails(ctx, tx, candidates)
		if err != nil {
			return err
		}
		var runs []ids.RunID
		for _, run := range candidates {
			if !stored[run].State.Final() {
				runs = append(runs, run)
			}
		}
		if len(runs) == 0 {
			return nil
		}
		if err = changeseq.BumpAfterCommit(ctx, c.cfg.Seq); err != nil {
			return err
		}
		return store.MarkPossiblyIncomplete(ctx, tx, runs)
	})
}
