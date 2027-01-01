package complete

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
)

// overlap is subtracted from a tenant's watermark when agent is asked for the
// runs ended since, so that a run whose record agent wrote late is not missed.
const overlap = time.Minute

// sweepKind says what started a sweep.
type sweepKind int

const (
	// sweepStartup is the first sweep after Start: pending runs and the runs
	// that ended within lookback.
	sweepStartup sweepKind = iota
	// sweepChange follows a change of agent's runs: pending runs and the runs
	// that ended since the tenant's watermark.
	sweepChange
	// sweepTimer is the periodic sweep: pending runs only.
	sweepTimer
)

// sweep completes the runs of every tenant that kind selects. Errors are
// logged while ctx is live; a failing tenant does not stop the others.
func (c *Completer) sweep(ctx context.Context, kind sweepKind) {
	logger := log.FromContext(ctx)
	tenants, err := c.cfg.Tenants.List(ctx)
	if err != nil {
		logFailure(ctx, logger, slog.LevelError, "telemetry completion could not list the tenants", "error", errorClass(err))
		return
	}
	now := c.cfg.Clock.Now()
	for _, t := range tenants {
		if ctx.Err() != nil {
			return
		}
		tctx, err := c.cfg.Tenants.EnterRegistered(ctx, t.ID)
		if err != nil {
			logFailure(ctx, logger, slog.LevelError, "telemetry completion could not enter a tenant",
				"tenant", t.ID, "error", errorClass(err))
			continue
		}
		var since time.Time
		switch kind {
		case sweepStartup:
			since = now.Add(-lookback)
		case sweepChange:
			if since = c.trig.watermarks[t.ID]; since.IsZero() {
				since = now.Add(-lookback)
			}
		case sweepTimer:
		}
		mark, err := c.sweepTenant(tctx, since)
		if err != nil {
			logFailure(tctx, log.FromContext(tctx), slog.LevelError, "telemetry completion sweep failed", "error", errorClass(err))
			continue
		}
		if !since.IsZero() {
			c.trig.watermarks[t.ID] = mark
		}
	}
}

// sweepTenant completes, under the tenant of ctx, the runs telemetry has
// pending and, when since is not zero, those agent reports ended at or after
// since less overlap. It returns the latest of since and the end times agent
// reported.
func (c *Completer) sweepTenant(ctx context.Context, since time.Time) (time.Time, error) {
	var runs []ids.RunID
	err := dbtx.ReadOnly(ctx, c.cfg.DB, nil, func(tx *gorm.DB) error {
		var err error
		runs, err = store.PendingRuns(ctx, tx)
		return err
	})
	if err != nil {
		return since, err
	}
	if !since.IsZero() {
		ended, err := c.cfg.Runs.EndedSince(ctx, since.Add(-overlap))
		if err != nil {
			return since, fmt.Errorf("read ended runs: %w", err)
		}
		for _, info := range ended {
			runs = append(runs, info.Run)
			if info.EndedAt.After(since) {
				since = info.EndedAt
			}
		}
	}
	c.CompleteEnded(ctx, runs)
	return since, nil
}
