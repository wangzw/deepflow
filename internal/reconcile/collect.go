package reconcile

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// CollectorConfig is what a Collector reads from. Every field except
// DefaultLimits is required.
type CollectorConfig struct {
	// DB is the database handle the read-only transaction is opened on; it
	// must not be a transaction itself.
	DB        *gorm.DB
	Flow      FlowSource
	Ledger    LedgerSource
	Agent     AgentSource
	Train     TrainSource
	External  ExternalSource
	Sandboxes SandboxSource
	Periods   StoredPeriods
	// Clock gives Snapshot.Now.
	Clock clock.Clock
	// Interval is the check interval copied into every Snapshot; it must be
	// positive.
	Interval time.Duration
	// DefaultLimits are the limits of a project that sets none of its own.
	DefaultLimits Limits
}

// Collector takes the Snapshot of one tenant. It holds no state between
// calls and is safe for concurrent use when its sources are.
type Collector struct {
	cfg CollectorConfig
}

// NewCollector returns a Collector over c, or an error naming every missing
// field and a non-positive Interval.
func NewCollector(c CollectorConfig) (*Collector, error) {
	var errs []error
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"DB", c.DB == nil},
		{"Flow", c.Flow == nil},
		{"Ledger", c.Ledger == nil},
		{"Agent", c.Agent == nil},
		{"Train", c.Train == nil},
		{"External", c.External == nil},
		{"Sandboxes", c.Sandboxes == nil},
		{"Periods", c.Periods == nil},
		{"Clock", c.Clock == nil},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("reconcile: collector config: %s is required", f.name))
		}
	}
	if c.Interval <= 0 {
		errs = append(errs, fmt.Errorf("reconcile: collector config: Interval %v is not positive", c.Interval))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &Collector{cfg: c}, nil
}

// Collect returns the Snapshot of the tenant in ctx. It lists the sandboxes
// first, outside any transaction, then takes Now, then reads every source and
// reconcile's stored state in one read-only transaction of its own. An
// unreachable sandbox backend gives a Snapshot whose Sandboxes report it and
// is not an error. Any other failure returns the zero Snapshot and an error
// that names the step and wraps the cause; a source's refusal of the tenant in
// ctx is such a failure.
func (c *Collector) Collect(ctx context.Context) (Snapshot, error) {
	sandboxes, err := collectSandboxes(ctx, c.cfg.Sandboxes)
	if err != nil {
		return Snapshot{}, err
	}
	s := Snapshot{
		Now:       clock.NowUTC(c.cfg.Clock),
		Interval:  c.cfg.Interval,
		Sandboxes: sandboxes,
	}
	var readErr error
	err = dbtx.ReadOnly(ctx, c.cfg.DB, nil, func(tx *gorm.DB) error {
		readErr = c.read(ctx, tx, &s)
		return readErr
	})
	if readErr != nil {
		return Snapshot{}, readErr
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("reconcile: read transaction: %w", err)
	}
	return s, nil
}

// read fills the parts of s that come from the database, all through tx.
func (c *Collector) read(ctx context.Context, tx *gorm.DB, s *Snapshot) error {
	var err error
	if s.Flow, err = c.cfg.Flow.Facts(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: flow facts: %w", err)
	}
	if s.Ledger, err = c.cfg.Ledger.Facts(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: ledger facts: %w", err)
	}
	if s.Agent, err = c.cfg.Agent.Facts(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: agent facts: %w", err)
	}
	if s.Train, err = c.cfg.Train.Facts(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: train facts: %w", err)
	}
	if s.External, err = c.cfg.External.Facts(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: external facts: %w", err)
	}
	s.Unprocessed, err = collectUnprocessed(ctx, tx, s.Flow.Positions, c.cfg.Ledger, c.cfg.Agent, c.cfg.Train)
	if err != nil {
		return err
	}
	bound := periodBound(s.Now, s.Flow, s.Agent, s.Train, s.External)
	if s.Periods, err = c.cfg.Periods.Periods(ctx, tx, bound); err != nil {
		return fmt.Errorf("reconcile: stored periods: %w", err)
	}
	if s.LastAlive, err = c.cfg.Periods.LastAlive(ctx, tx); err != nil {
		return fmt.Errorf("reconcile: last alive: %w", err)
	}
	projects := make(map[ids.ProjectID]Limits, len(s.Flow.Limits))
	maps.Copy(projects, s.Flow.Limits)
	s.Limits = LimitSet{Default: c.cfg.DefaultLimits, Projects: projects}
	return nil
}
