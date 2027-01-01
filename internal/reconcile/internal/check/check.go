package check

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// Store is the part of reconcile's store a check reads and writes;
// *store.Store implements it.
type Store interface {
	Current(ctx context.Context, tx *gorm.DB) (reconcile.CurrentAnomalies, error)
	SaveCheck(ctx context.Context, r store.CheckResult) error
}

// Config holds what a Checker needs; every field is required.
type Config struct {
	// Collector takes the Snapshot of each check.
	Collector *reconcile.Collector
	// Store gives the previous check's anomalies and time and keeps the result.
	Store Store
}

// Checker runs checks. It holds no state between checks and is safe for
// concurrent use when its collector and store are.
type Checker struct {
	cfg Config
}

// New returns a Checker over c, or an error naming every missing field.
func New(c Config) (*Checker, error) {
	var missing []string
	if c.Collector == nil {
		missing = append(missing, "Collector")
	}
	if c.Store == nil {
		missing = append(missing, "Store")
	}
	if len(missing) > 0 {
		return nil, errors.New("reconcile check: missing " + strings.Join(missing, ", "))
	}
	return &Checker{cfg: c}, nil
}

// Check runs one check of the tenant in ctx, up to and including saving its
// result. An error names the step that failed and wraps its cause; nothing
// was saved then. Check opens no transaction of its own.
func (c *Checker) Check(ctx context.Context) error {
	previous, err := c.cfg.Store.Current(ctx, nil)
	if err != nil {
		return stepErr("reading the current anomalies", err)
	}
	s, err := c.cfg.Collector.Collect(ctx, previous.CheckedAt)
	if err != nil {
		return stepErr("collecting the snapshot", err)
	}
	opened, closed := reconcile.TrackPeriods(s)
	s.Periods = withTracked(s.Periods, opened, closed)
	s.Limits = reconcile.ResolveLimits(s)

	timed, err := reconcile.JudgeTimed(s, reconcile.ElapsedOf(s))
	if err != nil {
		return stepErr("judging the timed rows", err)
	}
	onRead, err := reconcile.JudgeOnRead(s)
	if err != nil {
		return stepErr("judging the rows reported on read", err)
	}
	exempt := func(o reconcile.Object) bool { return reconcile.Managed(s, o) || reconcile.OnReadExcluded(s, o) }
	chase, err := reconcile.Chase(s, reconcile.DirectWaits(s).Of, exempt)
	if err != nil {
		return stepErr("chasing the waits", err)
	}
	dead, err := reconcile.DeadEndAnomalies(s, chase.DeadEnds)
	if err != nil {
		return stepErr("judging the dead ends", err)
	}
	found := slices.Concat(timed.Found, onRead, chase.Cycles, dead)

	err = c.cfg.Store.SaveCheck(ctx, store.CheckResult{
		At:      s.Now,
		Found:   reconcile.Synthesize(found, timed.Candidates, s.Flow.Stalls, previous.Anomalies),
		Stalls:  s.Flow.Stalls,
		Waiting: chase.Units,
		Opened:  opened,
		Closed:  closed,
	})
	if err != nil {
		return stepErr("saving the result", err)
	}
	return nil
}

func stepErr(step string, err error) error {
	return fmt.Errorf("reconcile check: %s: %w", step, err)
}

func withTracked(periods, opened, closed []reconcile.Period) []reconcile.Period {
	out := make([]reconcile.Period, 0, len(periods)+len(opened))
	for _, p := range periods {
		i := slices.IndexFunc(closed, func(c reconcile.Period) bool {
			return p.End == nil && c.Kind == p.Kind && c.Scope == p.Scope && c.Start.Equal(p.Start)
		})
		if i >= 0 {
			p = closed[i]
		}
		out = append(out, p)
	}
	return append(out, opened...)
}
