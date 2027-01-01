package check

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/reconcile"
)

// Tenants lists the registered tenants and enters one whatever its status;
// tenant.Catalog implements it.
type Tenants interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Alive keeps, for the tenant in ctx, the instant the service was last alive;
// *store.Store implements it.
type Alive interface {
	LastAlive(ctx context.Context, tx *gorm.DB) (time.Time, error)
	RecordAlive(ctx context.Context, at time.Time, gap *reconcile.Period) error
}

// RunnerConfig holds what a Runner needs; every field is required.
type RunnerConfig struct {
	// Check runs one check of the tenant in ctx; (*Checker).Check fits.
	Check func(ctx context.Context) error
	// Alive keeps each tenant's alive instant and service-down periods.
	Alive Alive
	// Tenants gives the tenants both loops go through, in List's order.
	Tenants Tenants
	// Clock schedules both loops and gives the alive instants.
	Clock clock.Clock
	// Interval is the period of both loops; it must be positive.
	Interval time.Duration
}

// Runner runs two loops over every tenant that is not deleted, one tenant
// after another in roster order: the alive loop records the service alive at
// start and every Interval, and the check loop checks one Interval after start
// and every Interval after that, one run at a time.
type Runner struct {
	cfg   RunnerConfig
	alive *loop.Loop
	check *loop.Loop
	// recorded holds the tenants recorded alive since Start; only the alive
	// loop's single goroutine reads and writes it.
	recorded map[tenant.ID]bool
}

// NewRunner returns a Runner over c, or an error naming every missing field
// and an Interval that is not positive. It starts nothing.
func NewRunner(c RunnerConfig) (*Runner, error) {
	var missing []string
	for _, f := range []struct {
		name  string
		unset bool
	}{
		{"Check", c.Check == nil},
		{"Alive", c.Alive == nil},
		{"Tenants", c.Tenants == nil},
		{"Clock", c.Clock == nil},
	} {
		if f.unset {
			missing = append(missing, f.name)
		}
	}
	var problems []string
	if len(missing) > 0 {
		problems = append(problems, "missing "+strings.Join(missing, ", "))
	}
	if c.Interval <= 0 {
		problems = append(problems, fmt.Sprintf("Interval %v is not positive", c.Interval))
	}
	if len(problems) > 0 {
		return nil, errors.New("reconcile runner: " + strings.Join(problems, "; "))
	}
	r := &Runner{cfg: c, recorded: map[tenant.ID]bool{}}
	r.alive = loop.New(r.recordAlive, loop.Options{
		Name: "reconcile-alive", Interval: c.Interval, RunAtStart: true, Clock: c.Clock,
	})
	r.check = loop.New(r.checkAll, loop.Options{Name: "reconcile-check", Interval: c.Interval, Clock: c.Clock})
	return r, nil
}

// Start starts both loops and returns at once. Their runs get ctx's values,
// its logger included, but not its cancellation. A failed check or alive
// record of a tenant is logged and the next tenant follows; a failure to list
// or enter the tenants is logged and ends that run. Start panics when called
// twice.
func (r *Runner) Start(ctx context.Context) {
	r.alive.Start(ctx)
	r.check.Start(ctx)
}

// Stop stops both loops, cancelling a run in progress, and waits for them to
// end; after it returns nil no run starts. It returns an error when ctx ends
// first, and a later Stop waits again.
func (r *Runner) Stop(ctx context.Context) error {
	return errors.Join(r.check.Stop(ctx), r.alive.Stop(ctx))
}

func (r *Runner) checkAll(ctx context.Context) error {
	return r.eachTenant(ctx, func(ctx context.Context, _ tenant.ID) error {
		return r.cfg.Check(ctx)
	}, "reconcile runner: checking a tenant failed")
}

func (r *Runner) recordAlive(ctx context.Context) error {
	return r.eachTenant(ctx, r.recordAliveOf, "reconcile runner: recording the service alive failed")
}

func (r *Runner) recordAliveOf(ctx context.Context, id tenant.ID) error {
	last, err := r.cfg.Alive.LastAlive(ctx, nil)
	if err != nil {
		return fmt.Errorf("reading the last alive instant: %w", err)
	}
	now := clock.NowUTC(r.cfg.Clock)
	var gap *reconcile.Period
	if p, ok := reconcile.ServiceDownPeriod(last, now, r.cfg.Interval, !r.recorded[id]); ok {
		gap = &p
	}
	if err := r.cfg.Alive.RecordAlive(ctx, now, gap); err != nil {
		return fmt.Errorf("recording the alive instant: %w", err)
	}
	r.recorded[id] = true
	return nil
}

// eachTenant calls do in the context of every tenant that is not deleted, in
// roster order, logging a failure of do with failed as the message and the
// class of its error. A failure of do after ctx ended is not logged: ctx ends
// only when the runner stops. A failure to list or enter the tenants ends the
// run with the tenant id and the class of its error, since the loop logs it.
func (r *Runner) eachTenant(ctx context.Context, do func(context.Context, tenant.ID) error, failed string) error {
	list, err := r.cfg.Tenants.List(ctx)
	if err != nil {
		return errors.New("reconcile runner: listing the tenants: " + errorClass(err))
	}
	for _, t := range list {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tctx, err := r.cfg.Tenants.EnterRegistered(ctx, t.ID)
		if err != nil {
			return fmt.Errorf("reconcile runner: entering tenant %s: %s", t.ID, errorClass(err))
		}
		if err := do(tctx, t.ID); err != nil && ctx.Err() == nil {
			log.FromContext(tctx).LogAttrs(tctx, slog.LevelWarn, failed, slog.String("error", errorClass(err)))
		}
	}
	return ctx.Err()
}
