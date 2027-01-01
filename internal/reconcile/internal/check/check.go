package check

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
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
	// Sink takes the stalled runs to propose and to clear after a save.
	Sink reconcile.StallSink
	// Sandboxes destroys the leftover sandboxes after a save.
	Sandboxes reconcile.SandboxSource
	// Grace is passed to reconcile.LeftoverSandboxes; it must be positive.
	Grace time.Duration
}

// Checker runs checks. It holds no state between checks and is safe for
// concurrent use when its collector, store, sink and sandbox source are.
type Checker struct {
	cfg Config
}

// New returns a Checker over c, or an error naming every missing field and a
// Grace that is not positive.
func New(c Config) (*Checker, error) {
	var missing []string
	for _, f := range []struct {
		name  string
		unset bool
	}{
		{"Collector", c.Collector == nil},
		{"Store", c.Store == nil},
		{"Sink", c.Sink == nil},
		{"Sandboxes", c.Sandboxes == nil},
	} {
		if f.unset {
			missing = append(missing, f.name)
		}
	}
	var problems []string
	if len(missing) > 0 {
		problems = append(problems, "missing "+strings.Join(missing, ", "))
	}
	if c.Grace <= 0 {
		problems = append(problems, fmt.Sprintf("Grace %v is not positive", c.Grace))
	}
	if len(problems) > 0 {
		return nil, errors.New("reconcile check: " + strings.Join(problems, "; "))
	}
	return &Checker{cfg: c}, nil
}

// Check runs one check of the tenant in ctx. An error names the step that
// failed and wraps its cause; nothing was saved, proposed or destroyed then.
// After a successful save Check proposes and clears the stalled runs and
// destroys the leftover sandboxes; a failed call there is logged unless ctx
// has ended, does not stop the others and is not returned. Check opens no
// transaction of its own.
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
	c.afterSave(ctx, s, timed)
	return nil
}

func stepErr(step string, err error) error {
	return fmt.Errorf("reconcile check: %s: %w", step, err)
}

func (c *Checker) afterSave(ctx context.Context, s reconcile.Snapshot, timed reconcile.TimedResult) {
	for _, r := range timed.Propose {
		if err := c.cfg.Sink.ProposeStall(ctx, r.Run, r.Situation); err != nil {
			logFailure(ctx, "proposing a stalled run", err, runAttrs(r)...)
		}
	}
	for _, r := range timed.Clear {
		if err := c.cfg.Sink.ClearStall(ctx, r.Run, r.Situation); err != nil {
			logFailure(ctx, "clearing a stalled run", err, runAttrs(r)...)
		}
	}
	for _, id := range reconcile.LeftoverSandboxes(s, c.cfg.Grace) {
		if err := c.cfg.Sandboxes.Destroy(ctx, id); err != nil {
			logFailure(ctx, "destroying a leftover sandbox", err, slog.String("sandbox", string(id)))
		}
	}
}

func runAttrs(r reconcile.RunStall) []slog.Attr {
	return []slog.Attr{slog.String("run", string(r.Run)), slog.String("situation", r.Situation.String())}
}

func logFailure(ctx context.Context, step string, err error, attrs ...slog.Attr) {
	if ctx.Err() != nil {
		return
	}
	attrs = append([]slog.Attr{slog.String("step", step)}, attrs...)
	attrs = append(attrs, slog.String("error", errorClass(err)))
	log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "reconcile check: a call after saving failed", attrs...)
}

// errorClass names the class of err for a log record or a returned error;
// the text of err may carry a host path or a lower module's raw text.
func errorClass(err error) string {
	for _, c := range []struct {
		err  error
		name string
	}{
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline exceeded"},
		{reconcile.ErrSandboxBackendUnreachable, "sandbox backend unreachable"},
		{store.ErrInvalidCheck, "invalid check"},
		{tenant.ErrInvalidTenant, "invalid tenant"},
	} {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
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
