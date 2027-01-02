package line

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// ErrStopped is the error of work given to Lines after Stop, and of work
// Stop found queued and not started.
var ErrStopped = errors.New("train line: stopped")

const (
	minBackoff = time.Second
	maxBackoff = time.Minute
)

// Lines keeps one processing line per project in each tenant. A line runs
// the work given for its project and the timed processings asked for it one
// at a time, in the order they were given; lines of different projects run
// at the same time. Once the poll interval a run reports has passed, the
// line asks for a timed processing. A line runs its timed processings, and
// logs their failures, with the values and not the cancellation of a context:
// for a line started after Start, Start's context entered in the line's
// tenant; for a line started before, the context that first asked for the
// line. A failed timed processing is logged and retried after a back-off
// that starts at one second and doubles up to one minute. Lines is safe for
// concurrent use.
type Lines struct {
	opts options
	proc *processor

	mu      sync.Mutex
	lines   map[lineKey]*projectLine
	base    context.Context
	stopped bool
}

type lineKey struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// options are what Lines runs: timed runs a timed processing of project
// and returns its poll interval; projects calls visit with every project to
// start at Start and a context that carries its tenant; enter returns ctx
// entered in tenant id, as the roster's EnterRegistered does.
type options struct {
	clock    clock.Clock
	timed    func(ctx context.Context, project ids.ProjectID) (time.Duration, error)
	projects func(ctx context.Context, visit func(ctx context.Context, project ids.ProjectID)) error
	enter    func(ctx context.Context, id tenant.ID) (context.Context, error)
}

func newLines(o options) *Lines {
	return &Lines{opts: o, lines: map[lineKey]*projectLine{}}
}

// Start keeps ctx, without its cancellation, for the lines started from now
// on, and asks for a timed processing of every project there is, starting
// the project's line. It returns the error of listing the projects, or
// ErrStopped after Stop.
func (l *Lines) Start(ctx context.Context) error {
	l.mu.Lock()
	stopped := l.stopped
	if !stopped {
		l.base = context.WithoutCancel(ctx)
	}
	l.mu.Unlock()
	if stopped {
		return ErrStopped
	}
	if err := l.opts.projects(ctx, l.Wake); err != nil {
		return fmt.Errorf("train line: start: %w", err)
	}
	return nil
}

// Stop refuses work from now on with ErrStopped, the work queued and not
// started included, ends the context of the timed processings running, and
// waits for the work running on each line to return. When ctx ends first it
// returns an error wrapping ctx.Err() that names each line still running; a
// later Stop waits again.
func (l *Lines) Stop(ctx context.Context) error {
	l.mu.Lock()
	l.stopped = true
	lines := slices.Collect(maps.Values(l.lines))
	l.mu.Unlock()
	for _, p := range lines {
		p.halt()
	}
	var errs []error
	for _, p := range lines {
		if err := p.loop.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// errorClass names the class of err for a log record or an error that speed's
// loop logs; the text of err can carry host paths or values, so it is never
// logged.
func errorClass(err error) string {
	for _, c := range []struct {
		err  error
		name string
	}{
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline"},
		{ErrStopped, "stopped"},
		{tenant.ErrNoTenantInContext, "no tenant"},
		{train.ErrProjectUnknown, "project unknown"},
		{store.ErrNotFound, "not found"},
		{store.ErrConflict, "conflict"},
		{store.ErrInvalid, "invalid"},
		{store.ErrOutsideTransact, "outside transaction"},
	} {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
}

// Wake asks for a timed processing of project in the tenant of ctx,
// starting the project's line if it has none; asks made before the
// processing starts make one processing. It never waits for the processing.
// It does nothing after Stop, and only logs an error when ctx carries no
// tenant.
func (l *Lines) Wake(ctx context.Context, project ids.ProjectID) {
	p, err := l.lineOf(ctx, project)
	switch {
	case errors.Is(err, ErrStopped):
	case err != nil:
		log.FromContext(ctx).Error("train line: cannot wake a project", "project", project, "error", errorClass(err))
	default:
		p.ask()
	}
}

// do runs run on the line of project in the tenant of ctx, with ctx, and
// returns its error once it has returned. It returns ctx.Err() without
// running it when ctx ends before it starts, and ErrStopped when Stop comes
// first.
func (l *Lines) do(ctx context.Context, project ids.ProjectID, run work) error {
	p, j, err := l.enqueue(ctx, project, run)
	if err != nil {
		return err
	}
	return p.wait(j)
}

func (l *Lines) enqueue(ctx context.Context, project ids.ProjectID, run work) (*projectLine, *job, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	p, err := l.lineOf(ctx, project)
	if err != nil {
		return nil, nil, err
	}
	j := &job{ctx: ctx, run: run, result: make(chan error, 1)}
	if err = p.add(j); err != nil {
		return nil, nil, err
	}
	return p, j, nil
}

// lineOf returns the line of project in the tenant of ctx. When there is
// none it starts one: after Start with Start's context entered in that
// tenant, before Start with ctx.
func (l *Lines) lineOf(ctx context.Context, project ids.ProjectID) (*projectLine, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("train line: project %s: %w", project, tenant.ErrNoTenantInContext)
	}
	k := lineKey{tenant: id, project: project}
	l.mu.Lock()
	p, found := l.lines[k]
	base, stopped := l.base, l.stopped
	l.mu.Unlock()
	switch {
	case stopped:
		return nil, ErrStopped
	case found:
		return p, nil
	}
	lineCtx := ctx
	if base != nil {
		var err error
		if lineCtx, err = l.opts.enter(base, id); err != nil {
			return nil, fmt.Errorf("train line: project %s: enter tenant %s: %w", project, id, err)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return nil, ErrStopped
	}
	if p, found = l.lines[k]; !found {
		p = newProjectLine(lineCtx, k, l.opts)
		l.lines[k] = p
	}
	return p, nil
}
