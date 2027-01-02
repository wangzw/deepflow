package line

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var _ inputs.Waker = (*Lines)(nil)

// Config is what New builds the lines from; Decide, Preparer, Checker, Waker
// may be nil.
type Config struct {
	Store    store.Repository
	Ledger   port.Ledger
	External port.External
	Train    port.Train
	Agent    port.Agent
	// Rules must have a precondition registered.
	Rules    *core.Rules
	Router   Router
	Loader   Loader
	Records  RecordWriter
	Actions  ActionRecorder
	Decide   DecideFunc
	Preparer Preparer
	Checker  Checker
	Waker    ActionWaker
	Roster   Roster
	Clock    clock.Clock
	Options  Options
}

// Options tune the lines; a field that is not positive takes the default
// named on it.
type Options struct {
	// DeferAfter is how many failures in a row defer an input; 3.
	DeferAfter int
	// MinBackoff and MaxBackoff bound the doubling wait after a failed run; 1 s, 1 min.
	// A failed wait for a lower module's changes is tried again after MinBackoff.
	MinBackoff, MaxBackoff time.Duration
	// RetryDelay is a deferred input's first wait, doubling per failed retry up to MaxRetryDelay; 1 min, 1 h.
	RetryDelay, MaxRetryDelay time.Duration
}

// Lines runs every tenant's lines, one per project and one at service level, each a speed
// loop that handles its inputs one at a time. It is safe for concurrent use.
type Lines struct {
	pt      parts
	roster  Roster
	opts    Options
	mu      sync.Mutex
	started bool
	stopped bool
	ctx     context.Context
	lines   map[lineKey]*line
	cancel  context.CancelFunc
	follows sync.WaitGroup
}

type lineKey struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// New returns lines that have not started. A nil field of c that Config does not allow, or
// rules without a precondition, is core.ErrInvalid naming it.
func New(c Config) (*Lines, error) {
	v := reflect.ValueOf(c)
	for i, f := range reflect.VisibleFields(v.Type()) {
		optional := f.Name == "Decide" || f.Name == "Preparer" || f.Name == "Checker" || f.Name == "Waker" || f.Name == "Options"
		if !optional && v.Field(i).IsNil() {
			return nil, fmt.Errorf("%w: flow lines: %s is missing", core.ErrInvalid, f.Name)
		}
	}
	if _, ok := c.Rules.Precondition(); !ok {
		return nil, fmt.Errorf("%w: flow lines: the rules have no precondition", core.ErrInvalid)
	}
	o := c.Options
	o.DeferAfter = cmp.Or(max(o.DeferAfter, 0), 3)
	o.MinBackoff, o.MaxBackoff = cmp.Or(max(o.MinBackoff, 0), time.Second), cmp.Or(max(o.MaxBackoff, 0), time.Minute)
	o.RetryDelay, o.MaxRetryDelay = cmp.Or(max(o.RetryDelay, 0), time.Minute), cmp.Or(max(o.MaxRetryDelay, 0), time.Hour)
	return &Lines{
		pt: parts{
			Store: c.Store, Ledger: c.Ledger, External: c.External, Train: c.Train, Agent: c.Agent,
			Rules: c.Rules, Router: c.Router, Loader: c.Loader, Records: c.Records, Actions: c.Actions,
			Decide: c.Decide, Preparer: c.Preparer, Checker: c.Checker, Waker: c.Waker, Clock: c.Clock,
		},
		roster: c.Roster, opts: o, lines: map[lineKey]*line{},
	}, nil
}

// Start starts, for each tenant, a line per project with a stored policy and its service
// line, each running at once, and the goroutines that wake them on changes of the ledger,
// the train, agent and external; they keep ctx's values, its logger included, but not its
// cancellation. Wake starts the lines of projects registered later. A failed listing
// returns its error and Stop ends what Start started; a second Start is an error.
func (l *Lines) Start(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.started || l.stopped {
		return errors.New("flow lines: Start called after Start or Stop")
	}
	l.started, l.ctx = true, ctx
	fctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	l.cancel = cancel
	for _, f := range []struct {
		source flow.InputSource
		waiter changeseq.Waiter
	}{
		{flow.SourceLedger, l.pt.Ledger},
		{flow.SourceTrain, l.pt.Train},
		{flow.SourceAgent, l.pt.Agent},
		{flow.SourceExternal, l.pt.External.ChangesAppended()},
	} {
		seen := f.waiter.ChangeSeq()
		l.follows.Go(func() { l.follow(fctx, f.source, f.waiter, seen) })
	}
	tenants, err := l.roster.List(ctx)
	if err != nil {
		return classified("flow lines: listing the tenants failed", err)
	}
	for _, t := range tenants {
		tctx, err := l.roster.EnterRegistered(ctx, t.ID)
		if err != nil {
			return classified("flow lines: entering a tenant failed", err)
		}
		policies, err := l.pt.Store.Policies(tctx, nil, nil)
		if err != nil {
			return classified("flow lines: listing a tenant's projects failed", err)
		}
		l.startLine(tctx, t.ID, "")
		for _, p := range policies {
			l.startLine(tctx, t.ID, p.Project)
		}
	}
	return nil
}

// follow wakes every line on each change of source that w reports after seen, until ctx
// ends. A failed wait is tried again after Options.MinBackoff; a run of failures is logged
// once, with its source and class.
func (l *Lines) follow(ctx context.Context, source flow.InputSource, w changeseq.Waiter, seen uint64) {
	failing := false
	for {
		next, err := w.WaitChange(ctx, seen)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			if !failing {
				log.FromContext(ctx).Warn("flow lines cannot wait for changes", "source", source, "class", errclass.Of(err, classes...))
			}
			failing = true
			timer := l.pt.Clock.NewTimer(l.opts.MinBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C():
			}
			continue
		}
		failing, seen = false, next
		l.mu.Lock()
		for _, ln := range l.lines {
			ln.loop.Wake()
		}
		l.mu.Unlock()
	}
}

// startLine starts a line under ctx, which carries the tenant; l.mu is held.
func (l *Lines) startLine(ctx context.Context, id tenant.ID, project ids.ProjectID) {
	k := lineKey{tenant: id, project: project}
	ln := newLine(l.pt, l.opts, project)
	ln.loop = loop.New(ln.run, loop.Options{
		Name: lineName(k), RunAtStart: true, MinBackoff: l.opts.MinBackoff, MaxBackoff: l.opts.MaxBackoff, Clock: l.pt.Clock,
	})
	l.lines[k] = ln
	ln.loop.Start(ctx)
}

func lineName(k lineKey) string {
	return fmt.Sprintf("flow-line/%s/%s", k.tenant, cmp.Or(string(k.project), "service"))
}

// Wake wakes the line of project, the service line for the empty project, in the tenant ctx
// carries, starting it when there is none yet; it never blocks on a run and does nothing
// before Start and after Stop. A ctx without a tenant, or one the roster cannot enter, is logged.
func (l *Lines) Wake(ctx context.Context, project ids.ProjectID) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		log.FromContext(ctx).Warn("flow lines got a wake without a tenant", "project", project)
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.started || l.stopped {
		return
	}
	if ln := l.lines[lineKey{tenant: id, project: project}]; ln != nil {
		ln.loop.Wake()
		return
	}
	tctx, err := l.roster.EnterRegistered(l.ctx, id)
	if err != nil {
		log.FromContext(l.ctx).Warn("flow lines cannot enter the tenant of a wake", "tenant", id, "class", errclass.Of(err, classes...))
		return
	}
	l.startLine(tctx, id, project)
}

// Stop ends the goroutines that follow the lower modules' changes and every
// line, cancelling and waiting for the runs in progress, and returns the
// lines' stop errors joined, each wrapping ctx.Err() when ctx ended first.
func (l *Lines) Stop(ctx context.Context) error {
	l.mu.Lock()
	l.stopped = true
	cancel, lines := l.cancel, slices.Collect(maps.Values(l.lines))
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	l.follows.Wait()
	var errs []error
	for _, ln := range lines {
		errs = append(errs, ln.loop.Stop(ctx))
	}
	return errors.Join(errs...)
}

// Quiescent reports whether every line is quiescent (loop.Loop.Quiescent).
func (l *Lines) Quiescent() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ln := range l.lines {
		if !ln.loop.Quiescent() {
			return false
		}
	}
	return true
}

// classes are the sentinels a line's failure is classed by.
var classes = []errclass.Named{
	{Err: db.ErrBusy, Name: "busy"},
	{Err: core.ErrNoRule, Name: "no-rule"},
	{Err: core.ErrUnknownItem, Name: "unknown-item"},
	{Err: core.ErrInvalid, Name: "invalid"},
	{Err: store.ErrConflict, Name: "conflict"},
	{Err: store.ErrNotFound, Name: "not-found"},
	{Err: port.ErrNotFound, Name: "ledger-not-found"},
	{Err: port.ErrEnded, Name: "ended"},
	{Err: port.ErrForm, Name: "form"},
	{Err: port.ErrInvalid, Name: "port-invalid"},
}

// classError's text is a fixed description and its cause's class, never the cause's text.
type classError struct {
	text  string
	cause error
}

func (e *classError) Error() string { return e.text }
func (e *classError) Unwrap() error { return e.cause }

func classified(what string, err error) error {
	return &classError{text: what + ": " + errclass.Of(err, classes...), cause: err}
}

// line is one processing line; its loop gives it one run at a time.
type line struct {
	proc     *processor
	loop     *loop.Loop
	opts     Options
	throttle *throttle
	settled  bool
	// failures counts each entry's failures in a row, keyed without its input.
	failures map[entry]int
}

func newLine(pt parts, opts Options, project ids.ProjectID) *line {
	th := &throttle{clock: pt.Clock}
	pt.Store = timedStore{Repository: pt.Store, throttle: th}
	proc := pt.serviceLine()
	if project != "" {
		proc = pt.projectLine(project)
	}
	return &line{proc: proc, opts: opts, throttle: th, failures: map[entry]int{}}
}

// run handles entries until none is left, a project line's after its start-up pass once in
// the line's life; a failure ends the run, so the loop backs off, unless it defers the entry.
func (ln *line) run(ctx context.Context) error {
	p := ln.proc
	if p.project != "" && !ln.settled {
		if err := ln.startUp(ctx); err != nil {
			return classified("flow line: the start-up pass failed", err)
		}
		ln.settled = true
	}
	start, held, count := p.Clock.Now(), ln.throttle.total, 0
	defer func() {
		if count > 1 {
			log.FromContext(ctx).Info("flow line handled inputs", "project", p.project, "count", count,
				"elapsed", p.Clock.Now().Sub(start), "held", ln.throttle.total-held)
		}
	}()
	for ctx.Err() == nil {
		before := ln.throttle.total
		e, ok, err := ln.next(ctx)
		switch {
		case err != nil:
			if err = ln.failed(ctx, e, err); err != nil {
				return err
			}
		case !ok:
			return nil
		default:
			delete(ln.failures, entry{Source: e.Source, Position: e.Position})
		}
		count++
		if ln.throttle.wait(ctx, ln.throttle.total-before) != nil {
			return nil
		}
	}
	return nil
}

// next handles the next entry, the line's own timers' inputs itself, and reports false when
// no source has one. It looks for the entry outside any transaction, so an idle line takes
// no write lock. With an error the entry names the source, and the position when the
// failing entry has one.
func (ln *line) next(ctx context.Context) (entry, bool, error) {
	p := ln.proc
	positions, err := readPositions(ctx, nil, p.Store, p.project)
	if err != nil {
		return entry{}, false, err
	}
	e, ok, err := p.sources.next(ctx, nil, positions)
	switch {
	case !ok || err != nil:
		return e, false, err
	case e.Input != nil && e.Input.Kind == core.InputTimerDeferredInputRetry:
		return e, true, ln.retry(ctx, e)
	case e.Input != nil && e.Input.Kind == core.InputTimerActionRecordsExpired:
		return e, true, ln.commit(ctx, &e, ln.expire)
	}
	return e, true, p.run(ctx, e)
}

// startUp is a project line's start-up pass (processor.settle), followed by
// a transaction that arms the project's retention timer when it has none and
// puts the timed fetch of its target branches due at once, unless that entry
// is already due.
func (ln *line) startUp(ctx context.Context) error {
	p := ln.proc
	if err := p.settle(ctx); err != nil {
		return err
	}
	return ln.commit(ctx, nil, func(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error {
		projects := []ids.ProjectID{p.project}
		timers, err := p.Store.Timers(ctx, tx, store.TimerFilter{Projects: projects, Kinds: []string{string(core.InputTimerActionRecordsExpired)}})
		if err != nil {
			return err
		}
		if len(timers) == 0 {
			if err = p.apply.flow(ctx, tx, p.project, expiryTimer(now), now, out); err != nil {
				return err
			}
		}
		timers, err = p.Store.Timers(ctx, tx, store.TimerFilter{Projects: projects, Kinds: []string{string(core.InputTimerFetchTargetBranch)}})
		if err != nil || slices.ContainsFunc(timers, func(t store.Timer) bool { return t.Key == core.FetchTimerKey && !t.DueAt.After(now) }) {
			return err
		}
		return p.apply.flow(ctx, tx, p.project, core.FetchTimer(now), now, out)
	})
}

// commit applies fn in a write transaction that also moves past e unless e is nil, and wakes
// the executor after the commit when fn calls for it.
func (ln *line) commit(ctx context.Context, e *entry, fn func(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error) error {
	p := ln.proc
	return p.Store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		now := clock.NowUTC(p.Clock)
		var out applied
		if err := fn(ctx, tx, now, &out); err != nil {
			return err
		}
		if e != nil {
			if err := p.Store.SetPosition(ctx, tx, storedPosition(p.project, *e, now)); err != nil {
				return err
			}
		}
		return p.wake(ctx, out)
	})
}
