package executor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/quiesce"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ErrInvalid reports an invalid configuration given to New, or an input
// given to Finish that is not an action result.
var ErrInvalid = errors.New("flow executor: invalid")

// Config configures an Executor.
type Config struct {
	// Repo is flow's store.
	Repo store.Repository
	// Handlers holds the handler of each action kind. An action whose kind
	// has none is recorded as a failure of class no-handler.
	Handlers *core.Handlers
	// Lines wakes the processing lines after an input is committed.
	Lines LineWaker
	// Snapshots loads the snapshot a session start is re-checked on.
	Snapshots SnapshotLoader
	// Ledger gives the priorities of the units waiting for a sandbox place.
	Ledger port.LedgerReader
	// Tenants lists and enters the tenants whose actions are executed.
	Tenants TenantRoster
	// Clock is the clock; nil is the real clock.
	Clock clock.Clock
	// Parallel is the number of executions at once per tenant; 0 is 16.
	Parallel int
	// RetryMin and RetryMax bound the interval before an action runs again
	// after an outcome that does not end its execution, and the backoff of
	// the loop after a failed run; 0 is 10 s and 10 min.
	RetryMin, RetryMax time.Duration
	// DefaultActionRetries is the retry limit of a project whose policy is
	// missing or does not decode, and of a service-level action.
	DefaultActionRetries int
}

// Executor carries out the recorded actions of every tenant in one loop. It
// also records, finishes and updates action records for the processing
// line. Its methods are safe for concurrent use.
type Executor struct {
	cfg     Config
	backoff backoff
	loop    *loop.Loop
	execs   sync.WaitGroup

	mu      sync.Mutex
	running map[execID]bool
	// retry holds when an action whose own transaction failed may run again;
	// a run drops the entry of an action whose record ended or is gone.
	retry map[execID]time.Time
	// release counts the pending place releases of each tenant.
	release map[tenant.ID]int
	timer   clock.Timer
	armed   time.Time
}

var _ quiesce.Quiescer = (*Executor)(nil)

// execID names the execution of one tenant's action.
type execID struct {
	tenant tenant.ID
	key    ids.IdempotencyKey
}

// New returns an Executor for c. It returns an error wrapping ErrInvalid that
// names every invalid field: a nil Repo, Handlers, Lines, Snapshots, Ledger
// or Tenants, a negative number, or RetryMin above RetryMax.
func New(c Config) (*Executor, error) {
	c.Parallel = cmp.Or(c.Parallel, 16)
	c.RetryMin = cmp.Or(c.RetryMin, 10*time.Second)
	c.RetryMax = cmp.Or(c.RetryMax, 10*time.Minute)
	var bad []string
	for _, f := range []struct {
		ok   bool
		what string
	}{
		{c.Repo != nil, "Repo is nil"},
		{c.Handlers != nil, "Handlers is nil"},
		{c.Lines != nil, "Lines is nil"},
		{c.Snapshots != nil, "Snapshots is nil"},
		{c.Ledger != nil, "Ledger is nil"},
		{c.Tenants != nil, "Tenants is nil"},
		{c.Parallel > 0, "Parallel is negative"},
		{c.RetryMin > 0, "RetryMin is negative"},
		{c.RetryMax > 0, "RetryMax is negative"},
		{c.RetryMin <= c.RetryMax, "RetryMin is above RetryMax"},
		{c.DefaultActionRetries >= 0, "DefaultActionRetries is negative"},
	} {
		if !f.ok {
			bad = append(bad, f.what)
		}
	}
	if len(bad) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalid, strings.Join(bad, "; "))
	}
	if c.Clock == nil {
		c.Clock = clock.Real()
	}
	e := &Executor{
		cfg: c, backoff: backoff{min: c.RetryMin, max: c.RetryMax},
		running: map[execID]bool{}, retry: map[execID]time.Time{}, release: map[tenant.ID]int{},
	}
	e.loop = loop.New(e.run, loop.Options{
		Name: "flow-executor", RunAtStart: true, MinBackoff: c.RetryMin, MaxBackoff: c.RetryMax, Clock: c.Clock,
	})
	return e, nil
}

// Start starts the loop, which runs at once, on each Wake, when the clock
// reaches the next due timer or action, and after each execution. Log
// records go to the logger of ctx; ctx's cancellation does not stop the
// executor. Start panics when called a second time.
func (e *Executor) Start(ctx context.Context) { e.loop.Start(ctx) }

// Stop stops the loop, cancels the executions under way and waits for them
// until ctx ends, when it returns an error wrapping ctx.Err(). A cancelled
// execution records nothing and its record keeps StartedAt.
func (e *Executor) Stop(ctx context.Context) error {
	if err := e.loop.Stop(ctx); err != nil {
		return err
	}
	e.mu.Lock()
	if e.timer != nil {
		e.timer.Stop()
	}
	e.timer, e.armed = nil, time.Time{}
	e.mu.Unlock()
	done := make(chan struct{})
	go func() {
		e.execs.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("flow executor: stop: %w", ctx.Err())
	}
}

// Wake makes the loop run soon; wakes before a run coalesce. The processing
// line calls it after a commit that recorded or updated an action or
// changed a timer.
func (e *Executor) Wake() { e.loop.Wake() }

// Quiescent reports whether the loop is quiescent, no execution is under way
// and the clock is not due to wake the loop.
func (e *Executor) Quiescent() bool {
	e.mu.Lock()
	idle := len(e.running) == 0 && (e.armed.IsZero() || e.armed.After(e.cfg.Clock.Now()))
	e.mu.Unlock()
	return idle && e.loop.Quiescent()
}

// run is one run of the loop over the tenants of the roster that are not
// deleted. The error it returns carries classes, never an error's text.
func (e *Executor) run(ctx context.Context) error {
	tenants, err := e.cfg.Tenants.List(ctx)
	if err != nil {
		return fmt.Errorf("flow executor: listing the tenants failed; class %s", errclass.Of(err))
	}
	var (
		next time.Time
		errs []error
	)
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		tctx, err := e.cfg.Tenants.EnterRegistered(ctx, t.ID)
		if err != nil {
			errs = append(errs, fmt.Errorf("flow executor: entering tenant %q failed; class %s", t.ID, errclass.Of(err)))
			continue
		}
		at, err := e.runTenant(tctx, t.ID)
		if err != nil {
			errs = append(errs, fmt.Errorf("tenant %q: %w", t.ID, err))
		}
		next = earliest(next, at)
	}
	e.arm(next)
	return errors.Join(errs...)
}

// runTenant fires the due timers of tenant id, the tenant of ctx, launches
// the executions schedule chooses and returns when the clock should wake the
// loop for the tenant next, zero for never.
func (e *Executor) runTenant(ctx context.Context, id tenant.ID) (time.Time, error) {
	now := e.cfg.Clock.Now()
	fired := fireTimers(ctx, e.cfg.Repo, e.cfg.Lines, now)
	actions, err := e.cfg.Repo.Actions(ctx, nil, store.ActionFilter{Unfinished: true})
	if err != nil {
		return time.Time{}, fmt.Errorf("flow executor: reading the unfinished actions failed; class %s", errclass.Of(err))
	}
	timer, armed, err := e.cfg.Repo.NextTimer(ctx, nil)
	if err != nil {
		return time.Time{}, fmt.Errorf("flow executor: reading the next timer failed; class %s", errclass.Of(err))
	}
	priority := e.priorities(ctx, actions)

	e.mu.Lock()
	defer e.mu.Unlock()
	executing := map[ids.IdempotencyKey]bool{}
	for x := range e.running {
		if x.tenant == id {
			executing[x.key] = true
		}
	}
	live := make(map[ids.IdempotencyKey]bool, len(actions))
	for _, a := range actions {
		live[a.Key] = !endsExecution(core.ActionStatus(a.Status))
	}
	for x := range e.retry {
		if x.tenant == id && !live[x.key] {
			delete(e.retry, x)
		}
	}
	for i, a := range actions {
		if at, ok := e.retry[execID{id, a.Key}]; ok && at.After(now) && (a.NextTryAt == nil || a.NextTryAt.Before(at)) {
			actions[i].NextTryAt = &at
		}
	}
	releases := e.release[id]
	sel := schedule(scheduleInput{
		actions: actions, executing: executing, now: now, free: e.cfg.Parallel - len(executing),
		release: releases > 0, priority: priority,
	})
	if sel.released {
		e.release[id] -= releases
	}
	for _, a := range sel.launch {
		x := execID{id, a.Key}
		e.running[x] = true
		delete(e.retry, x)
		e.execs.Add(1)
		go e.execute(ctx, x, a, a.Key == sel.head)
	}
	// A timer already due failed to fire; the loop's backoff retries it.
	if armed && timer.DueAt.After(now) {
		return earliest(sel.next, timer.DueAt), fired
	}
	return sel.next, fired
}

// priorities returns the ledger priorities of the units whose session starts
// wait for a sandbox place, when more than one action waits. A failed read
// is logged and gives none, so the waiters go by how long they waited.
func (e *Executor) priorities(ctx context.Context, actions []store.Action) map[ids.ItemID]port.Priority {
	var (
		waiting int
		units   []ids.ItemID
	)
	for _, a := range actions {
		if a.Status != string(core.StatusNoSandboxPlace) {
			continue
		}
		waiting++
		u := ids.ItemID(a.Object.ID)
		if a.Object.Kind == string(core.ObjectUnit) && core.ActionKind(a.Kind).Props().StartsSession && !slices.Contains(units, u) {
			units = append(units, u)
		}
	}
	if waiting < 2 || len(units) == 0 {
		return nil
	}
	values, err := e.cfg.Ledger.Units(ctx, nil, units)
	if err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn,
			"flow executor: reading the priorities of the waiting units failed; ordering them by waiting time",
			slog.String("class", errclass.Of(err)))
		return nil
	}
	p := make(map[ids.ItemID]port.Priority, len(values))
	for _, v := range values {
		p[v.ID] = v.Priority
	}
	return p
}

// arm sets the clock to wake the loop at next, or at no time when next is
// zero.
func (e *Executor) arm(next time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.timer != nil {
		e.timer.Stop()
	}
	e.timer, e.armed = nil, next
	if !next.IsZero() {
		e.timer = e.cfg.Clock.AfterFunc(next.Sub(e.cfg.Clock.Now()), e.loop.Wake)
	}
}

// earliest returns the earlier of a and b, a zero time counting as none.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}
