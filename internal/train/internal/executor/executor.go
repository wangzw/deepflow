package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

const (
	pruneInterval = time.Hour
	retention     = 7 * 24 * time.Hour
	// startSweepKey is a form the core never writes, like the keys of the other ref actions.
	startSweepKey ids.IdempotencyKey = "sweep/start"
)

// Line is the processing line the executor hands the results of actions to.
type Line interface {
	// Deliver runs, in one transaction of project's processing line, finish when it is not nil, the application of
	// in to target's state when in is not nil, the rounds that follow, their writes and the Record calls of their
	// decisions. An error of any of them rolls the transaction back and is returned; a ctx that ends before the
	// transaction begins returns ctx.Err() and changes nothing.
	Deliver(ctx context.Context, project ids.ProjectID, target string, in core.Input,
		finish func(ctx context.Context, tx *gorm.DB) error) error
	// Wake asks for a processing of project, in the tenant ctx carries, soon.
	Wake(ctx context.Context, project ids.ProjectID)
}

// Config is what New needs; every field is required.
type Config struct {
	Repo     store.Repository
	Exec     port.Exec
	External port.External
	Clock    clock.Clock
	// Tenants lists the tenants whose action records the executor runs and enters them.
	Tenants tenant.Catalog
}

// Executor records, executes and settles train's action records. It is safe
// for concurrent use.
type Executor struct {
	repo     store.Repository
	exec     port.Exec
	external port.External
	clock    clock.Clock
	tenants  tenant.Catalog
	handlers map[train.ActionKind]handler
	wake     func(ctx context.Context, project ids.ProjectID)
	// afterScan, when set, is called each time a runner ends a scan.
	afterScan func()
	// afterTry, when set, is called with a record's key each time a runner has ended a try of it.
	afterTry func(key ids.IdempotencyKey)

	mu      sync.Mutex
	started bool
	stopped bool
	line    Line
	base    context.Context
	cancel  context.CancelFunc
	runners map[runnerKey]*runner
	tries   sync.WaitGroup

	// startedAt is when Start was called; Grants uses no reading of the check capacity begun before it.
	startedAt time.Time
}

type runnerKey struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// runner runs the action records of one project of one tenant. The executor's mutex guards its fields after loop,
// except pruneAt, which only its scans use.
type runner struct {
	key  runnerKey
	ctx  context.Context
	loop *loop.Loop

	// pending is set from a wake until the scan it asks for begins.
	pending, scanning bool
	running           map[ids.IdempotencyKey]bool
	// holds keeps records whose failed try could not be written from being tried again before the time given.
	holds map[ids.IdempotencyKey]time.Time
	// settled keeps the last try of each key whose end was written, so that no try starts from a record read
	// before that write.
	settled  map[ids.IdempotencyKey]try
	timer    clock.Timer
	deadline time.Time
	armed    uint64
	pruneAt  time.Time
}

// New returns an executor that runs action records with the dependencies c gives. A nil field of c is an error
// naming it.
func New(c Config) (*Executor, error) {
	var missing []string
	for _, f := range []struct {
		name  string
		isNil bool
	}{
		{"Repo", c.Repo == nil},
		{"Exec", c.Exec == nil},
		{"External", c.External == nil},
		{"Clock", c.Clock == nil},
		{"Tenants", c.Tenants == nil},
	} {
		if f.isNil {
			missing = append(missing, f.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("executor: Config without %s", strings.Join(missing, ", "))
	}
	e := &Executor{
		repo: c.Repo, exec: c.Exec, external: c.External, clock: c.Clock, tenants: c.Tenants,
		handlers: map[train.ActionKind]handler{}, runners: map[runnerKey]*runner{},
	}
	e.wake = e.wakeProject
	for _, set := range []map[train.ActionKind]handler{e.stepHandlers(), e.platformHandlers(), e.capacityHandlers()} {
		maps.Copy(e.handlers, set)
	}
	return e, nil
}

// Start starts running the action records of every tenant the roster lists that is not deleted, handing their
// results to line, and returns. For each project of such a tenant, it records the sweep of the project's refs under
// the key sweep/start when the project has unfinished records, renewing a finished one, and then starts the
// project's runner. A decision that commits during Start can start a runner sooner, so a try may begin before the
// sweep is recorded; the order of tries is the same, since the sweep takes the project's next Seq either way. A
// project's records are tried when due, oldest Seq first and at most one try of a record at a time, and its
// records finished more than seven days before are pruned hourly, except the project's reading of the check
// capacity. Start fails for a nil line, a second call or a call after Stop, and when the roster cannot be
// listed, a tenant entered, its records read or a sweep recorded; Stop stops what it started.
func (e *Executor) Start(ctx context.Context, line Line) error {
	if line == nil {
		return errors.New("executor: Start without a line")
	}
	e.mu.Lock()
	if e.started || e.stopped {
		e.mu.Unlock()
		return errors.New("executor: Start after Start or Stop")
	}
	e.started, e.line, e.startedAt = true, line, e.clock.Now()
	e.base, e.cancel = context.WithCancel(context.WithoutCancel(ctx))
	e.mu.Unlock()
	tenants, err := e.tenants.List(ctx)
	if err != nil {
		return fmt.Errorf("executor: list the tenants: %w", err)
	}
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		if resumeErr := e.resume(t.ID); resumeErr != nil {
			return resumeErr
		}
	}
	return nil
}

func (e *Executor) resume(id tenant.ID) error {
	ctx, err := e.enter(id)
	if err != nil {
		return err
	}
	projects, err := e.repo.Projects(ctx, nil)
	if err != nil {
		return fmt.Errorf("executor: read the projects of tenant %s: %w", id, err)
	}
	open, err := e.repo.Actions(ctx, nil, store.ActionFilter{Unfinished: true})
	if err != nil {
		return fmt.Errorf("executor: read the unfinished action records of tenant %s: %w", id, err)
	}
	unfinished := map[ids.ProjectID]bool{}
	for _, r := range open {
		unfinished[r.Project] = true
	}
	for _, p := range projects {
		if unfinished[p.Project] {
			err = e.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
				return e.recordStartSweep(ctx, tx, p.Project)
			})
			if err != nil {
				return fmt.Errorf("executor: record the start sweep of project %s: %w", p.Project, err)
			}
		}
		if err = e.kick(id, p.Project); err != nil {
			return err
		}
	}
	return nil
}

func (e *Executor) recordStartSweep(ctx context.Context, tx *gorm.DB, project ids.ProjectID) error {
	s, err := newSpec(startSweepKey, train.ActionSweepRefs, refsPayload{})
	if err != nil {
		return err
	}
	stored, err := e.repo.Actions(ctx, tx, store.ActionFilter{Projects: []ids.ProjectID{project}, Keys: []ids.IdempotencyKey{s.key}})
	if err != nil {
		return err
	}
	var prev *store.ActionRecord
	if len(stored) > 0 {
		prev = &stored[0]
	}
	r := store.ActionRecord{Project: project, Key: s.key, Kind: s.kind, Payload: s.payload, CreatedAt: e.clock.Now()}
	_, _, err = e.put(ctx, tx, r, prev)
	return err
}

func (e *Executor) enter(id tenant.ID) (context.Context, error) {
	e.mu.Lock()
	base := e.base
	e.mu.Unlock()
	ctx, err := e.tenants.EnterRegistered(base, id)
	if err != nil {
		return nil, fmt.Errorf("executor: enter tenant %s: %w", id, err)
	}
	return ctx, nil
}

// kick asks the runner of project in tenant id for a scan, starting the runner when there is none. It does nothing
// before Start and after Stop.
func (e *Executor) kick(id tenant.ID, project ids.ProjectID) error {
	key := runnerKey{tenant: id, project: project}
	e.mu.Lock()
	handled := e.wokeLocked(key)
	e.mu.Unlock()
	if handled {
		return nil
	}
	ctx, err := e.enter(id)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.wokeLocked(key) {
		return nil
	}
	rn := &runner{
		key: key, ctx: ctx, pending: true, running: map[ids.IdempotencyKey]bool{}, holds: map[ids.IdempotencyKey]time.Time{},
		settled: map[ids.IdempotencyKey]try{},
	}
	rn.loop = loop.New(func(ctx context.Context) error { return e.scan(ctx, rn) }, loop.Options{
		Name: "train executor of project " + string(project), RunAtStart: true,
		MinBackoff: firstRetryDelay, MaxBackoff: maxRetryDelay, Clock: e.clock,
	})
	e.runners[key] = rn
	rn.loop.Start(ctx)
	return nil
}

func (e *Executor) wakeProject(ctx context.Context, project ids.ProjectID) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "action records not run: no tenant in the context",
			slog.String("project", string(project)))
		return
	}
	if err := e.kick(id, project); err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "action records not run",
			slog.String("project", string(project)), slog.String("error_class", errorClass(err)))
	}
}

// wokeLocked wakes the runner of key and reports true when there is one, or reports true when the executor does
// not run.
func (e *Executor) wokeLocked(key runnerKey) bool {
	if !e.started || e.stopped {
		return true
	}
	rn := e.runners[key]
	if rn != nil {
		e.wakeLocked(rn)
	}
	return rn != nil
}

func (e *Executor) wakeLocked(rn *runner) {
	if !e.stopped {
		rn.pending = true
		rn.loop.Wake()
	}
}

// Stop stops starting tries, cancels the context of the running ones and waits for them and for every runner until
// ctx ends; what a try returns after Stop is not written, so its record stays unfinished. It returns an error
// wrapping ctx.Err() when ctx ends first; a later call waits again. Stop may be called before Start, which then
// fails.
func (e *Executor) Stop(ctx context.Context) error {
	e.mu.Lock()
	e.stopped = true
	runners := slices.Collect(maps.Values(e.runners))
	for _, rn := range runners {
		rn.armed++
		if rn.timer != nil {
			rn.timer.Stop()
		}
		rn.timer, rn.deadline = nil, time.Time{}
	}
	cancel := e.cancel
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	var errs []error
	for _, rn := range runners {
		if err := rn.loop.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	ended := make(chan struct{})
	go func() {
		e.tries.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-ctx.Done():
		errs = append(errs, fmt.Errorf("executor: stop: %w", ctx.Err()))
	}
	return errors.Join(errs...)
}
