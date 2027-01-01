package observe

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Projects is what the observer reads of the registered projects.
type Projects interface {
	// Waiter grows after a confirmation that changed the projects.
	changeseq.Waiter
	// ListProjects returns the confirmed projects of the tenant in ctx.
	ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error)
	// RemoteURL returns the project's registered remote.
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
}

// Tenants is the roster whose tenants' projects are observed.
type Tenants interface {
	// List returns every tenant.
	List(ctx context.Context) ([]tenant.Tenant, error)
	// Enter returns ctx carrying the tenant id, or an error when the tenant
	// cannot be entered.
	Enter(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Options are the dependencies of an Observer. Every field is required.
type Options struct {
	// Store is what observation reads and writes.
	Store Store
	// Projects lists the projects to observe and gives their remotes.
	Projects Projects
	// Tenants lists and enters the tenants.
	Tenants Tenants
	// Forges are the supported forges; a project is observed on the first
	// one that recognizes its remote.
	Forges []forge.Forge
	// Tokens takes the token step at the start of every round.
	Tokens Tokens
	// Gate gives the state of each forge's gate.
	Gate forge.Gate
	// Changes is bumped after every save that appended changes.
	Changes changeseq.Seq
	// Clock gives the time of rounds and arms their timers.
	Clock clock.Clock
}

// Observer observes every confirmed project of every tenant, one round at a
// time per project and projects in parallel, and answers the queries of
// external.Observations. It is safe for concurrent use.
type Observer struct {
	opts      Options
	rounds    rounds
	discovery *loop.Loop

	mu       sync.Mutex
	started  bool
	stopped  bool
	loops    map[loopKey]*projectLoop
	cancel   context.CancelFunc
	watching chan struct{}
}

var _ external.Observations = (*Observer)(nil)

var errNoTenant = errors.New("observe: context carries no tenant")

type loopKey struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// New returns an Observer that has not started. A missing dependency, an
// empty Forges or a nil forge in it, gives an error naming the field.
func New(o Options) (*Observer, error) {
	for _, dep := range []struct {
		name    string
		missing bool
	}{
		{"Store", o.Store == nil},
		{"Projects", o.Projects == nil},
		{"Tenants", o.Tenants == nil},
		{"Forges", len(o.Forges) == 0 || slices.Contains(o.Forges, nil)},
		{"Tokens", o.Tokens == nil},
		{"Gate", o.Gate == nil},
		{"Changes", o.Changes == nil},
		{"Clock", o.Clock == nil},
	} {
		if dep.missing {
			return nil, fmt.Errorf("observe: option %s is missing", dep.name)
		}
	}
	ob := &Observer{
		opts:  o,
		loops: map[loopKey]*projectLoop{},
		rounds: rounds{
			store: o.Store, remotes: o.Projects, forges: slices.Clone(o.Forges),
			tokens: o.Tokens, changes: o.Changes, clock: o.Clock,
		},
	}
	ob.discovery = loop.New(ob.discover, loop.Options{
		Name: "external observation discovery", RunAtStart: true,
		MinBackoff: minBackoff, MaxBackoff: maxBackoff, Clock: o.Clock,
	})
	return ob, nil
}

// Changes implements external.Observations through Store.Changes, passing
// the caller's tx.
func (o *Observer) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]external.Change, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, errNoTenant
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", external.ErrInvalid, limit)
	}
	return o.opts.Store.Changes(ctx, tx, project, after, limit)
}

// State implements external.Observations through Store.State, passing the
// caller's tx.
func (o *Observer) State(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (external.State, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return external.State{}, errNoTenant
	}
	return o.opts.Store.State(ctx, tx, project)
}

// ChangesAppended implements external.Observations: it returns
// Options.Changes.
func (o *Observer) ChangesAppended() changeseq.Waiter { return o.opts.Changes }

// Start starts observing and returns at once. At start and after every change
// of Projects, the observer lists the confirmed projects of every tenant and
// starts a loop for each project it does not observe yet, whose first round
// runs at once. A tenant that cannot be entered is skipped and logged; a
// failed listing is logged by the loop and retried with backoff. Loops keep
// the values of ctx, its logger included, but not its cancellation. Start
// called again, or after Stop, returns an error and starts nothing.
func (o *Observer) Start(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started || o.stopped {
		return errors.New("observe: Start called after Start or Stop")
	}
	o.started = true
	seen := o.opts.Projects.ChangeSeq()
	watchCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	o.cancel, o.watching = cancel, make(chan struct{})
	o.discovery.Start(ctx)
	go o.watch(watchCtx, seen, o.watching)
	return nil
}

// Stop stops the watcher of Projects, every timer and every loop, canceling
// and waiting for rounds in progress. It returns the first error, which wraps
// ctx.Err() when ctx ends before a loop has stopped; a later Stop waits
// again. Stop before Start stops nothing.
func (o *Observer) Stop(ctx context.Context) error {
	o.mu.Lock()
	o.stopped = true
	cancel, watching := o.cancel, o.watching
	loops := make([]*projectLoop, 0, len(o.loops))
	for _, p := range o.loops {
		loops = append(loops, p)
	}
	o.mu.Unlock()

	var first error
	if cancel != nil {
		cancel()
		select {
		case <-watching:
		case <-ctx.Done():
			first = fmt.Errorf("observe: stop the watcher of projects: %w", ctx.Err())
		}
	}
	if err := o.discovery.Stop(ctx); err != nil && first == nil {
		first = err
	}
	for _, p := range loops {
		if err := p.stop(ctx); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Reschedule rereads the project's interval and arms its next round from the
// start of its last round; a round in progress arms the next one itself when
// it ends. A project not observed in the tenant of ctx returns nil. A context
// without a tenant gives an error matching none of external's sentinels; a
// failed read of the interval gives the store's error and leaves the round
// armed as it was.
func (o *Observer) Reschedule(ctx context.Context, project ids.ProjectID) error {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return errNoTenant
	}
	o.mu.Lock()
	p := o.loops[loopKey{tenant: id, project: project}]
	o.mu.Unlock()
	if p == nil {
		return nil
	}
	return p.reschedule(ctx)
}

func (o *Observer) watch(ctx context.Context, seen uint64, done chan<- struct{}) {
	defer close(done)
	for {
		next, err := o.opts.Projects.WaitChange(ctx, seen)
		if err != nil {
			return
		}
		seen = next
		o.discovery.Wake()
	}
}

// discover starts a loop for every confirmed project not observed yet. It
// returns the first failed listing after trying every tenant.
func (o *Observer) discover(ctx context.Context) error {
	tenants, err := o.opts.Tenants.List(ctx)
	if err != nil {
		return stepFailed("external observation discovery: list tenants", err)
	}
	var failed error
	for _, t := range tenants {
		tenantCtx, err := o.opts.Tenants.Enter(ctx, t.ID)
		if err != nil {
			log.FromContext(ctx).Warn("external observation skips a tenant it cannot enter", "tenant", t.ID, "class", errclass.Of(err))
			continue
		}
		projects, err := o.opts.Projects.ListProjects(tenantCtx, nil)
		if err != nil {
			if failed == nil {
				failed = stepFailed("external observation discovery: list projects of tenant "+string(t.ID), err)
			}
			continue
		}
		for _, p := range projects {
			o.observe(tenantCtx, loopKey{tenant: t.ID, project: p.ID})
		}
	}
	return failed
}

func (o *Observer) observe(ctx context.Context, key loopKey) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.stopped || o.loops[key] != nil {
		return
	}
	p := &projectLoop{project: key.project, rounds: o.rounds, gate: o.opts.Gate, clock: o.opts.Clock}
	p.loop = loop.New(p.run, loop.Options{
		Name:       fmt.Sprintf("external observation of project %s in tenant %s", key.project, key.tenant),
		RunAtStart: true, MinBackoff: minBackoff, MaxBackoff: maxBackoff, Clock: o.opts.Clock,
	})
	o.loops[key] = p
	p.loop.Start(ctx)
}
