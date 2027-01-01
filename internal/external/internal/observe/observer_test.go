package observe

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
	tenantC tenant.ID = "tenant-c"
)

var sentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrRegistrationRefused,
	external.ErrUnknownForge, external.ErrTokenInvalid, external.ErrRateLimited,
	external.ErrUnreachable, external.ErrUnknown, external.ErrNotFound,
	external.ErrRejected, external.ErrMismatch, external.ErrNotApplied,
}

// roundEvent is a round recorded in a tenant.
type roundEvent struct {
	tenant  tenant.ID
	project ids.ProjectID
	round   external.Round
}

// errorMarker stands for the text of a lower error that no log record may
// carry: a path and a driver message.
const errorMarker = "/srv/secret/marker: driver exploded"

// roundProbe sends every recorded round to events; while fail holds an error,
// SaveRound returns it and records nothing.
type roundProbe struct {
	Store
	events chan<- roundEvent
	fail   *atomic.Pointer[error]
}

func (p roundProbe) SaveRound(ctx context.Context, project ids.ProjectID, round external.Round) error {
	if err := p.fail.Load(); err != nil {
		return *err
	}
	if err := p.Store.SaveRound(ctx, project, round); err != nil {
		return err
	}
	id, _ := tenant.FromContext(ctx)
	p.events <- roundEvent{tenant: id, project: project, round: round}
	return nil
}

// roster is a Tenants whose Enter refuses the tenants in refused.
type roster struct {
	t       *testing.T
	ids     []tenant.ID
	refused map[tenant.ID]bool
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	list := make([]tenant.Tenant, 0, len(r.ids))
	for _, id := range r.ids {
		list = append(list, tenant.Tenant{ID: id, Name: string(id)})
	}
	return list, nil
}

func (r *roster) Enter(ctx context.Context, id tenant.ID) (context.Context, error) {
	if r.refused[id] {
		return ctx, errors.New("tenant is disabled: " + errorMarker)
	}
	return tenanttest.Enter(r.t, ctx, id), nil
}

// heldTokens is a Tokens that counts the token steps in progress and returns
// err. While hold is set, a step waits until hold is closed or, unless
// stubborn, until its context ends.
type heldTokens struct {
	mu       sync.Mutex
	active   int
	peak     int
	hold     chan struct{}
	stubborn bool
	err      error
}

func (d *heldTokens) BeginRound(ctx context.Context, _ string) error {
	d.mu.Lock()
	d.active++
	d.peak = max(d.peak, d.active)
	hold, stubborn, err := d.hold, d.stubborn, d.err
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.active--
		d.mu.Unlock()
	}()
	switch {
	case hold == nil:
		return err
	case stubborn:
		<-hold
		return err
	}
	select {
	case <-hold:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// holdRounds makes the following token steps wait until release is called.
func (d *heldTokens) holdRounds(stubborn bool) (release func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	hold := make(chan struct{})
	d.hold, d.stubborn = hold, stubborn
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.hold = nil
		close(hold)
	}
}

func (d *heldTokens) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
}

func (d *heldTokens) counts() (active, peak int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.active, d.peak
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type obsRig struct {
	t        *testing.T
	base     context.Context
	ctx      context.Context
	clock    *clocktest.Manual
	forge    *forgetest.Forge
	store    *observetest.Store
	projects *externaltest.Fake
	tenants  *roster
	tokens   *heldTokens
	gate     *forgetest.Gate
	seq      *testSeq
	events   chan roundEvent
	saveFail atomic.Pointer[error]
	logs     *syncBuffer
	obs      *Observer
}

// newObsRig returns an observer, not started, over doubles; base carries no
// tenant and logs into logs, ctx is base in tenant-a.
func newObsRig(t *testing.T) *obsRig {
	t.Helper()
	logs := &syncBuffer{}
	base := log.WithLogger(context.Background(), slog.New(slog.NewTextHandler(logs, nil)))
	clk := clocktest.New(t0.Add(time.Hour))
	r := &obsRig{
		t: t, base: base, ctx: tenanttest.Enter(t, base, tenantA), clock: clk,
		forge: forgetest.NewForge("https://forge.test", clk), store: observetest.NewStore(),
		projects: externaltest.New(), tenants: &roster{t: t, ids: []tenant.ID{tenantA}},
		tokens: &heldTokens{}, gate: forgetest.NewGate(), seq: &testSeq{},
		events: make(chan roundEvent, 100), logs: logs,
	}
	obs, err := New(Options{
		Store: roundProbe{Store: r.store, events: r.events, fail: &r.saveFail}, Projects: r.projects, Tenants: r.tenants,
		Forges: []forge.Forge{r.forge}, Tokens: r.tokens, Gate: r.gate, Changes: r.seq, Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.obs = obs
	t.Cleanup(func() {
		if err := obs.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return r
}

func remoteOf(name string) string { return "https://forge.test/owner/" + name + ".git" }

func (r *obsRig) in(id tenant.ID) context.Context { return tenanttest.Enter(r.t, r.base, id) }

// addProject confirms a project named name in the projects and, for each
// tenant (tenant-a when none is given), in that tenant's store.
func (r *obsRig) addProject(name string, tenants ...tenant.ID) ids.ProjectID {
	r.t.Helper()
	id := ids.ProjectID(name)
	r.forge.AddRepo(remoteOf(name), forge.RepoInfo{ID: name, DefaultBranch: "main"})
	r.projects.AddProject(external.Project{ID: id, Name: name, DefaultBranch: "main"}, remoteOf(name))
	if len(tenants) == 0 {
		tenants = []tenant.ID{tenantA}
	}
	for _, tid := range tenants {
		if err := r.store.AddProject(r.in(tid), id, t0); err != nil {
			r.t.Fatal(err)
		}
	}
	return id
}

// register makes a first registration of a project named name, pending in
// the projects and in the store.
func (r *obsRig) register(name string) ids.ProjectID {
	r.t.Helper()
	id, dir := ids.ProjectID(name), "/repos/"+name
	r.forge.AddRepo(remoteOf(name), forge.RepoInfo{ID: name, DefaultBranch: "main"})
	r.projects.SetRegistration(dir, external.PendingRegistration{
		Project: id, Name: name, RemoteURL: remoteOf(name), DefaultBranch: "main", New: true,
	}, nil)
	if _, err := r.projects.Register(r.ctx, dir); err != nil {
		r.t.Fatal(err)
	}
	if err := r.store.AddPending(r.ctx, id); err != nil {
		r.t.Fatal(err)
	}
	return id
}

func (r *obsRig) confirm(id ids.ProjectID) {
	r.t.Helper()
	if err := r.store.AddProject(r.ctx, id, r.clock.Now()); err != nil {
		r.t.Fatal(err)
	}
	if err := r.projects.Confirm(r.ctx, id); err != nil {
		r.t.Fatal(err)
	}
}

func (r *obsRig) setInterval(id ids.ProjectID, d time.Duration) {
	r.t.Helper()
	if err := r.store.SetInterval(r.ctx, id, d); err != nil {
		r.t.Fatal(err)
	}
}

func (r *obsRig) start() {
	r.t.Helper()
	if err := r.obs.Start(r.base); err != nil {
		r.t.Fatal(err)
	}
}

// nextRound, noRound, armed, activeRounds and quiescent call synctest.Wait, so
// only tests running in a synctest bubble use them.

func (r *obsRig) nextRound() roundEvent {
	r.t.Helper()
	synctest.Wait()
	select {
	case ev := <-r.events:
		return ev
	default:
		r.t.Fatal("no round recorded")
		return roundEvent{}
	}
}

func (r *obsRig) roundAt(id ids.ProjectID, started time.Time) roundEvent {
	r.t.Helper()
	ev := r.nextRound()
	if ev.project != id || !ev.round.Started.Equal(started) {
		r.t.Fatalf("round of %s started at %v, want %s at %v", ev.project, ev.round.Started, id, started)
	}
	return ev
}

func (r *obsRig) noRound() {
	r.t.Helper()
	synctest.Wait()
	select {
	case ev := <-r.events:
		r.t.Fatalf("unexpected round %+v", ev)
	default:
	}
}

// armed checks that the clock's armed deadlines are exactly want, in firing
// order.
func (r *obsRig) armed(want ...time.Time) {
	r.t.Helper()
	synctest.Wait()
	if got := r.clock.Deadlines(); !slices.EqualFunc(got, want, time.Time.Equal) {
		r.t.Fatalf("deadlines = %s, want %s", fmtTimes(got), fmtTimes(want))
	}
}

func fmtTimes(ts []time.Time) string {
	parts := make([]string, len(ts))
	for i, t := range ts {
		parts[i] = t.Format(time.TimeOnly)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func (r *obsRig) activeRounds(n int) {
	r.t.Helper()
	synctest.Wait()
	if active, _ := r.tokens.counts(); active != n {
		r.t.Fatalf("%d rounds in progress, want %d", active, n)
	}
}

// quiescent checks that the loop named what runs nothing and has nothing
// pending.
func (r *obsRig) quiescent(what string, l interface{ Quiescent() bool }) {
	r.t.Helper()
	synctest.Wait()
	if !l.Quiescent() {
		r.t.Fatalf("%s is not quiescent", what)
	}
}

// loopSettled checks that the loop of a tenant-a project runs no round and
// has no wake pending.
func (r *obsRig) loopSettled(project ids.ProjectID) {
	r.t.Helper()
	r.obs.mu.Lock()
	p := r.obs.loops[loopKey{tenant: tenantA, project: project}]
	r.obs.mu.Unlock()
	if p == nil {
		r.t.Fatalf("%s is not observed", project)
	}
	r.quiescent("the loop of "+string(project), p.loop)
}

func (r *obsRig) observed(id tenant.ID, project ids.ProjectID) bool {
	r.obs.mu.Lock()
	defer r.obs.mu.Unlock()
	return r.obs.loops[loopKey{tenant: id, project: project}] != nil
}

func matchesSentinel(err error) bool {
	return slices.ContainsFunc(sentinels, func(s error) bool { return errors.Is(err, s) })
}

// TestObservationsQueries checks that the queries require a tenant and a
// positive limit before reaching the store, report an unknown project, and
// answer through the store with the caller's transaction.
func TestObservationsQueries(t *testing.T) {
	r := newObsRig(t)
	p := r.addProject("one")
	if err := r.store.AddTargetBranch(r.ctx, p, "main"); err != nil {
		t.Fatal(err)
	}
	if err := r.store.SaveBranches(r.ctx, p, []external.BranchState{{Branch: "main", Head: "B", Exists: true}},
		[]external.Change{{Project: p, Kind: external.ChangeBranchMoved, At: t0, Branch: "main", OldHead: "A", NewHead: "B"}}); err != nil {
		t.Fatal(err)
	}
	before := len(r.store.Calls())

	if _, err := r.obs.Changes(context.Background(), nil, p, 0, 10); err == nil || matchesSentinel(err) {
		t.Fatalf("Changes without a tenant = %v, want an error matching no sentinel", err)
	}
	if _, err := r.obs.State(context.Background(), nil, p); err == nil || matchesSentinel(err) {
		t.Fatalf("State without a tenant = %v, want an error matching no sentinel", err)
	}
	for _, limit := range []int{0, -1} {
		if _, err := r.obs.Changes(r.ctx, nil, p, 0, limit); !errors.Is(err, external.ErrInvalid) {
			t.Fatalf("Changes with limit %d = %v, want ErrInvalid", limit, err)
		}
	}
	if n := len(r.store.Calls()) - before; n != 0 {
		t.Fatalf("refused queries called the store %d times", n)
	}
	if _, err := r.obs.Changes(r.ctx, nil, "unknown", 0, 10); !errors.Is(err, external.ErrProjectNotFound) {
		t.Fatalf("Changes of an unknown project = %v, want ErrProjectNotFound", err)
	}
	if _, err := r.obs.State(r.ctx, nil, "unknown"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Fatalf("State of an unknown project = %v, want ErrProjectNotFound", err)
	}

	tx := &gorm.DB{}
	if got, err := r.obs.Changes(r.ctx, tx, p, 0, 10); err != nil || len(got) != 1 || got[0].Number != 1 || got[0].NewHead != "B" {
		t.Fatalf("Changes = %+v, %v; want change 1", got, err)
	}
	if got, err := r.obs.Changes(r.ctx, tx, p, 1, 10); err != nil || len(got) != 0 {
		t.Fatalf("Changes after 1 = %+v, %v; want none", got, err)
	}
	if st, err := r.obs.State(r.ctx, tx, p); err != nil || st.Project != p || len(st.Branches) != 1 || st.Branches[0].Head != "B" {
		t.Fatalf("State = %+v, %v", st, err)
	}
	var passed int
	for _, c := range r.store.Calls()[before:] {
		if c.Project != p {
			continue
		}
		if c.Tx != tx {
			t.Fatalf("%s got tx %p, want %p", c.Method, c.Tx, tx)
		}
		passed++
	}
	if passed != 3 {
		t.Fatalf("%d store queries of the project, want 3", passed)
	}
}

// TestChangesAppendedIsGivenSequence checks that ChangesAppended is the
// sequence given in Options.
func TestChangesAppendedIsGivenSequence(t *testing.T) {
	r := newObsRig(t)
	if got := r.obs.ChangesAppended(); got != changeseq.Waiter(r.seq) {
		t.Fatalf("ChangesAppended = %v, want the given sequence", got)
	}
	r.seq.Bump()
	if got := r.obs.ChangesAppended().ChangeSeq(); got != 1 {
		t.Fatalf("sequence = %d after a bump, want 1", got)
	}
}

// TestOneRoundPerProject checks that a round still running past the next
// due time is not joined by a second one, and that the round due meanwhile
// follows as soon as it ends.
func TestOneRoundPerProject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		s := r.clock.Now()
		r.start()
		r.roundAt(p, s)
		r.armed(s.Add(time.Minute))

		release := r.tokens.holdRounds(false)
		r.clock.Advance(time.Minute)
		r.activeRounds(1)
		r.clock.Advance(3 * time.Minute)
		if err := r.obs.Reschedule(r.ctx, p); err != nil {
			t.Fatal(err)
		}
		r.armed()
		release()

		r.roundAt(p, s.Add(time.Minute))
		r.roundAt(p, s.Add(4*time.Minute))
		r.armed(s.Add(5 * time.Minute))
		if _, peak := r.tokens.counts(); peak != 1 {
			t.Fatalf("%d rounds ran at once, want 1", peak)
		}
	})
}

// TestProjectsObservedInParallel checks that the rounds of two projects run
// at the same time.
func TestProjectsObservedInParallel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		one, two := r.addProject("one"), r.addProject("two")
		release := r.tokens.holdRounds(false)
		s := r.clock.Now()
		r.start()
		r.activeRounds(2)
		release()

		got := map[ids.ProjectID]time.Time{}
		for range 2 {
			ev := r.nextRound()
			got[ev.project] = ev.round.Started
		}
		if len(got) != 2 || !got[one].Equal(s) || !got[two].Equal(s) {
			t.Fatalf("rounds = %v, want one of each project at %v", got, s)
		}
		r.armed(s.Add(time.Minute), s.Add(time.Minute))
	})
}

// TestNewProjectObservedAfterConfirm checks that a project confirmed while
// the observer runs is observed at once.
func TestNewProjectObservedAfterConfirm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		one := r.addProject("one")
		s := r.clock.Now()
		r.start()
		r.roundAt(one, s)
		r.armed(s.Add(time.Minute))

		two := r.register("two")
		r.clock.Advance(10 * time.Second)
		r.confirm(two)
		r.roundAt(two, s.Add(10*time.Second))
		r.armed(s.Add(time.Minute), s.Add(70*time.Second))
	})
}

// TestPendingProjectNotObserved checks that a first registration not yet
// confirmed is never observed, at start or when other projects change.
func TestPendingProjectNotObserved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		one := r.addProject("one")
		pending := r.register("two")
		s := r.clock.Now()
		r.start()
		r.roundAt(one, s)

		three := r.register("three")
		r.confirm(three)
		r.roundAt(three, s)
		r.quiescent("discovery", r.obs.discovery)

		if r.observed(tenantA, pending) {
			t.Fatal("the pending project is observed")
		}
		for _, c := range r.store.Calls() {
			if c.Project == pending {
				t.Fatalf("store call %+v for the pending project", c)
			}
		}
		for _, c := range r.projects.Calls() {
			if c.Project == pending && c.Method == externaltest.MethodRemoteURL {
				t.Fatalf("remote of the pending project read: %+v", c)
			}
		}
	})
}

// TestEveryTenantObserved checks that the projects of every tenant are
// observed in that tenant and a tenant that cannot be entered is skipped and
// logged.
func TestEveryTenantObserved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		r.tenants.ids = []tenant.ID{tenantA, tenantC, tenantB}
		r.tenants.refused = map[tenant.ID]bool{tenantC: true}
		p := r.addProject("one", tenantA, tenantB)
		s := r.clock.Now()
		r.start()

		seen := map[tenant.ID]bool{}
		for range 2 {
			ev := r.nextRound()
			if ev.project != p || !ev.round.Started.Equal(s) {
				t.Fatalf("round %+v, want %s at %v", ev, p, s)
			}
			seen[ev.tenant] = true
		}
		if !seen[tenantA] || !seen[tenantB] {
			t.Fatalf("rounds recorded in %v, want %s and %s", seen, tenantA, tenantB)
		}
		r.quiescent("discovery", r.obs.discovery)
		r.noRound()
		for _, id := range []tenant.ID{tenantA, tenantB} {
			if st, err := r.store.State(r.in(id), nil, p); err != nil || !st.LastRound.Started.Equal(s) {
				t.Fatalf("state in %s = %+v, %v", id, st, err)
			}
		}
		if r.observed(tenantC, p) {
			t.Fatalf("project observed in %s", tenantC)
		}
		if logs := r.logs.String(); !strings.Contains(logs, "cannot enter") || !strings.Contains(logs, string(tenantC)) {
			t.Fatalf("logs = %q, want the skipped tenant", logs)
		}
	})
}

// TestDiscoveryLogsNoErrorText checks that the record for a tenant that
// cannot be entered names the tenant and a class, not the error's text.
func TestDiscoveryLogsNoErrorText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		r.tenants.ids = []tenant.ID{tenantA, tenantC}
		r.tenants.refused = map[tenant.ID]bool{tenantC: true}
		r.addProject("one")
		r.start()
		r.nextRound()
		r.quiescent("discovery", r.obs.discovery)
		logs := r.logs.String()
		if !strings.Contains(logs, string(tenantC)) || !strings.Contains(logs, "class=failed") {
			t.Fatalf("logs = %q, want the tenant and a class", logs)
		}
		if strings.Contains(logs, "driver exploded") || strings.Contains(logs, "/srv/secret") {
			t.Fatalf("logs carry the text of the error: %q", logs)
		}
	})
}

// TestLoopFailuresCarryNoStoreText checks that a store failure in a project's
// round reaches speed's loop as an error naming the project and the step.
func TestLoopFailuresCarryNoStoreText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newObsRig(t)
		p := r.addProject("one")
		fail := errors.New(errorMarker)
		r.saveFail.Store(&fail)
		r.start()
		synctest.Wait()
		logs := r.logs.String()
		if !strings.Contains(logs, string(p)) || !strings.Contains(logs, "round failed (failed)") {
			t.Fatalf("logs = %q, want the project and the step", logs)
		}
		if strings.Contains(logs, "driver exploded") || strings.Contains(logs, "/srv/secret") {
			t.Fatalf("logs carry the text of the store error: %q", logs)
		}
	})
}

// TestStopEndsEveryLoop checks that Stop cancels rounds in progress, disarms
// every timer and ends the watch for new projects, and that it reports a
// loop still running when its context ends.
func TestStopEndsEveryLoop(t *testing.T) {
	t.Run("ends everything", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newObsRig(t)
			r.addProject("one")
			two := r.addProject("two")
			r.setInterval(two, 5*time.Minute)
			s := r.clock.Now()
			r.start()
			r.nextRound()
			r.nextRound()
			r.armed(s.Add(time.Minute), s.Add(5*time.Minute))
			r.tokens.holdRounds(false)
			r.clock.Advance(time.Minute)
			r.activeRounds(1)
			r.armed(s.Add(5 * time.Minute))

			if err := r.obs.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			if active, _ := r.tokens.counts(); active != 0 {
				t.Fatalf("%d rounds still in progress", active)
			}
			r.noRound()
			r.armed()
			three := r.register("three")
			r.confirm(three)
			r.clock.Advance(10 * time.Minute)
			r.armed()
			r.noRound()
			if r.observed(tenantA, three) {
				t.Fatal("a project confirmed after Stop is observed")
			}
			if err := r.obs.Start(r.base); err == nil {
				t.Fatal("Start after Stop succeeded")
			}
		})
	})
	t.Run("reports a loop that does not stop in time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newObsRig(t)
			p := r.addProject("one")
			s := r.clock.Now()
			r.start()
			r.roundAt(p, s)
			r.armed(s.Add(time.Minute))
			release := r.tokens.holdRounds(true)
			r.clock.Advance(time.Minute)
			r.activeRounds(1)

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := r.obs.Stop(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("Stop = %v, want context.Canceled", err)
			}
			release()
			if err := r.obs.Stop(context.Background()); err != nil {
				t.Fatalf("second Stop = %v", err)
			}
			if active, _ := r.tokens.counts(); active != 0 {
				t.Fatalf("%d rounds still in progress", active)
			}
		})
	})
}

// TestNewRequiresDependencies checks that New names each missing
// dependency.
func TestNewRequiresDependencies(t *testing.T) {
	full := func() Options {
		clk := clocktest.New(t0)
		return Options{
			Store: observetest.NewStore(), Projects: externaltest.New(), Tenants: &roster{t: t},
			Forges: []forge.Forge{forgetest.NewForge("https://forge.test", clk)}, Tokens: &heldTokens{},
			Gate: forgetest.NewGate(), Changes: &testSeq{}, Clock: clk,
		}
	}
	if _, err := New(full()); err != nil {
		t.Fatalf("New with every dependency = %v", err)
	}
	for _, tc := range []struct {
		name  string
		unset func(*Options)
	}{
		{"Store", func(o *Options) { o.Store = nil }},
		{"Projects", func(o *Options) { o.Projects = nil }},
		{"Tenants", func(o *Options) { o.Tenants = nil }},
		{"Forges", func(o *Options) { o.Forges = nil }},
		{"Forges", func(o *Options) { o.Forges = []forge.Forge{nil} }},
		{"Tokens", func(o *Options) { o.Tokens = nil }},
		{"Gate", func(o *Options) { o.Gate = nil }},
		{"Changes", func(o *Options) { o.Changes = nil }},
		{"Clock", func(o *Options) { o.Clock = nil }},
	} {
		o := full()
		tc.unset(&o)
		if obs, err := New(o); err == nil || obs != nil || !strings.Contains(err.Error(), tc.name) {
			t.Errorf("New without %s = %v, %v; want an error naming it", tc.name, obs, err)
		}
	}
}
