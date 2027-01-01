package check_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/check"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// interval is the alive and check interval of every runner.
const interval = 5 * time.Minute

// waitLimit bounds each wait for a loop, so a missing call fails the test
// instead of hanging it.
const waitLimit = 10 * time.Second

var errRefused = errors.New("refused by the test")

// logKeys are the attributes of a runner's log records the tests compare.
var logKeys = []string{"level", "msg", "loop", "tenant_id", "error"}

// event is a call a runner made, with the tenant of its context.
type event struct {
	call   string
	tenant tenant.ID
	at     time.Time
	gap    *reconcile.Period
	err    error
}

func (e event) String() string {
	s := strings.TrimSpace(fmt.Sprintf("%s %s", e.call, e.tenant))
	if !e.at.IsZero() {
		s += fmt.Sprintf(" at %v", e.at.Sub(t0))
	}
	if e.gap != nil {
		end := "open"
		if e.gap.End != nil {
			end = e.gap.End.Sub(t0).String()
		}
		s += fmt.Sprintf(" gap %s %v..%s", e.gap.Kind, e.gap.Start.Sub(t0), end)
	}
	return s
}

// texts returns the texts of the events whose call starts with prefix, in
// their order.
func texts(events []event, prefix string) []string {
	var out []string
	for _, e := range events {
		if strings.HasPrefix(e.call, prefix) {
			out = append(out, e.String())
		}
	}
	return out
}

// syncLog collects the JSON log records of a runner's goroutines.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// has reports whether any record holds text.
func (l *syncLog) has(text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Contains(l.buf.String(), text)
}

// records returns the records reduced to logKeys, sorted by their text.
func (l *syncLog) records(t *testing.T) []string {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		kept := map[string]any{}
		for _, k := range logKeys {
			if v, ok := rec[k]; ok {
				kept[k] = v
			}
		}
		b, err := json.Marshal(kept)
		if err != nil {
			t.Fatalf("log record %v: %v", kept, err)
		}
		out = append(out, string(b))
	}
	slices.Sort(out)
	return out
}

// rec returns the text records gives for a record with these keys and values.
func rec(kv ...string) string {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	b, _ := json.Marshal(m)
	return string(b)
}

// roster is the fake Tenants; it enters tenants with tenanttest. A List while
// failList is set, and the entering of failEnter, is reported on events and
// refused with refusal.
type roster struct {
	t         *testing.T
	events    chan<- event
	tenants   []tenant.Tenant
	refusal   error
	mu        sync.Mutex
	failList  bool
	failEnter tenant.ID
}

func (r *roster) fail(list bool, enter tenant.ID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failList, r.failEnter = list, enter
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	r.mu.Lock()
	fail := r.failList
	r.mu.Unlock()
	if fail {
		r.events <- event{call: "refused list"}
		return nil, r.refusal
	}
	return slices.Clone(r.tenants), nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.mu.Lock()
	fail := r.failEnter == id
	r.mu.Unlock()
	if fail {
		r.events <- event{call: "refused enter", tenant: id}
		return ctx, r.refusal
	}
	return tenanttest.Enter(r.t, ctx, id), nil
}

// aliveLog is the fake Alive: it keeps each tenant's last alive instant and
// reports every record on events; the first record of a tenant in refuse is
// refused with refusal and keeps nothing.
type aliveLog struct {
	events  chan<- event
	mu      sync.Mutex
	last    map[tenant.ID]time.Time
	refuse  map[tenant.ID]bool
	refusal error
}

func (a *aliveLog) LastAlive(ctx context.Context, _ *gorm.DB) (time.Time, error) {
	id, _ := tenant.FromContext(ctx)
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.last[id], nil
}

func (a *aliveLog) RecordAlive(ctx context.Context, at time.Time, gap *reconcile.Period) error {
	id, _ := tenant.FromContext(ctx)
	a.mu.Lock()
	refuse := a.refuse[id]
	delete(a.refuse, id)
	if !refuse {
		a.last[id] = at
	}
	a.mu.Unlock()
	if refuse {
		a.events <- event{call: "refused alive", tenant: id, at: at, gap: gap}
		return a.refusal
	}
	a.events <- event{call: "alive", tenant: id, at: at, gap: gap}
	return nil
}

// loopRig runs a Runner over a roster with a manual clock, every call
// reported on events.
type loopRig struct {
	t      *testing.T
	clock  *clocktest.Manual
	logs   *syncLog
	events chan event
	roster *roster
	alive  *aliveLog
	// failCheck is the tenant whose checks fail with refusal.
	failCheck tenant.ID
	refusal   error
	runner    *check.Runner
}

func newLoopRig(t *testing.T, clk *clocktest.Manual, tenants ...tenant.Tenant) *loopRig {
	events := make(chan event)
	return &loopRig{
		t: t, clock: clk, logs: &syncLog{}, events: events, refusal: errRefused,
		roster: &roster{t: t, events: events, tenants: tenants, refusal: errRefused},
		alive: &aliveLog{
			events: events, last: map[tenant.ID]time.Time{}, refuse: map[tenant.ID]bool{}, refusal: errRefused,
		},
	}
}

// check reports the check on events and fails it for failCheck.
func (r *loopRig) check(ctx context.Context) error {
	id, _ := tenant.FromContext(ctx)
	r.events <- event{call: "check", tenant: id, at: r.clock.Now()}
	if id == r.failCheck {
		return r.refusal
	}
	return nil
}

// start starts a runner over the rig's check, alive log and roster, with the
// config changed by edit when edit is not nil.
func (r *loopRig) start(edit func(*check.RunnerConfig)) {
	r.t.Helper()
	c := check.RunnerConfig{Check: r.check, Alive: r.alive, Tenants: r.roster, Clock: r.clock, Interval: interval}
	if edit != nil {
		edit(&c)
	}
	runner, err := check.NewRunner(c)
	if err != nil {
		r.t.Fatalf("NewRunner: %v", err)
	}
	r.runner = runner
	r.t.Cleanup(func() { r.stop() })
	runner.Start(log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(r.logs, nil))))
}

// stop stops the runner, taking the calls it still reports, and returns them.
func (r *loopRig) stop() []event {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.runner.Stop(ctx) }()
	var late []event
	for {
		select {
		case err := <-done:
			if err != nil {
				r.t.Errorf("Stop: %v", err)
			}
			return late
		case e := <-r.events:
			late = append(late, e)
		}
	}
}

// next returns the next n calls, in the order they were reported.
func (r *loopRig) next(n int) []event {
	r.t.Helper()
	out := make([]event, 0, n)
	for len(out) < n {
		select {
		case e := <-r.events:
			out = append(out, e)
		case <-time.After(waitLimit):
			r.t.Fatalf("waited for %d calls, got %v", n, out)
		}
	}
	return out
}

// tick advances the clock by d and returns the next n calls.
func (r *loopRig) tick(d time.Duration, n int) []event {
	r.t.Helper()
	r.clock.Advance(d)
	return r.next(n)
}

func equal(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got %q\nwant %q", what, got, want)
	}
}

// calls returns the event texts of call for each tenant at offset d from t0.
func calls(call string, d time.Duration, tenants ...tenant.ID) []string {
	out := make([]string, len(tenants))
	for i, id := range tenants {
		out[i] = event{call: call, tenant: id, at: t0.Add(d)}.String()
	}
	return out
}

// TestNewRunnerRequiresFields checks that NewRunner names every missing field
// and an interval that is not positive.
func TestNewRunnerRequiresFields(t *testing.T) {
	_, err := check.NewRunner(check.RunnerConfig{})
	for _, name := range []string{"Check", "Alive", "Tenants", "Clock", "Interval"} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("NewRunner of an empty config: %v, want an error naming %s", err, name)
		}
	}
	r := newLoopRig(t, clocktest.New(t0))
	_, err = check.NewRunner(check.RunnerConfig{
		Check: r.check, Alive: r.alive, Tenants: r.roster, Clock: r.clock, Interval: -time.Minute,
	})
	if err == nil || !strings.Contains(err.Error(), "Interval") {
		t.Errorf("NewRunner with a negative interval: %v, want an error naming Interval", err)
	}
}

// TestAliveLoopRecordsGap checks that the alive loop records each tenant at
// start and every interval, storing any gap at start and, while running, only
// a gap longer than three intervals as a service-down period, and that a
// failed first record keeps the tenant at startup.
func TestAliveLoopRecordsGap(t *testing.T) {
	r := newLoopRig(t, clocktest.New(t0),
		tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive},
		tenant.Tenant{ID: "tenant-b", Status: tenant.StatusActive},
	)
	r.alive.last["tenant-a"] = t0.Add(-2 * time.Minute)
	r.alive.last["tenant-b"] = t0.Add(-100 * time.Minute)
	r.alive.refuse["tenant-b"] = true
	r.start(func(c *check.RunnerConfig) { c.Check = func(context.Context) error { return nil } })

	for _, step := range []struct {
		advance time.Duration
		want    []string
	}{
		{0, []string{
			"alive tenant-a at 0s gap service-not-running -2m0s..0s",
			"refused alive tenant-b at 0s gap service-not-running -1h40m0s..0s",
		}},
		{interval, []string{
			"alive tenant-a at 5m0s",
			"alive tenant-b at 5m0s gap service-not-running -1h40m0s..5m0s",
		}},
		{3 * interval, []string{"alive tenant-a at 20m0s", "alive tenant-b at 20m0s"}},
		{3*interval + time.Minute, []string{
			"alive tenant-a at 36m0s gap service-not-running 20m0s..36m0s",
			"alive tenant-b at 36m0s gap service-not-running 20m0s..36m0s",
		}},
	} {
		got := texts(r.tick(step.advance, len(step.want)), "")
		equal(t, fmt.Sprintf("records after %v more", step.advance), got, step.want)
	}

	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls while stopping: %v", late)
	}
	equal(t, "log", r.logs.records(t), []string{rec(
		"level", "WARN", "msg", "reconcile runner: recording the service alive failed",
		"tenant_id", "tenant-b", "error", "failed",
	)})
}

// TestCheckLoopSchedule checks that the check loop first runs one interval
// after start and then every interval, checking every tenant that is not
// deleted in roster order with the tenant in its context, logging a failing
// tenant and going on, and ending a run that cannot list or enter a tenant.
func TestCheckLoopSchedule(t *testing.T) {
	deleted := t0.Add(-time.Hour)
	r := newLoopRig(t, clocktest.New(t0),
		tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive},
		tenant.Tenant{ID: "tenant-b", Status: tenant.StatusDeleted, DeletedAt: &deleted},
		tenant.Tenant{ID: "tenant-c", Status: tenant.StatusDisabled},
		tenant.Tenant{ID: "tenant-d", Status: tenant.StatusActive},
	)
	r.failCheck = "tenant-c"
	served := []tenant.ID{"tenant-a", "tenant-c", "tenant-d"}
	r.start(nil)

	got := r.next(3)
	equal(t, "checks at start", texts(got, "check"), nil)
	equal(t, "alive records at start", texts(got, "alive"), calls("alive", 0, served...))

	r.clock.Advance(interval - time.Nanosecond)
	got = r.tick(time.Nanosecond, 6)
	equal(t, "first checks", texts(got, "check"), calls("check", interval, served...))
	equal(t, "alive records then", texts(got, "alive"), calls("alive", interval, served...))

	r.roster.fail(true, "")
	got = r.tick(interval, 2)
	equal(t, "calls of a run that cannot list", texts(got, ""), []string{"refused list", "refused list"})

	r.roster.fail(false, "tenant-c")
	got = r.tick(interval, 4)
	equal(t, "checks of a run that cannot enter tenant-c", texts(got, "check"), calls("check", 3*interval, "tenant-a"))
	equal(t, "refusals then", texts(got, "refused"), []string{"refused enter tenant-c", "refused enter tenant-c"})

	r.roster.fail(false, "")
	got = r.tick(interval, 6)
	equal(t, "checks after the failed runs", texts(got, "check"), calls("check", 4*interval, served...))

	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls while stopping: %v", late)
	}
	checkFailed := rec("level", "WARN", "msg", "reconcile runner: checking a tenant failed",
		"tenant_id", "tenant-c", "error", "failed")
	runFailed := func(loop, err string) string {
		return rec("level", "WARN", "msg", "loop: a run failed", "loop", loop, "error", err)
	}
	want := []string{
		checkFailed, checkFailed,
		runFailed("reconcile-alive", "reconcile runner: listing the tenants: failed"),
		runFailed("reconcile-check", "reconcile runner: listing the tenants: failed"),
		runFailed("reconcile-alive", "reconcile runner: entering tenant tenant-c: failed"),
		runFailed("reconcile-check", "reconcile runner: entering tenant tenant-c: failed"),
	}
	slices.Sort(want)
	equal(t, "log", r.logs.records(t), want)
}

// TestRunnerLogsNoErrorText checks that a failed check or alive record of a
// tenant is logged with the class of its error, never with the error's text.
func TestRunnerLogsNoErrorText(t *testing.T) {
	r := newLoopRig(t, clocktest.New(t0),
		tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive},
		tenant.Tenant{ID: "tenant-b", Status: tenant.StatusActive},
	)
	r.failCheck = "tenant-a"
	r.refusal = fmt.Errorf("reconcile check: collecting the snapshot: open %s/db: disk I/O error", hostPath)
	r.alive.refuse["tenant-a"] = true
	r.alive.refusal = fmt.Errorf("%w: the alive instant of %s is zero", store.ErrInvalidCheck, hostPath)
	r.start(nil)

	r.next(2)
	r.tick(interval, 4)
	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls while stopping: %v", late)
	}
	if r.logs.has(hostPath) {
		t.Errorf("the log carries the error text %q", hostPath)
	}
	want := []string{
		rec("level", "WARN", "msg", "reconcile runner: checking a tenant failed", "tenant_id", "tenant-a", "error", "failed"),
		rec("level", "WARN", "msg", "reconcile runner: recording the service alive failed",
			"tenant_id", "tenant-a", "error", "invalid check"),
	}
	slices.Sort(want)
	equal(t, "log", r.logs.records(t), want)
}

// TestRunnerReturnsNoTenantsErrorText checks that a run that cannot list or
// enter the tenants ends with fixed text and the class of the error, so that
// no log record, the loop's record of the failed run included, carries the
// text of the tenants' error.
func TestRunnerReturnsNoTenantsErrorText(t *testing.T) {
	r := newLoopRig(t, clocktest.New(t0), tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive})
	r.roster.refusal = fmt.Errorf("open %s/roster.db: %w", hostPath, tenant.ErrInvalidTenant)
	r.roster.fail(true, "")
	r.start(nil)

	equal(t, "calls at start", texts(r.next(1), ""), []string{"refused list"})
	r.roster.fail(false, "tenant-a")
	equal(t, "calls of a run that cannot enter", texts(r.tick(interval, 2), ""),
		[]string{"refused enter tenant-a", "refused enter tenant-a"})
	r.roster.fail(false, "")
	r.tick(interval, 2)
	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls while stopping: %v", late)
	}
	if r.logs.has(hostPath) {
		t.Errorf("the log carries the error text %q", hostPath)
	}
	runFailed := func(loop, err string) string {
		return rec("level", "WARN", "msg", "loop: a run failed", "loop", loop, "error", err)
	}
	want := []string{
		runFailed("reconcile-alive", "reconcile runner: listing the tenants: invalid tenant"),
		runFailed("reconcile-alive", "reconcile runner: entering tenant tenant-a: invalid tenant"),
		runFailed("reconcile-check", "reconcile runner: entering tenant tenant-a: invalid tenant"),
	}
	slices.Sort(want)
	equal(t, "log", r.logs.records(t), want)
}

// round orders the calls of one interleaving round: when its channels are
// set, the alive loop reads, then the whole check runs, then the alive loop
// records.
type round struct{ read, checked chan struct{} }

// aliveStore is the real store with each alive record reported on events,
// ordered by the round in progress.
type aliveStore struct {
	*store.Store
	events chan<- event
	round  *round
}

func (s aliveStore) LastAlive(ctx context.Context, tx *gorm.DB) (time.Time, error) {
	at, err := s.Store.LastAlive(ctx, tx)
	if s.round.read != nil {
		close(s.round.read)
	}
	return at, err
}

func (s aliveStore) RecordAlive(ctx context.Context, at time.Time, gap *reconcile.Period) error {
	if s.round.checked != nil {
		<-s.round.checked
	}
	err := s.Store.RecordAlive(ctx, at, gap)
	id, _ := tenant.FromContext(ctx)
	s.events <- event{call: "alive", tenant: id, at: at, gap: gap, err: err}
	return err
}

// TestAliveAndCheckInterleave checks, on the real store, that alive records
// and checks of one tenant running side by side, and an alive record whose
// read and write enclose a whole check, all succeed and advance both the alive
// instant and the check time.
func TestAliveAndCheckInterleave(t *testing.T) {
	c := newRig(t)
	r := newLoopRig(t, c.clock, tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive})
	var cur round
	r.start(func(rc *check.RunnerConfig) {
		rc.Alive = aliveStore{Store: c.store.Store, events: r.events, round: &cur}
		rc.Check = func(ctx context.Context) error {
			if cur.read != nil {
				<-cur.read
			}
			err := c.checker.Check(ctx)
			if cur.checked != nil {
				close(cur.checked)
			}
			id, _ := tenant.FromContext(ctx)
			r.events <- event{call: "check", tenant: id, at: r.clock.Now(), err: err}
			return err
		}
	})
	if got := r.next(1); got[0].err != nil {
		t.Fatalf("alive record at start: %v", got[0].err)
	}

	for i := 1; i <= 30; i++ {
		cur = round{}
		if i%2 == 1 {
			cur = round{read: make(chan struct{}), checked: make(chan struct{})}
		}
		for _, e := range r.tick(interval, 2) {
			if e.err != nil {
				t.Fatalf("round %d: %s: %v", i, e, e.err)
			}
		}
		want := t0.Add(time.Duration(i) * interval)
		alive, err := c.store.LastAlive(c.ctx, nil)
		if err != nil {
			t.Fatalf("LastAlive: %v", err)
		}
		current, err := c.store.Current(c.ctx, nil)
		if err != nil {
			t.Fatalf("Current: %v", err)
		}
		if !alive.Equal(want) || !current.CheckedAt.Equal(want) {
			t.Fatalf("round %d: alive %v, checked %v, want both %v", i, alive, current.CheckedAt, want)
		}
	}

	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls while stopping: %v", late)
	}
	equal(t, "log", r.logs.records(t), nil)
}

// TestRunnerStop checks that Stop cancels and waits for a check in progress
// and for both loops to end, checks no further tenant and leaves no run
// scheduled.
func TestRunnerStop(t *testing.T) {
	r := newLoopRig(t, clocktest.New(t0),
		tenant.Tenant{ID: "tenant-a", Status: tenant.StatusActive},
		tenant.Tenant{ID: "tenant-b", Status: tenant.StatusActive},
	)
	release := make(chan struct{})
	var returned atomic.Bool
	var checkErr error
	r.start(func(c *check.RunnerConfig) {
		c.Check = func(ctx context.Context) error {
			id, _ := tenant.FromContext(ctx)
			r.events <- event{call: "check", tenant: id, at: r.clock.Now()}
			<-release
			checkErr = ctx.Err()
			returned.Store(true)
			return checkErr
		}
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	r.next(2)
	got := r.tick(interval, 3)
	equal(t, "check in progress", texts(got, "check"), calls("check", interval, "tenant-a"))

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.runner.Stop(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop with an ended context during a check: %v, want context.Canceled", err)
	}
	if returned.Load() {
		t.Fatal("the check returned before it was released")
	}

	close(release)
	if late := r.stop(); len(late) > 0 {
		t.Errorf("calls after Stop: %v", late)
	}
	if !returned.Load() {
		t.Fatal("Stop returned before the check in progress")
	}
	if !errors.Is(checkErr, context.Canceled) {
		t.Errorf("context of the check in progress: %v, want canceled", checkErr)
	}
	r.clock.Advance(10 * interval)
	if n := r.clock.Waiters(); n != 0 {
		t.Errorf("%d timers armed after Stop, want none", n)
	}
	equal(t, "log", r.logs.records(t), nil)
}
