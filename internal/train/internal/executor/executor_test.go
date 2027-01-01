package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

// bound limits every wait for the executor's goroutines.
const bound = 10 * time.Second

const otherProject ids.ProjectID = "2b6f4d1c-8e3a-4f5b-9c7d-1a2e3f4b5c6d"

// roster lists tenants and enters them, keeping which, or fails to enter with refuse when it is set; any other
// method panics on the nil Catalog.
type roster struct {
	tenant.Catalog
	t       *testing.T
	tenants []tenant.Tenant
	mu      sync.Mutex
	entered []tenant.ID
	refuse  error
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return slices.Clone(r.tenants), nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.refuse != nil {
		return nil, r.refuse
	}
	r.entered = append(r.entered, id)
	return tenanttest.Enter(r.t, ctx, id), nil
}

// syncLine runs the deliveries of a memLine one at a time and fails the next ones with the errors in fail.
type syncLine struct {
	mu   sync.Mutex
	mem  *memLine
	fail []error
}

func (l *syncLine) Deliver(ctx context.Context, project ids.ProjectID, target string, in core.Input,
	finish func(ctx context.Context, tx *gorm.DB) error,
) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.fail) > 0 {
		err := l.fail[0]
		l.fail = l.fail[1:]
		return err
	}
	return l.mem.Deliver(ctx, project, target, in, finish)
}

func (*syncLine) Wake(context.Context, ids.ProjectID) {}

// call is a try a handler of the tests ran, with the tenant of its context.
type call struct {
	store.ActionRecord
	tenant tenant.ID
}

// runEnv is an executor made by New on a fresh database, with a manual clock, a roster of tenant-one and a line.
type runEnv struct {
	*testEnv
	clk    *clocktest.Manual
	roster *roster
	ln     *syncLine
	scans  chan struct{}
	calls  chan call
}

func newRunEnv(t *testing.T) *runEnv {
	t.Helper()
	env := &runEnv{
		testEnv: newTestEnv(t), clk: clocktest.New(testStart), scans: make(chan struct{}, 1), calls: make(chan call, 64),
	}
	env.roster = &roster{t: t, tenants: []tenant.Tenant{{ID: "tenant-one"}}}
	env.exec = env.newExecutor(t, env.repo)
	env.ln = &syncLine{mem: env.line(t)}
	return env
}

func (env *runEnv) config(repo store.Repository) Config {
	return Config{Repo: repo, Exec: &porttest.Exec{}, External: &porttest.External{}, Clock: env.clk, Tenants: env.roster}
}

func (env *runEnv) newExecutor(t *testing.T, repo store.Repository) *Executor {
	t.Helper()
	e, err := New(env.config(repo))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	e.afterScan = func() {
		select {
		case env.scans <- struct{}{}:
		default:
		}
	}
	return e
}

// handle returns a handler that reports each try to env.calls, lets the project's next try start and ends as end
// says.
func (env *runEnv) handle(end func(ctx context.Context, r store.ActionRecord) result) handler {
	return func(ctx context.Context, r store.ActionRecord, started func()) result {
		id, _ := tenant.FromContext(ctx)
		env.calls <- call{ActionRecord: r, tenant: id}
		started()
		return end(ctx, r)
	}
}

func done(context.Context, store.ActionRecord) result { return result{} }

func (env *runEnv) start(t *testing.T, e *Executor) {
	t.Helper()
	if err := e.Start(env.ctx, env.ln); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(env.ctx), bound)
		defer cancel()
		if err := e.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
}

// waitIdle waits until no runner of e has a scan asked for or running, a try running or its timer due.
func (env *runEnv) waitIdle(t *testing.T, e *Executor) {
	t.Helper()
	for !idle(e) {
		select {
		case <-env.scans:
		case <-time.After(bound):
			t.Fatal("the executor did not become idle")
		}
	}
}

// waitQuiescent waits until the loop of every runner of e has handled its last run, including the record of a run
// that failed, which the loop writes before it ends the run. It yields instead of sleeping and gives up only after
// bound.
func (env *runEnv) waitQuiescent(t *testing.T, e *Executor) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for !quiescent(e) {
		if time.Now().After(deadline) {
			t.Fatal("the loops of the executor did not become quiescent")
		}
		runtime.Gosched()
	}
}

func quiescent(e *Executor) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, rn := range e.runners {
		if !rn.loop.Quiescent() {
			return false
		}
	}
	return true
}

func idle(e *Executor) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clock.Now()
	for _, rn := range e.runners {
		if rn.pending || rn.scanning || len(rn.running) > 0 || !rn.deadline.IsZero() && !rn.deadline.After(now) {
			return false
		}
	}
	return true
}

func (env *runEnv) called(t *testing.T) call {
	t.Helper()
	select {
	case c := <-env.calls:
		return c
	case <-time.After(bound):
		t.Fatal("no action was tried")
		return call{}
	}
}

func (env *runEnv) noCall(t *testing.T) {
	t.Helper()
	select {
	case c := <-env.calls:
		t.Errorf("action %q tried unexpectedly", c.Key)
	default:
	}
}

// add records a in the tenant of ctx, by default of testProject, created at testStart; its target is main and its
// payload empty.
func (env *runEnv) add(t *testing.T, ctx context.Context, a store.ActionRecord) {
	t.Helper()
	if a.Project == "" {
		a.Project = testProject
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = testStart
	}
	a.Target, a.Payload = "main", json.RawMessage(`{}`)
	err := env.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		unfinished := a
		unfinished.FinishedAt = time.Time{}
		if _, _, err := env.repo.AddAction(ctx, tx, unfinished); err != nil {
			return err
		}
		_, err := env.repo.UpdateAction(ctx, tx, a)
		return err
	})
	if err != nil {
		t.Fatalf("add action %q: %v", a.Key, err)
	}
}

func (env *runEnv) deliver(t *testing.T, in core.Input) {
	t.Helper()
	if err := env.ln.Deliver(env.ctx, testProject, "main", in, nil); err != nil {
		t.Fatalf("deliver %T: %v", in, err)
	}
}

func (env *runEnv) keys(t *testing.T, project ids.ProjectID) []string {
	t.Helper()
	got, err := env.repo.Actions(env.ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("read the action records of %s: %v", project, err)
	}
	return keysOf(got)
}

func sameTimes(a, b []time.Time) bool {
	return slices.EqualFunc(a, b, time.Time.Equal)
}

// TestExecutorRunsDueActions checks that New and Start refuse a missing dependency, and that the started executor
// tries due action records oldest Seq first, each once at a time, tries a record a committed decision adds, leaves
// a record whose kind has no handler, and tries a later record when its timer fires instead of polling for it.
func TestExecutorRunsDueActions(t *testing.T) {
	env := newRunEnv(t)
	for _, field := range []string{"Repo", "Exec", "External", "Clock", "Tenants"} {
		c := env.config(env.repo)
		reflect.ValueOf(&c).Elem().FieldByName(field).SetZero()
		if _, err := New(c); err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("New without %s: %v, want an error naming it", field, err)
		}
	}
	if err := env.exec.Start(env.ctx, nil); err == nil {
		t.Error("Start without a line succeeded")
	}

	gate := make(chan struct{})
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionStartCheck: env.handle(func(context.Context, store.ActionRecord) result { <-gate; return result{} }),
		train.ActionFetch:      env.handle(done),
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "a", Kind: train.ActionStartCheck})
	env.add(t, env.ctx, store.ActionRecord{Key: "b", Kind: train.ActionStartCheck})
	env.add(t, env.ctx, store.ActionRecord{Key: "later", Kind: train.ActionStartCheck, NextTryAt: testStart.Add(time.Minute)})
	env.add(t, env.ctx, store.ActionRecord{Key: "unhandled", Kind: train.ActionCancelCheck})
	env.start(t, env.exec)
	if got := []ids.IdempotencyKey{env.called(t).Key, env.called(t).Key}; !slices.Equal(got, []ids.IdempotencyKey{"a", "b"}) {
		t.Errorf("first tries %q, want a, then b", got)
	}
	env.deliver(t, submit())
	if c := env.called(t); c.Key != "fetch/4/7" {
		t.Errorf("tried %q after the submit committed, want its fetch", c.Key)
	}
	close(gate)
	env.waitIdle(t, env.exec)
	env.noCall(t)
	for key, tries := range map[ids.IdempotencyKey]int{"a": 1, "b": 1, "fetch/4/7": 1, "later": 0, "unhandled": 0} {
		if r := env.record(t, key); r.FinishedAt.IsZero() != (tries == 0) || r.Attempts != tries {
			t.Errorf("record %q: finished %v, %d attempts; want %d tries, each finishing it", key, r.FinishedAt, r.Attempts, tries)
		}
	}
	if got, want := env.clk.Deadlines(), []time.Time{testStart.Add(time.Minute)}; !sameTimes(got, want) {
		t.Errorf("timers %v, want one when the later record comes due %v", got, want)
	}

	env.clk.Advance(time.Minute - time.Second)
	env.waitIdle(t, env.exec)
	env.noCall(t)
	env.clk.Advance(time.Second)
	if c := env.called(t); c.Key != "later" {
		t.Errorf("tried %q when the later record came due", c.Key)
	}
	env.waitIdle(t, env.exec)
	if got, want := env.clk.Deadlines(), []time.Time{testStart.Add(time.Hour)}; !sameTimes(got, want) {
		t.Errorf("timers after the later record %v, want one for the next pruning %v", got, want)
	}
}

// TestDeliveryFinishesActionAtomically checks that a try's input reaches the line with the function that finishes
// its record, so that a delivery the line refuses, or whose transaction fails after finishing the record, leaves the
// record unfinished and tried again after the growing delay, and a delivery that commits finishes it.
func TestDeliveryFinishesActionAtomically(t *testing.T) {
	env := newRunEnv(t)
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionFetch: env.handle(func(context.Context, store.ActionRecord) result {
			return result{input: core.FetchDone{Key: "fetch/4/7", Tip: "c0"}, outcome: outcome{result: json.RawMessage(`{"tip":"c0"}`)}}
		}),
	}
	env.deliver(t, submit())
	env.ln.fail = []error{errBoom}
	env.start(t, env.exec)
	for i, wait := range []time.Duration{5 * time.Second, 10 * time.Second} {
		env.called(t)
		env.waitIdle(t, env.exec)
		fetch := env.record(t, "fetch/4/7")
		next := env.clk.Now().Add(wait)
		if !fetch.FinishedAt.IsZero() || fetch.Attempts != i+1 || !fetch.NextTryAt.Equal(next) || fetch.BlockedClass != train.BlockedOther ||
			fetch.LastError == "" || strings.Contains(fetch.LastError, errBoom.Error()) {
			t.Errorf("fetch after failed delivery %d: %+v; want it unfinished, tried again at %v, with a classified error", i+1, fetch, next)
		}
		if slices.Contains(env.keys(t, testProject), "replay/4/7") {
			t.Errorf("failed delivery %d recorded the replay", i+1)
		}
		if i == 0 {
			env.repo.FailNext("AddAction", errBoom, 1)
		}
		env.clk.Advance(wait)
	}
	env.called(t)
	env.waitIdle(t, env.exec)
	fetch := env.record(t, "fetch/4/7")
	if fetch.FinishedAt.IsZero() || fetch.Attempts != 3 || string(fetch.Result) != `{"tip":"c0"}` || fetch.BlockedClass != "" ||
		!fetch.FirstFailedAt.IsZero() || !fetch.NextTryAt.IsZero() {
		t.Errorf("fetch after the delivery committed: %+v; want it finished with its result and no failure", fetch)
	}
	if replay := env.record(t, "replay/4/7"); !replay.FinishedAt.IsZero() {
		t.Errorf("replay recorded by the delivery: %+v, want it unfinished", replay)
	}
}

// TestInternalRetryBackoff checks that a try failing without an input for the core keeps its record unfinished,
// written in the executor's own transaction and tried again after 5 s, doubling, with its first failure time and
// class kept until a try succeeds; that a handler's panic counts as such a failure; and that a try whose failure
// cannot be written is held back for the delay it would have had.
func TestInternalRetryBackoff(t *testing.T) {
	env := newRunEnv(t)
	unreachable := classify(port.ErrUnreachable)
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionStartCheck: env.handle(func(_ context.Context, r store.ActionRecord) result {
			if r.Attempts < 3 {
				return result{outcome: outcome{failure: &unreachable}}
			}
			return result{}
		}),
		train.ActionCancelCheck: env.handle(func(_ context.Context, r store.ActionRecord) result {
			if r.Attempts == 0 {
				panic("handler defect")
			}
			return result{}
		}),
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "poll", Kind: train.ActionStartCheck})
	env.start(t, env.exec)
	for i, wait := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second} {
		env.called(t)
		env.waitIdle(t, env.exec)
		next := env.clk.Now().Add(wait)
		if r := env.record(t, "poll"); !r.FinishedAt.IsZero() || r.Attempts != i+1 || !r.FirstFailedAt.Equal(testStart) ||
			!r.NextTryAt.Equal(next) || r.BlockedClass != train.BlockedPlatformUnreadable || r.LastError != unreachable.lastError {
			t.Errorf("poll after failed try %d: %+v; want it unfinished, failing since %v, tried again at %v", i+1, r, testStart, next)
		}
		env.clk.Advance(wait)
	}
	env.called(t)
	env.waitIdle(t, env.exec)
	if r := env.record(t, "poll"); r.FinishedAt.IsZero() || r.Attempts != 4 || !r.FirstFailedAt.IsZero() || r.BlockedClass != "" {
		t.Errorf("poll after a try succeeded: %+v; want it finished, its failures cleared", r)
	}

	env.add(t, env.ctx, store.ActionRecord{Key: "defect", Kind: train.ActionCancelCheck})
	env.exec.wakeProject(env.ctx, testProject)
	env.called(t)
	env.waitIdle(t, env.exec)
	if r := env.record(t, "defect"); !r.FinishedAt.IsZero() || r.Attempts != 1 || r.BlockedClass != train.BlockedOther ||
		!r.NextTryAt.Equal(env.clk.Now().Add(5*time.Second)) {
		t.Errorf("record whose handler panicked: %+v; want it unfinished, tried again in 5 s", r)
	}
	if logs := env.logs.String(); !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, `"key":"defect"`) {
		t.Errorf("log after a handler panicked: %s; want an error naming the record", logs)
	}
	env.clk.Advance(5 * time.Second)
	env.called(t)
	env.waitIdle(t, env.exec)

	env.add(t, env.ctx, store.ActionRecord{Key: "unwritten", Kind: train.ActionStartCheck})
	env.repo.FailNext("UpdateAction", errBoom, 1)
	env.exec.wakeProject(env.ctx, testProject)
	env.called(t)
	env.waitIdle(t, env.exec)
	if r := env.record(t, "unwritten"); r.Attempts != 0 || !r.NextTryAt.IsZero() {
		t.Errorf("record whose failed try was not written: %+v; want it as recorded", r)
	}
	env.noCall(t)
	held := env.clk.Now().Add(5 * time.Second)
	if got := env.clk.Deadlines(); !slices.ContainsFunc(got, held.Equal) {
		t.Errorf("timers %v, want one at %v for the record held back", got, held)
	}
	env.clk.Advance(5 * time.Second)
	if c := env.called(t); c.Key != "unwritten" {
		t.Errorf("tried %q when the hold ended, want the record held back", c.Key)
	}
	env.waitIdle(t, env.exec)
	if r := env.record(t, "unwritten"); r.Attempts != 1 || !r.NextTryAt.Equal(env.clk.Now().Add(5*time.Second)) {
		t.Errorf("record tried again after the hold: %+v; want its failure written", r)
	}
}

// TestClaimSkipsSettledSnapshot checks that a scan waiting for an earlier record's try to start does not try a
// record again from what it read before that record's failed try was written, so the record waits for its delay.
func TestClaimSkipsSettledSnapshot(t *testing.T) {
	env := newRunEnv(t)
	ended := make(chan ids.IdempotencyKey, 8)
	env.exec.afterTry = func(key ids.IdempotencyKey) { ended <- key }
	failR, startQ := make(chan struct{}), make(chan struct{})
	unreachable := classify(port.ErrUnreachable)
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionStartCheck: func(_ context.Context, r store.ActionRecord, started func()) result {
			env.calls <- call{ActionRecord: r}
			if r.Key == "q" {
				<-startQ
				return result{}
			}
			started()
			<-failR
			return result{outcome: outcome{failure: &unreachable}}
		},
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "q", Kind: train.ActionStartCheck, NextTryAt: testStart.Add(time.Minute)})
	env.add(t, env.ctx, store.ActionRecord{Key: "r", Kind: train.ActionStartCheck})
	env.start(t, env.exec)
	if c := env.called(t); c.Key != "r" {
		t.Fatalf("first try %q, want r", c.Key)
	}
	select {
	case <-env.scans:
	case <-time.After(bound):
		t.Fatal("the first scan did not end")
	}
	env.clk.Advance(time.Minute)
	if c := env.called(t); c.Key != "q" {
		t.Fatalf("try when q came due %q, want q", c.Key)
	}
	close(failR)
	for key := ids.IdempotencyKey(""); key != "r"; {
		select {
		case key = <-ended:
		case <-time.After(bound):
			t.Fatal("the try of r did not end")
		}
	}
	close(startQ)
	env.waitIdle(t, env.exec)
	tries := 1
	for len(env.calls) > 0 {
		if c := <-env.calls; c.Key == "r" {
			tries++
		}
	}
	r := env.record(t, "r")
	if tries != 1 || r.Attempts != 1 {
		t.Errorf("r tried %d times before its next try at %v, %d attempts; want 1 try and 1 attempt", tries, r.NextTryAt, r.Attempts)
	}
	env.clk.Advance(5 * time.Second)
	if c := env.called(t); c.Key != "r" {
		t.Errorf("tried %q when r came due, want r", c.Key)
	}
	env.waitIdle(t, env.exec)
	if r := env.record(t, "r"); r.Attempts != 2 {
		t.Errorf("r after its second try: %d attempts, want 2", r.Attempts)
	}
}

// TestLogsCarryNoLowerText checks that the executor's log records, and speed's record of a failed scan, carry the
// class of a store, line or tenant error and never its text.
func TestLogsCarryNoLowerText(t *testing.T) {
	env := newRunEnv(t)
	const marker = "/srv/deepflow/train.db"
	lower := fmt.Errorf("open %s: disk I/O error", marker)
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionFetch: env.handle(func(context.Context, store.ActionRecord) result {
			return result{input: core.FetchDone{Key: "fetch/4/7", Tip: "c0"}}
		}),
	}
	env.deliver(t, submit())
	env.ln.fail = []error{lower}
	env.repo.FailNext("UpdateAction", fmt.Errorf("%w: row in %s", store.ErrConflict, marker), 1)
	env.repo.FailNext("PruneActions", lower, 1)
	env.start(t, env.exec)
	env.called(t)
	env.waitIdle(t, env.exec)
	env.repo.FailNext("Actions", lower, 1)
	env.exec.wakeProject(env.ctx, testProject)
	env.waitIdle(t, env.exec)
	env.waitQuiescent(t, env.exec)
	env.roster.mu.Lock()
	env.roster.refuse = lower
	env.roster.mu.Unlock()
	env.exec.wakeProject(env.ctx, otherProject)
	ctx, cancel := context.WithTimeout(env.ctx, bound)
	defer cancel()
	if err := env.exec.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	logs := env.logs.String()
	if strings.Contains(logs, marker) {
		t.Errorf("log records hold the text of a lower error:\n%s", logs)
	}
	classes := map[string]string{}
	for line := range strings.Lines(logs) {
		var record struct {
			Msg, Error string
			Class      string `json:"error_class"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log record %q: %v", line, err)
		}
		classes[record.Msg] = record.Class + record.Error
	}
	for msg, class := range map[string]string{
		"finished action records not pruned":   "other",
		"action result not recorded":           "other",
		"failed try of an action not recorded": "conflict",
		"action records not run":               "other",
		"loop: a run failed":                   "executor: unfinished action records not read: other",
	} {
		if classes[msg] != class {
			t.Errorf("log record %q with class or error %q, want %q", msg, classes[msg], class)
		}
	}
}

// TestResumeAfterRestartOrder checks that a new executor on the same database enters every tenant of the roster
// that is not deleted, records the start sweep of each project with unfinished records before trying any, tries
// the unfinished records oldest Seq first in their tenant, each with its record as stored so a recorded command is
// followed, and renews the finished start sweep at the next start.
func TestResumeAfterRestartOrder(t *testing.T) {
	env := newRunEnv(t)
	two := tenanttest.Enter(t, env.ctx, "tenant-two")
	env.roster.tenants = []tenant.Tenant{{ID: "tenant-one"}, {ID: "tenant-two"}, {ID: "tenant-gone", Status: tenant.StatusDeleted}}
	env.add(t, env.ctx, store.ActionRecord{Key: "a", Kind: train.ActionStartCheck, CommandID: "cmd-1", Step: "following"})
	env.add(t, env.ctx, store.ActionRecord{Key: "b", Kind: train.ActionStartCheck})
	env.add(t, env.ctx, store.ActionRecord{Key: "ended", Kind: train.ActionStartCheck, FinishedAt: testStart})
	env.add(t, env.ctx, store.ActionRecord{Key: "waits", Kind: train.ActionFastForward})
	env.add(t, env.ctx, store.ActionRecord{Project: otherProject, Key: "o", Kind: train.ActionStartCheck, FinishedAt: testStart})
	env.add(t, two, store.ActionRecord{Key: "t2", Kind: train.ActionStartCheck})

	restarted, err := store.New(store.Config{DB: env.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	e := env.newExecutor(t, restarted)
	sweptFirst := false
	e.handlers = map[train.ActionKind]handler{
		train.ActionStartCheck: env.handle(func(ctx context.Context, r store.ActionRecord) result {
			if r.Key == "a" {
				got, err := restarted.Actions(ctx, nil, store.ActionFilter{Keys: []ids.IdempotencyKey{startSweepKey}})
				sweptFirst = err == nil && len(got) == 1
			}
			return result{}
		}),
		train.ActionSweepRefs: env.handle(done),
	}
	env.start(t, e)
	env.waitIdle(t, e)
	got := map[tenant.ID][]ids.IdempotencyKey{}
	for len(env.calls) > 0 {
		c := <-env.calls
		got[c.tenant] = append(got[c.tenant], c.Key)
		if c.Key == "a" && (c.CommandID != "cmd-1" || c.Step != "following") {
			t.Errorf("a tried with command %q at step %q, want the recorded cmd-1 and following", c.CommandID, c.Step)
		}
	}
	want := map[tenant.ID][]ids.IdempotencyKey{"tenant-one": {"a", "b", startSweepKey}, "tenant-two": {"t2", startSweepKey}}
	if !reflect.DeepEqual(got, want) || !sweptFirst {
		t.Errorf("tries after the restart %q, sweep recorded before the first %v; want %q and true", got, sweptFirst, want)
	}
	env.roster.mu.Lock()
	if slices.Contains(env.roster.entered, "tenant-gone") {
		t.Errorf("entered tenants %q, want no deleted one", env.roster.entered)
	}
	env.roster.mu.Unlock()
	if keys := env.keys(t, otherProject); !slices.Equal(keys, []string{"o"}) {
		t.Errorf("records of a project with no unfinished record after the restart %q, want no sweep", keys)
	}

	swept := env.record(t, startSweepKey)
	ctx, cancel := context.WithTimeout(env.ctx, bound)
	defer cancel()
	if err := e.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	next := env.newExecutor(t, restarted)
	env.start(t, next)
	env.waitIdle(t, next)
	if renewed := env.record(t, startSweepKey); renewed.Seq <= swept.Seq || !renewed.FinishedAt.IsZero() {
		t.Errorf("start sweep at the next start: %+v; want it renewed above Seq %d", renewed, swept.Seq)
	}
}

// TestPruneFinishedActions checks that the runner of every project deletes the project's action records finished
// more than seven days before, at its first scan and again an hour later, and never an unfinished one.
func TestPruneFinishedActions(t *testing.T) {
	env := newRunEnv(t)
	day := 24 * time.Hour
	for _, a := range []store.ActionRecord{
		{Key: "old", FinishedAt: testStart.Add(-8 * day)},
		{Key: "recent", FinishedAt: testStart.Add(-7*day + 30*time.Minute)},
		{Key: "open", CreatedAt: testStart.Add(-30 * day)},
		{Project: otherProject, Key: "other-old", FinishedAt: testStart.Add(-8 * day)},
		{Project: otherProject, Key: "other-recent", FinishedAt: testStart.Add(-day)},
	} {
		a.Kind = train.ActionStartCheck
		env.add(t, env.ctx, a)
	}
	env.start(t, env.exec)
	env.waitIdle(t, env.exec)
	if got := [][]string{env.keys(t, testProject), env.keys(t, otherProject)}; !reflect.DeepEqual(got,
		[][]string{{"recent", "open", string(startSweepKey)}, {"other-recent"}}) {
		t.Errorf("records after the first pruning %q; want those finished in the last seven days and the unfinished", got)
	}
	env.clk.Advance(time.Hour)
	env.waitIdle(t, env.exec)
	if got := [][]string{env.keys(t, testProject), env.keys(t, otherProject)}; !reflect.DeepEqual(got,
		[][]string{{"open", string(startSweepKey)}, {"other-recent"}}) {
		t.Errorf("records an hour later %q; want the one finished seven days before pruned", got)
	}
}

// TestStopWaitsForRunningActions checks that Stop cancels the running tries and waits for them, reporting a context
// that ends first, writes nothing for them so that their records stay unfinished, leaves no timer armed, and that the
// stopped executor neither starts again nor tries a record a later decision adds.
func TestStopWaitsForRunningActions(t *testing.T) {
	env := newRunEnv(t)
	gate := make(chan struct{})
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionStartCheck: env.handle(func(ctx context.Context, _ store.ActionRecord) result {
			<-ctx.Done()
			return result{input: core.FetchDone{Key: "fetch/4/7", Tip: "c0"}}
		}),
		train.ActionCancelCheck: env.handle(func(context.Context, store.ActionRecord) result { <-gate; return result{} }),
		train.ActionFetch:       env.handle(done),
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "a", Kind: train.ActionStartCheck})
	env.add(t, env.ctx, store.ActionRecord{Key: "b", Kind: train.ActionCancelCheck})
	env.start(t, env.exec)
	env.called(t)
	env.called(t)

	ended, cancelEnded := context.WithCancel(env.ctx)
	cancelEnded()
	if err := env.exec.Stop(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("Stop whose context ended while a try runs: %v, want context.Canceled", err)
	}
	close(gate)
	ctx, cancel := context.WithTimeout(env.ctx, bound)
	defer cancel()
	if err := env.exec.Stop(ctx); err != nil {
		t.Errorf("Stop after the tries ended: %v", err)
	}
	for _, key := range []ids.IdempotencyKey{"a", "b"} {
		if r := env.record(t, key); !r.FinishedAt.IsZero() || r.Attempts != 0 || r.BlockedClass != "" {
			t.Errorf("record %q after Stop: %+v; want it unfinished as recorded", key, r)
		}
	}
	if n := env.clk.Waiters(); n != 0 {
		t.Errorf("%d timers armed after Stop, want none", n)
	}
	if err := env.exec.Start(env.ctx, env.ln); err == nil {
		t.Error("Start after Stop succeeded")
	}
	env.deliver(t, submit())
	env.noCall(t)
	if fetch := env.record(t, "fetch/4/7"); !fetch.FinishedAt.IsZero() {
		t.Errorf("fetch recorded after Stop: %+v, want it untried", fetch)
	}
}
