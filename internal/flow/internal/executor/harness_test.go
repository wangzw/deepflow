package executor_test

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
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	rigTenant   tenant.ID     = "tenant-one"
	rigProject  ids.ProjectID = "00000000-0000-4000-8000-000000000e01"
	rigRetryMin               = time.Second
	rigRetryMax               = time.Minute
	rigRetries                = 5
)

// rig is an executor over the real store on a fresh database, reached
// through a storefake.Failing, with a manual clock, scripted handlers and
// recording doubles. A rig whose executor starts is built inside a synctest
// bubble.
type rig struct {
	t        *testing.T
	store    *store.Store
	repo     *storefake.Failing
	clock    *clocktest.Manual
	lines    *rigLines
	loader   *rigLoader
	ledger   *porttest.Ledger
	roster   *rigRoster
	logs     *rigLogs
	handlers core.Handlers
	ctx      context.Context
	exec     *executor.Executor
}

// newRig returns a rig over a database of one connection: concurrent
// transactions then wait for the connection, which a synctest bubble counts
// as blocked, not in SQLite's busy handler, whose sleep it does not.
func newRig(t *testing.T, adjust ...func(*executor.Config)) *rig {
	t.Helper()
	db := storetest.Open(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	pool.SetMaxOpenConns(1)
	s, err := store.New(store.Config{DB: db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r := &rig{
		t: t, store: s, repo: storefake.NewFailing(s),
		clock:  clocktest.New(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)),
		lines:  &rigLines{store: s},
		loader: &rigLoader{}, ledger: &porttest.Ledger{}, logs: &rigLogs{},
		roster: &rigRoster{t: t, tenants: []tenant.Tenant{{ID: rigTenant}}},
		ctx:    tenanttest.Enter(t, context.Background(), rigTenant),
	}
	c := executor.Config{
		Repo: r.repo, Handlers: &r.handlers, Lines: r.lines, Snapshots: r.loader, Ledger: r.ledger, Tenants: r.roster,
		Clock: r.clock, RetryMin: rigRetryMin, RetryMax: rigRetryMax, DefaultActionRetries: rigRetries,
	}
	for _, f := range adjust {
		f(&c)
	}
	if r.exec, err = executor.New(c); err != nil {
		t.Fatalf("executor.New: %v", err)
	}
	return r
}

// handler registers and returns a scripted handler of kind.
func (r *rig) handler(kind core.ActionKind) *rigHandler {
	r.t.Helper()
	h := &rigHandler{kind: kind}
	if err := r.handlers.Add(h); err != nil {
		r.t.Fatalf("adding the handler of %s: %v", kind, err)
	}
	return h
}

// start starts the executor with a logger writing to r.logs, lets it run as
// far as it can and stops it at cleanup.
func (r *rig) start() {
	r.t.Helper()
	r.exec.Start(log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(r.logs, nil))))
	r.t.Cleanup(func() {
		if err := r.exec.Stop(context.Background()); err != nil {
			r.t.Errorf("Stop: %v", err)
		}
	})
	synctest.Wait()
}

// record records actions through the executor at the clock's time, in the
// tenant of ctx.
func (r *rig) record(ctx context.Context, actions ...core.Action) {
	r.t.Helper()
	err := r.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Record(ctx, tx, actions, r.clock.Now())
	})
	if err != nil {
		r.t.Fatalf("Record: %v", err)
	}
}

// put changes the stored record of key with edit.
func (r *rig) put(key ids.IdempotencyKey, edit func(*store.Action)) {
	r.t.Helper()
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		a, err := r.store.Action(ctx, tx, key)
		if err != nil {
			return err
		}
		edit(&a)
		_, err = r.store.PutAction(ctx, tx, a)
		return err
	})
	if err != nil {
		r.t.Fatalf("changing the record of %s: %v", key, err)
	}
}

func (r *rig) get(key ids.IdempotencyKey) store.Action {
	r.t.Helper()
	a, err := r.store.Action(r.ctx, nil, key)
	if err != nil {
		r.t.Fatalf("reading the record of %s: %v", key, err)
	}
	return a
}

// results returns the action-result inputs of rigProject, each as
// "<identity> <status> <detail>".
func (r *rig) results() []string {
	r.t.Helper()
	ins, err := r.store.Inputs(r.ctx, nil, rigProject, 0, 100)
	if err != nil {
		r.t.Fatalf("Inputs: %v", err)
	}
	var got []string
	for _, in := range ins {
		var p core.ActionResultInput
		if err := json.Unmarshal(in.Payload, &p); err != nil || in.Kind != string(core.InputActionResult) {
			r.t.Fatalf("input %d: kind %s, payload %s: %v", in.Seq, in.Kind, in.Payload, err)
		}
		got = append(got, strings.TrimSpace(fmt.Sprintf("%s %s %s", in.Identity, p.Outcome.Status, p.Outcome.Detail)))
	}
	return got
}

func (r *rig) wantResults(want ...string) {
	r.t.Helper()
	if got := r.results(); !slices.Equal(got, want) {
		r.t.Errorf("action results:\n got %q\nwant %q", got, want)
	}
}

// at sets the clock to the stored NextTryAt of key and lets the executor run.
func (r *rig) at(key ids.IdempotencyKey) {
	r.t.Helper()
	next := r.get(key).NextTryAt
	if next == nil {
		r.t.Fatalf("record of %s has no NextTryAt", key)
	}
	r.clock.Set(*next)
	synctest.Wait()
}

// rigAction is an action of kind on rigProject about the object id, keyed by
// the kind and id.
func rigAction(kind core.ActionKind, id string) core.Action {
	return core.Action{
		Kind: kind, Project: rigProject, Object: core.ObjectRef{Kind: kind.Props().Object, ID: id},
		Key: ids.IdempotencyKey(string(kind) + "/" + id),
	}
}

// rigHandler is a scripted handler. Execute returns the next of outcomes,
// the last one repeating and done when there is none; with gate set it waits
// for the outcome on gate instead, or returns done once ctx ends. Recheck
// returns !notDue and recheckErr.
type rigHandler struct {
	kind core.ActionKind

	mu         sync.Mutex
	outcomes   []core.ActionOutcome
	err        error
	panics     bool
	notDue     bool
	recheckErr error
	gate       chan core.ActionOutcome
	calls      []rigCall
	rechecks   []ids.IdempotencyKey
}

// rigCall is one call of Execute: the tenant of its ctx, the action's key
// and the execution's key, resend mark and attempt.
type rigCall struct {
	tenant  tenant.ID
	key     ids.IdempotencyKey
	execKey string
	resend  bool
	attempt int
}

func (h *rigHandler) Kind() core.ActionKind { return h.kind }

func (h *rigHandler) Recheck(_ *core.Snapshot, a core.Action) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rechecks = append(h.rechecks, a.Key)
	return !h.notDue, h.recheckErr
}

func (h *rigHandler) Execute(ctx context.Context, a core.Action, ex core.Execution) (core.ActionOutcome, error) {
	id, _ := tenant.FromContext(ctx)
	h.mu.Lock()
	h.calls = append(h.calls, rigCall{tenant: id, key: a.Key, execKey: ex.Key, resend: ex.Resend, attempt: ex.Attempt})
	o := core.ActionOutcome{Status: core.StatusDone}
	if len(h.outcomes) > 0 {
		o = h.outcomes[0]
		if len(h.outcomes) > 1 {
			h.outcomes = h.outcomes[1:]
		}
	}
	gate, err, panics := h.gate, h.err, h.panics
	h.mu.Unlock()
	if panics {
		panic("handler broke at /home/someone/secret")
	}
	if gate != nil {
		select {
		case o = <-gate:
		case <-ctx.Done():
			return core.ActionOutcome{Status: core.StatusDone}, nil
		}
	}
	return o, err
}

func (h *rigHandler) called() []rigCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

func (h *rigHandler) keys() []ids.IdempotencyKey {
	var keys []ids.IdempotencyKey
	for _, c := range h.called() {
		keys = append(keys, c.key)
	}
	return keys
}

func (h *rigHandler) rechecked() []ids.IdempotencyKey {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.rechecks)
}

// rigLines records each wake as "<tenant> <project> <inputs>", inputs being
// the number of the project's inputs committed when the wake came.
type rigLines struct {
	store *store.Store
	mu    sync.Mutex
	wakes []string
}

func (l *rigLines) Wake(ctx context.Context, project ids.ProjectID) {
	id, _ := tenant.FromContext(ctx)
	ins, err := l.store.Inputs(ctx, nil, project, 0, 100)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.wakes = append(l.wakes, fmt.Sprintf("%s %s %d %v", id, project, len(ins), err))
}

func (l *rigLines) got() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.wakes)
}

// rigWake is the wake rigLines records for project of rigTenant with inputs
// committed.
func rigWake(inputs int) string { return fmt.Sprintf("%s %s %d <nil>", rigTenant, rigProject, inputs) }

// rigLoader returns a coretest snapshot and records the key of each action
// it is asked for; asked outside a transaction, it fails.
type rigLoader struct {
	mu    sync.Mutex
	loads []ids.IdempotencyKey
}

func (l *rigLoader) RecheckSnapshot(_ context.Context, tx *gorm.DB, a core.Action) (*core.Snapshot, error) {
	if tx == nil {
		return nil, errors.New("snapshot asked for outside a transaction")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.loads = append(l.loads, a.Key)
	return coretest.NewSnapshot(a.Project, time.Time{}), nil
}

func (l *rigLoader) loaded() []ids.IdempotencyKey {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.loads)
}

// rigRoster lists tenants and enters each with tenanttest.
type rigRoster struct {
	t       *testing.T
	tenants []tenant.Tenant
}

func (r *rigRoster) List(context.Context) ([]tenant.Tenant, error) {
	return slices.Clone(r.tenants), nil
}

func (r *rigRoster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// rigLogs collects JSON log records; it is safe for concurrent use.
type rigLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *rigLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *rigLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// records returns the records whose message is msg.
func (l *rigLogs) records(t *testing.T, msg string) []map[string]any {
	t.Helper()
	var got []map[string]any
	for line := range strings.Lines(l.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log record %q: %v", line, err)
		}
		if rec["msg"] == msg {
			got = append(got, rec)
		}
	}
	return got
}
