package complete

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
	"github.com/wangzw/deepflow/internal/telemetry/telemetrytest"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"

	commandLimit = 64
	waitLimit    = 10 * time.Second
)

var t0 = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

var (
	_ Tenants                   = tenant.Catalog(nil)
	_ Tenants                   = (*fakeTenants)(nil)
	_ telemetry.RunRecords      = (*fakeRuns)(nil)
	_ telemetry.Transcripts     = (*fakeTranscripts)(nil)
	_ telemetry.UsageBackfiller = (*fakeUsage)(nil)
	_ queue.Flusher             = (*flusher)(nil)
	_ queue.Applier             = (*applier)(nil)
)

// callLog records the calls of the fakes that the order of completion's steps
// is checked on, oldest first.
type callLog struct {
	mu   sync.Mutex
	list []string
}

func (l *callLog) add(what string, run ids.RunID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.list = append(l.list, what+" "+string(run))
}

func (l *callLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.list)
}

// logRecorder writes log lines to the test's log and keeps them.
type logRecorder struct {
	t     *testing.T
	mu    sync.Mutex
	lines []string
}

func (l *logRecorder) Write(p []byte) (int, error) {
	line := strings.TrimSuffix(string(p), "\n")
	l.t.Log(line)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
	return len(p), nil
}

// matching returns the kept lines that contain substr.
func (l *logRecorder) matching(substr string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, line := range l.lines {
		if strings.Contains(line, substr) {
			out = append(out, line)
		}
	}
	return out
}

// errorLines returns the kept lines logged at Error level.
func (l *logRecorder) errorLines() []string {
	return l.matching("level=ERROR")
}

// completionLines returns the kept lines the completion logged, at any level.
func (l *logRecorder) completionLines() []string {
	return l.matching(`msg="telemetry completion`)
}

// callHook, when set, runs at the start of every call of a fake with the
// call's ctx and the method's name; an error it returns fails the call.
type callHook struct {
	mu sync.Mutex
	fn func(ctx context.Context, method string) error
}

func (h *callHook) set(fn func(ctx context.Context, method string) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fn = fn
}

func (h *callHook) run(ctx context.Context, method string) error {
	h.mu.Lock()
	fn := h.fn
	h.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, method)
}

// holdUntilCancelled returns a call hook that holds every call of method
// until the call's ctx ends, and a channel closed as the first such call
// starts. A held call then fails with ctx's error when fail is set, and goes
// on otherwise.
func holdUntilCancelled(method string, fail bool) (func(context.Context, string) error, <-chan struct{}) {
	entered := make(chan struct{})
	var once sync.Once
	return func(ctx context.Context, m string) error {
		if m != method {
			return nil
		}
		once.Do(func() { close(entered) })
		<-ctx.Done()
		if fail {
			return ctx.Err()
		}
		return nil
	}, entered
}

// failCall returns a call hook that fails every call of method with err.
func failCall(method string, err error) func(context.Context, string) error {
	return func(_ context.Context, m string) error {
		if m == method {
			return err
		}
		return nil
	}
}

// fakeTenants lists fixed tenants and enters any tenant with tenanttest; err,
// when set, fails List.
type fakeTenants struct {
	t    *testing.T
	ids  []tenant.ID
	hook callHook

	mu  sync.Mutex
	err error
}

func (f *fakeTenants) List(ctx context.Context) ([]tenant.Tenant, error) {
	if err := f.hook.run(ctx, "List"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make([]tenant.Tenant, len(f.ids))
	for i, id := range f.ids {
		out[i] = tenant.Tenant{ID: id, Name: string(id)}
	}
	return out, nil
}

func (f *fakeTenants) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	if err := f.hook.run(ctx, "EnterRegistered"); err != nil {
		return nil, err
	}
	return tenanttest.Enter(f.t, ctx, id), nil
}

// fakeRuns is a telemetry.RunRecords over the run infos scripted per tenant.
// Its waiter is a sequence the test raises. err, when set, fails every call;
// since records the argument of every EndedSince.
type fakeRuns struct {
	changeseq.Seq
	hook callHook

	mu    sync.Mutex
	infos map[tenant.ID]map[ids.RunID]telemetry.RunInfo
	err   error
	since []time.Time
}

// set scripts infos under tenant id, replacing earlier ones of the same runs.
func (f *fakeRuns) set(id tenant.ID, infos ...telemetry.RunInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.infos[id] == nil {
		f.infos[id] = map[ids.RunID]telemetry.RunInfo{}
	}
	for _, info := range infos {
		f.infos[id][info.Run] = info
	}
}

// tenantLocked returns the infos of the tenant of ctx. The caller holds f.mu.
func (f *fakeRuns) tenantLocked(ctx context.Context) (map[ids.RunID]telemetry.RunInfo, error) {
	if f.err != nil {
		return nil, f.err
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, tenant.ErrNoTenantInContext
	}
	return f.infos[id], nil
}

// WaitChange runs the hook as "WaitChange", then waits on the sequence.
func (f *fakeRuns) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if err := f.hook.run(ctx, "WaitChange"); err != nil {
		return 0, err
	}
	return f.Seq.WaitChange(ctx, seen)
}

func (f *fakeRuns) Infos(ctx context.Context, runs []ids.RunID) (map[ids.RunID]telemetry.RunInfo, error) {
	if err := f.hook.run(ctx, "Infos"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	known, err := f.tenantLocked(ctx)
	if err != nil {
		return nil, err
	}
	out := map[ids.RunID]telemetry.RunInfo{}
	for _, run := range runs {
		if info, ok := known[run]; ok {
			out[run] = info
		}
	}
	return out, nil
}

func (f *fakeRuns) Running(ctx context.Context) ([]ids.RunID, error) {
	if err := f.hook.run(ctx, "Running"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	known, err := f.tenantLocked(ctx)
	if err != nil {
		return nil, err
	}
	var out []ids.RunID
	for run, info := range known {
		if !info.Ended {
			out = append(out, run)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (f *fakeRuns) EndedSince(ctx context.Context, from time.Time) ([]telemetry.RunInfo, error) {
	if err := f.hook.run(ctx, "EndedSince"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.since = append(f.since, from)
	known, err := f.tenantLocked(ctx)
	if err != nil {
		return nil, err
	}
	var out []telemetry.RunInfo
	for _, info := range known {
		if info.Ended && !info.EndedAt.Before(from) {
			out = append(out, info)
		}
	}
	slices.SortFunc(out, func(a, b telemetry.RunInfo) int { return strings.Compare(string(a.Run), string(b.Run)) })
	return out, nil
}

// fakeTranscripts is a telemetry.Transcripts over the transcripts scripted per
// run; a run without one has a readable transcript without commands. A call
// for a run with a gate waits until the gate closes or ctx ends. started,
// when set, receives the run of every call as it starts.
type fakeTranscripts struct {
	calls *callLog
	hook  callHook

	mu      sync.Mutex
	byRun   map[ids.RunID]telemetry.TranscriptCommands
	gates   map[ids.RunID]chan struct{}
	started chan ids.RunID
	count   map[ids.RunID]int
}

func (f *fakeTranscripts) set(run ids.RunID, tc telemetry.TranscriptCommands) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byRun[run] = tc
}

// gate returns a gate that holds the calls for run until it is closed, and
// has every later call send its run on started as it starts.
func (f *fakeTranscripts) gate(run ids.RunID, started chan ids.RunID) chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := make(chan struct{})
	f.gates[run] = g
	f.started = started
	return g
}

// callsOf returns how many calls were made for run.
func (f *fakeTranscripts) callsOf(run ids.RunID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.count[run]
}

func (f *fakeTranscripts) RunCommands(ctx context.Context, run ids.RunID) (telemetry.TranscriptCommands, error) {
	if err := f.hook.run(ctx, "RunCommands"); err != nil {
		return telemetry.TranscriptCommands{}, err
	}
	f.calls.add("transcript", run)
	f.mu.Lock()
	f.count[run]++
	tc, gate, started := f.byRun[run], f.gates[run], f.started
	f.mu.Unlock()
	if started != nil {
		started <- run
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return telemetry.TranscriptCommands{}, ctx.Err()
		}
	}
	tc.Commands = slices.Clone(tc.Commands)
	return tc, nil
}

// backfillCall is one BackfillUsage call.
type backfillCall struct {
	run ids.RunID
	u   telemetry.UsageBackfill
}

// fakeUsage is a telemetry.UsageBackfiller that records its calls. hook, when
// set, runs with the call's transaction and its error is returned.
type fakeUsage struct {
	mu   sync.Mutex
	list []backfillCall
	hook func(ctx context.Context, tx *gorm.DB, run ids.RunID) error
}

func (f *fakeUsage) setHook(hook func(ctx context.Context, tx *gorm.DB, run ids.RunID) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

func (f *fakeUsage) calls() []backfillCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.list)
}

func (f *fakeUsage) BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u telemetry.UsageBackfill) error {
	if tx == nil {
		return errors.New("fake usage: nil transaction")
	}
	u.Models = slices.Clone(u.Models)
	f.mu.Lock()
	f.list = append(f.list, backfillCall{run: run, u: u})
	hook := f.hook
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, tx, run)
	}
	return nil
}

// flusher is a telemetrytest.FakeFlusher that also writes, as the writer
// does, the batch the test left queued for the run. call runs before
// anything else; hook, when set, runs after the fake's own flush, which then
// fails when ctx has ended.
type flusher struct {
	telemetrytest.FakeFlusher
	r    *rig
	call callHook

	mu      sync.Mutex
	pending map[ids.RunID]queue.Batch
	hook    func()
}

// leave queues b until the next flush of its run.
func (f *flusher) leave(b queue.Batch) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending[b.Run] = b
}

func (f *flusher) onFlush(hook func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

func (f *flusher) Flush(ctx context.Context, run ids.RunID) error {
	if err := f.call.run(ctx, "Flush"); err != nil {
		return err
	}
	f.r.calls.add("flush", run)
	if err := f.FakeFlusher.Flush(ctx, run); err != nil {
		return err
	}
	f.mu.Lock()
	hook := f.hook
	b, queued := f.pending[run]
	delete(f.pending, run)
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if queued {
		return f.r.write(ctx, b)
	}
	return nil
}

// applier runs each function as the writer's Apply does, in a db.Transact of
// its own with telemetry's change sequence registered. after, when set, is
// returned once the function succeeded, which rolls its transaction back.
// hook runs with method "Apply" before the transaction and "Applied" after
// it committed.
type applier struct {
	r    *rig
	hook callHook

	mu    sync.Mutex
	after error
}

func (a *applier) failAfter(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.after = err
}

func (a *applier) Apply(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("applier: %w", tenant.ErrNoTenantInContext)
	}
	if err := a.hook.run(ctx, "Apply"); err != nil {
		return err
	}
	a.mu.Lock()
	after := a.after
	a.mu.Unlock()
	err := db.Transact(ctx, a.r.db, func(ctx context.Context, tx *gorm.DB) error {
		if err := changeseq.BumpAfterCommit(ctx, a.r.seq); err != nil {
			return err
		}
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return after
	})
	if err != nil {
		return err
	}
	return a.hook.run(ctx, "Applied")
}

type rig struct {
	t           *testing.T
	db          *gorm.DB
	seq         changeseq.Seq
	clk         *clocktest.Manual
	calls       *callLog
	logs        *logRecorder
	tenants     *fakeTenants
	flusher     *flusher
	applier     *applier
	runs        *fakeRuns
	transcripts *fakeTranscripts
	usage       *fakeUsage
	c           *Completer
}

// newRig returns a Completer on a fresh database, with the fakes as its
// ports, tenants A and B listed and a manual clock at t0.
func newRig(t *testing.T) *rig {
	t.Helper()
	tables := core.Module{Name: telemetry.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	r := &rig{
		t:       t,
		db:      dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), tables).DB(),
		seq:     changeseq.New(),
		clk:     clocktest.New(t0),
		calls:   &callLog{},
		logs:    &logRecorder{t: t},
		tenants: &fakeTenants{t: t, ids: []tenant.ID{tenantA, tenantB}},
		runs:    &fakeRuns{Seq: changeseq.New(), infos: map[tenant.ID]map[ids.RunID]telemetry.RunInfo{}},
		usage:   &fakeUsage{},
	}
	r.flusher = &flusher{r: r, pending: map[ids.RunID]queue.Batch{}}
	r.applier = &applier{r: r}
	r.transcripts = &fakeTranscripts{
		calls: r.calls, byRun: map[ids.RunID]telemetry.TranscriptCommands{},
		gates: map[ids.RunID]chan struct{}{}, count: map[ids.RunID]int{},
	}
	c, err := New(Config{
		DB: r.db, Tenants: r.tenants, Flusher: r.flusher, Applier: r.applier,
		Runs: r.runs, Transcripts: r.transcripts, Usage: r.usage,
		Seq: r.seq, Clock: r.clk, CommandTextLimit: commandLimit,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.c = c
	return r
}

// logger returns a logger that writes records of every level to the rig.
func (r *rig) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// ctx returns the test's context entered into tenant id, logging to the rig.
func (r *rig) ctx(id tenant.ID) context.Context {
	return tenanttest.Enter(r.t, log.WithLogger(r.t.Context(), r.logger()), id)
}

// write stores b under the tenant of ctx as the writer stores a batch.
func (r *rig) write(ctx context.Context, b queue.Batch) error {
	return db.Transact(ctx, r.db, func(ctx context.Context, tx *gorm.DB) error {
		if err := changeseq.BumpAfterCommit(ctx, r.seq); err != nil {
			return err
		}
		_, err := store.ApplyBatch(ctx, tx, b, commandLimit)
		return err
	})
}

func (r *rig) store(id tenant.ID, run ids.RunID, events ...queue.Event) {
	r.t.Helper()
	if err := r.write(r.ctx(id), queue.Batch{Tenant: id, Run: run, Events: events}); err != nil {
		r.t.Fatalf("store events of %s: %v", run, err)
	}
}

// mark flags runs possibly incomplete under tenant id.
func (r *rig) mark(id tenant.ID, runs ...ids.RunID) {
	r.t.Helper()
	err := db.Transact(r.ctx(id), r.db, func(ctx context.Context, tx *gorm.DB) error {
		return store.MarkPossiblyIncomplete(ctx, tx, runs)
	})
	if err != nil {
		r.t.Fatalf("mark %v: %v", runs, err)
	}
}

// detail returns the stored detail of run under tenant id, false when it has
// no row.
func (r *rig) detail(id tenant.ID, run ids.RunID) (telemetry.RunDetail, bool) {
	r.t.Helper()
	got, err := store.RunDetails(r.ctx(id), r.db, []ids.RunID{run})
	if err != nil {
		r.t.Fatalf("RunDetails(%s): %v", run, err)
	}
	d, ok := got[run]
	return d, ok
}

func (r *rig) mustDetail(id tenant.ID, run ids.RunID) telemetry.RunDetail {
	r.t.Helper()
	d, ok := r.detail(id, run)
	if !ok {
		r.t.Fatalf("run %s has no row", run)
	}
	return d
}

func (r *rig) commands(id tenant.ID, run ids.RunID) telemetry.RunCommands {
	r.t.Helper()
	got, err := store.Commands(r.ctx(id), r.db, []ids.RunID{run})
	if err != nil {
		r.t.Fatalf("Commands(%s): %v", run, err)
	}
	rc, ok := got[run]
	if !ok {
		r.t.Fatalf("run %s has no row", run)
	}
	return rc
}

// endedRun is a run that ended with a total, neither lost nor terminated.
func endedRun(run ids.RunID) telemetry.RunInfo {
	return telemetry.RunInfo{Run: run, Ended: true, EndedAt: t0.Add(time.Hour), HasTotal: true}
}

func at(seq int64) time.Time { return t0.Add(time.Duration(seq) * time.Second) }

func request(seq int64, exec telemetry.Executor, model string, input int64, cost money.MicroUSD) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindAPIRequest, Time: at(seq), Executor: exec, Model: model,
		Tokens:       telemetry.Tokens{Input: input, Output: 2 * input, CacheRead: 3 * input, CacheWrite: 4 * input},
		CostMicroUSD: cost,
	}
}

func bash(seq int64, id, text string) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindToolResult, Time: at(seq), Tool: "Bash", ToolUseID: id,
		Result: telemetry.ResultSuccess, DurationMs: 20, Command: &telemetry.CommandText{Text: text, FullLength: len(text)},
	}
}

// transcriptCommand is a command of the main session as a transcript gives it.
func transcriptCommand(seq int64, id, text string) telemetry.Command {
	return telemetry.Command{
		ToolUseID: id, At: at(seq), CommandText: telemetry.CommandText{Text: text, FullLength: len(text)},
		Result: telemetry.ResultSuccess, Source: telemetry.SourceTranscript,
	}
}

func readable(cmds ...telemetry.Command) telemetry.TranscriptCommands {
	return telemetry.TranscriptCommands{Commands: cmds}
}

// toolUseIDs returns the tool-use ids of rc's commands with their sources.
func toolUseIDs(rc telemetry.RunCommands) []string {
	out := make([]string, len(rc.Commands))
	for i, c := range rc.Commands {
		out[i] = c.ToolUseID + "/" + string(c.Source)
	}
	return out
}

// receive returns what ch delivers, failing the test after waitLimit.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitLimit):
		t.Fatalf("timed out waiting for %s", what)
	}
	var zero T
	return zero
}

// async runs fn on a goroutine and returns a channel closed when it returns.
func async(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}
