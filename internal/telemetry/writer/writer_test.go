package writer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"

	retention = time.Hour
	waitLimit = 10 * time.Second
)

var (
	t0   = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	day0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
)

var (
	_ Tenants       = tenant.Catalog(nil)
	_ queue.Flusher = (*Writer)(nil)
	_ queue.Applier = (*Writer)(nil)
)

// fakeTenants lists fixed tenants and enters them with tenanttest, refusing
// the ones marked refused. listErr, when set, fails List.
type fakeTenants struct {
	t   *testing.T
	ids []tenant.ID

	// strict makes EnterRegistered refuse the tenants List does not return.
	strict bool

	mu      sync.Mutex
	refuse  map[tenant.ID]bool
	listErr error
	// listHook, when set, runs in List before it answers and may fail it.
	listHook func(context.Context) error
}

func (f *fakeTenants) List(ctx context.Context) ([]tenant.Tenant, error) {
	f.mu.Lock()
	err, hook := f.listErr, f.listHook
	f.mu.Unlock()
	if hook != nil {
		err = hook(ctx)
	}
	if err != nil {
		return nil, err
	}
	out := make([]tenant.Tenant, len(f.ids))
	for i, id := range f.ids {
		out[i] = tenant.Tenant{ID: id, Name: string(id)}
	}
	return out, nil
}

func (f *fakeTenants) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	f.mu.Lock()
	refused := f.refuse[id]
	f.mu.Unlock()
	if refused || !tenant.IsIdentifier(string(id)) || (f.strict && !slices.Contains(f.ids, id)) {
		return nil, fmt.Errorf("enter %q: %w", id, tenant.ErrInvalidTenant)
	}
	return tenanttest.Enter(f.t, ctx, id), nil
}

func (f *fakeTenants) setRefused(id tenant.ID, refused bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse[id] = refused
}

func (f *fakeTenants) failList(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = err
}

// testLog writes the writer's log records to the test's log.
type testLog struct{ t *testing.T }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log(strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

type rig struct {
	t       *testing.T
	db      *gorm.DB
	clk     *clocktest.Manual
	q       *queue.Queue
	seq     changeseq.Seq
	tenants *fakeTenants
	w       *Writer
}

// newRig returns a writer that is not started, on a fresh database, with a
// manual clock at t0, no pause between rounds and tenants listed.
func newRig(t *testing.T, tenants ...tenant.ID) *rig {
	t.Helper()
	tables := core.Module{Name: telemetry.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), tables).DB()
	clk := clocktest.New(t0)
	r := &rig{
		t: t, db: h, clk: clk, q: queue.New(1<<16, clk.Now), seq: changeseq.New(),
		tenants: &fakeTenants{t: t, ids: tenants, refuse: map[tenant.ID]bool{}},
	}
	w, err := New(Config{
		DB: h, Queue: r.q, Seq: r.seq, Tenants: r.tenants, Clock: clk,
		RawEventRetention: retention, CommandTextLimit: 64,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	w.pause = 0
	r.w = w
	return r
}

func (r *rig) start() {
	r.t.Helper()
	r.startLogging(io.Discard)
}

// startLogging starts the writer with its log records written to the test's
// log and to out, and stops it when the test ends.
func (r *rig) startLogging(out io.Writer) {
	r.t.Helper()
	handler := slog.NewTextHandler(io.MultiWriter(testLog{r.t}, out), nil)
	r.w.Start(log.WithLogger(r.t.Context(), slog.New(handler)))
	r.t.Cleanup(func() {
		if err := r.stop(); err != nil {
			r.t.Errorf("Stop: %v", err)
		}
	})
}

func (r *rig) offer(b queue.Batch) {
	r.t.Helper()
	if !r.q.Offer(b) {
		r.t.Fatalf("Offer(%s) refused", b.Run)
	}
}

// await runs call on a goroutine of its own and moves the clock through every
// pause of the writer until call returns; call must end by itself.
func (r *rig) await(call func() error) error {
	done := make(chan error, 1)
	go func() { done <- call() }()
	for {
		select {
		case err := <-done:
			return err
		case <-time.After(time.Millisecond):
			if r.pausing() {
				r.clk.Advance(r.w.pause)
			}
		}
	}
}

func (r *rig) flush() {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), waitLimit)
	defer cancel()
	if err := r.await(func() error { return r.w.Flush(ctx, "") }); err != nil {
		r.t.Fatalf("Flush: %v", err)
	}
}

func (r *rig) stop() error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.t.Context()), waitLimit)
	defer cancel()
	return r.await(func() error { return r.w.Stop(ctx) })
}

func (r *rig) apply(id tenant.ID, fn func(ctx context.Context, tx *gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(tenanttest.Enter(r.t, r.t.Context(), id), waitLimit)
	defer cancel()
	return r.w.Apply(ctx, fn)
}

// pausing reports whether the writer waits out a pause armed at the current
// reading.
func (r *rig) pausing() bool {
	return slices.Contains(r.clk.Deadlines(), r.clk.Now().Add(r.w.pause))
}

func (r *rig) waitFor(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func find[T any](r *rig, id tenant.ID, order string) []T {
	r.t.Helper()
	var rows []T
	if err := r.db.WithContext(tenanttest.Enter(r.t, r.t.Context(), id)).Order(order).Find(&rows).Error; err != nil {
		r.t.Fatalf("read %T: %v", rows, err)
	}
	return rows
}

func (r *rig) events(id tenant.ID, run ids.RunID) []int64 {
	r.t.Helper()
	var seqs []int64
	for _, e := range find[store.RawEventRow](r, id, "run_id, sequence") {
		if e.RunID == run {
			seqs = append(seqs, e.Sequence)
		}
	}
	return seqs
}

func (r *rig) run(id tenant.ID, run ids.RunID) (store.RunRow, bool) {
	r.t.Helper()
	for _, row := range find[store.RunRow](r, id, "run_id") {
		if row.RunID == run {
			return row, true
		}
	}
	return store.RunRow{}, false
}

type dropView struct {
	Day    time.Time
	Reason telemetry.DropReason
	Count  int64
}

func (r *rig) drops(id tenant.ID) []dropView {
	r.t.Helper()
	var out []dropView
	for _, d := range find[store.DropCountRow](r, id, "day, reason") {
		out = append(out, dropView{Day: d.Day.UTC(), Reason: d.Reason, Count: d.Count})
	}
	return out
}

func request(seq int64, at time.Time, cost money.MicroUSD) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindAPIRequest, Time: at, Model: "opus",
		Tokens: telemetry.Tokens{Input: 10, Output: 20}, CostMicroUSD: cost,
	}
}

func bash(seq int64, at time.Time, toolUseID, text string) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindToolResult, Time: at, Tool: "Bash", ToolUseID: toolUseID,
		Result: telemetry.ResultSuccess, DurationMs: 5,
		Command: &telemetry.CommandText{Text: text, FullLength: len(text)},
	}
}

// requests returns a batch of one request per sequence, each costing 100.
func requests(id tenant.ID, run ids.RunID, at time.Time, seqs ...int64) queue.Batch {
	b := queue.Batch{Tenant: id, Run: run}
	for _, s := range seqs {
		b.Events = append(b.Events, request(s, at.Add(time.Duration(s)*time.Second), 100))
	}
	return b
}

// TestNewRequiresEveryField checks that New names every missing or
// non-positive field of Config.
func TestNewRequiresEveryField(t *testing.T) {
	_, err := New(Config{RawEventRetention: -time.Second})
	if err == nil {
		t.Fatal("New(empty Config) succeeded")
	}
	for _, name := range []string{"DB", "Queue", "Seq", "Tenants", "Clock", "RawEventRetention", "CommandTextLimit"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error %q does not name %s", err, name)
		}
	}
}

// TestWriterBatchesAndYields checks that the writer writes at most a batch
// per transaction, pauses between transactions while work waits, and stores
// everything in the end.
func TestWriterBatchesAndYields(t *testing.T) {
	r := newRig(t, tenantA)
	r.w.batchEvents = 4
	r.w.pause = pause
	for i, run := range []ids.RunID{"run-1", "run-2", "run-3"} {
		r.offer(requests(tenantA, run, t0, int64(3*i+1), int64(3*i+2), int64(3*i+3)))
	}
	r.start()
	for round := 1; round <= 2; round++ {
		r.waitFor(fmt.Sprintf("pause after round %d", round), r.pausing)
		stored := len(find[store.RawEventRow](r, tenantA, "run_id, sequence"))
		if stored != 3*round {
			t.Fatalf("after round %d: %d events stored, want %d", round, stored, 3*round)
		}
		if got := r.seq.ChangeSeq(); got != uint64(round) {
			t.Fatalf("after round %d: sequence %d, want one transaction per round", round, got)
		}
		r.clk.Advance(pause)
	}
	r.waitFor("writer idle", r.w.loop.Quiescent)
	if got := len(find[store.RawEventRow](r, tenantA, "run_id, sequence")); got != 9 {
		t.Errorf("%d events stored in the end, want 9", got)
	}
	if got := r.seq.ChangeSeq(); got != 3 {
		t.Errorf("sequence %d in the end, want 3", got)
	}
	for _, run := range []ids.RunID{"run-1", "run-2", "run-3"} {
		if got := r.events(tenantA, run); len(got) != 3 {
			t.Errorf("events of %s = %v, want 3", run, got)
		}
	}
}

// TestWriterDedupesAcrossBatches checks that a request offered twice, written
// in two rounds, stores each event and its command once.
func TestWriterDedupesAcrossBatches(t *testing.T) {
	r := newRig(t, tenantA)
	const run ids.RunID = "run-1"
	b := requests(tenantA, run, t0, 1, 2)
	b.Events = append(b.Events, bash(3, t0, "toolu_1", "go test ./..."))
	r.w.batchEvents = b.Len()
	r.offer(b)
	r.offer(b)
	r.start()
	r.flush()
	if got := r.events(tenantA, run); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Errorf("events = %v, want [1 2 3]", got)
	}
	usage := find[store.ModelUsageRow](r, tenantA, "run_id")
	if len(usage) != 1 || usage[0].Requests != 2 || usage[0].CostMicroUSD != 200 {
		t.Errorf("model usage = %+v, want one row with 2 requests costing 200", usage)
	}
	if cmds := find[store.CommandRow](r, tenantA, "tool_use_id"); len(cmds) != 1 {
		t.Errorf("commands = %+v, want one", cmds)
	}
}

// TestWriteFailureCountsDrop checks that a batch whose write fails, by a cost
// overflow or a tenant that cannot be entered, is dropped and counted as
// write_failed in events, marks its run possibly incomplete once the drop is
// written, and leaves the writer writing other batches.
func TestWriteFailureCountsDrop(t *testing.T) {
	r := newRig(t, tenantA, tenantB)
	r.start()

	overflow := queue.Batch{Tenant: tenantA, Run: "run-bad", Events: []queue.Event{
		request(1, t0, math.MaxInt64), request(2, t0, math.MaxInt64),
	}}
	r.offer(overflow)
	r.offer(requests(tenantA, "run-good", t0, 1, 2, 3))
	r.flush()
	if got := r.events(tenantA, "run-bad"); len(got) != 0 {
		t.Errorf("events of the overflowing batch = %v, want none", got)
	}
	if got := r.events(tenantA, "run-good"); len(got) != 3 {
		t.Errorf("events of the batch beside it = %v, want 3", got)
	}
	want := []dropView{{Day: day0, Reason: telemetry.DropWriteFailed, Count: 2}}
	if got := r.drops(tenantA); !slices.Equal(got, want) {
		t.Errorf("drops of tenant A = %+v, want %+v", got, want)
	}
	if row, ok := r.run(tenantA, "run-bad"); !ok || !row.PossiblyIncomplete || row.State != telemetry.StatePending {
		t.Errorf("run-bad = %+v (present %v), want pending and possibly incomplete", row, ok)
	}

	r.tenants.setRefused(tenantB, true)
	r.offer(requests(tenantB, "run-b", t0, 1, 2, 3, 4))
	r.flush()
	if got := r.events(tenantB, "run-b"); len(got) != 0 {
		t.Errorf("events of the refused tenant = %v, want none", got)
	}
	r.offer(requests(tenantA, "run-after", t0, 1))
	r.flush()
	if got := r.events(tenantA, "run-after"); len(got) != 1 {
		t.Errorf("events written after the failure = %v, want 1", got)
	}
	r.tenants.setRefused(tenantB, false)
	r.flush()
	want = []dropView{{Day: day0, Reason: telemetry.DropWriteFailed, Count: 4}}
	if got := r.drops(tenantB); !slices.Equal(got, want) {
		t.Errorf("drops of tenant B = %+v, want %+v", got, want)
	}
	if row, ok := r.run(tenantB, "run-b"); !ok || !row.PossiblyIncomplete {
		t.Errorf("run-b = %+v (present %v), want possibly incomplete", row, ok)
	}
}

// TestServiceDropsUnderEveryTenant checks that a drop without a tenant is
// counted under each listed tenant.
func TestServiceDropsUnderEveryTenant(t *testing.T) {
	r := newRig(t, tenantA, tenantB)
	r.q.RecordDrop(queue.Drop{Day: t0, Reason: telemetry.DropUndecodable, Count: 2})
	r.q.RecordDrop(queue.Drop{Day: t0, Reason: telemetry.DropUndecodable, Count: 1})
	r.start()
	r.flush()
	want := []dropView{{Day: day0, Reason: telemetry.DropUndecodable, Count: 3}}
	for _, id := range []tenant.ID{tenantA, tenantB} {
		if got := r.drops(id); !slices.Equal(got, want) {
			t.Errorf("drops of %s = %+v, want %+v", id, got, want)
		}
		if runs := find[store.RunRow](r, id, "run_id"); len(runs) != 0 {
			t.Errorf("runs of %s = %+v, want none", id, runs)
		}
	}
}

// TestFlushWaitsForEarlierOffers checks that batches and drops offered before
// Flush are committed when it returns, and that Flush returns the error of a
// ctx that ends first.
func TestFlushWaitsForEarlierOffers(t *testing.T) {
	r := newRig(t, tenantA)
	r.w.batchEvents = 2
	r.start()
	for i := range int64(5) {
		r.offer(requests(tenantA, ids.RunID(fmt.Sprintf("run-%d", i)), t0, 1, 2))
	}
	r.q.RecordDrop(queue.Drop{Tenant: tenantA, Run: "run-0", Day: t0, Reason: telemetry.DropNoSequence, Count: 1})
	r.flush()
	if got := len(find[store.RawEventRow](r, tenantA, "run_id, sequence")); got != 10 {
		t.Errorf("%d events stored when Flush returned, want 10", got)
	}
	want := []dropView{{Day: day0, Reason: telemetry.DropNoSequence, Count: 1}}
	if got := r.drops(tenantA); !slices.Equal(got, want) {
		t.Errorf("drops = %+v, want %+v", got, want)
	}

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.w.Flush(ended, "run-0"); !errors.Is(err, context.Canceled) {
		t.Errorf("Flush(ended ctx) = %v, want context.Canceled", err)
	}

	idle := newRig(t, tenantA)
	ctx, cancelIdle := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancelIdle()
	if err := idle.w.Flush(ctx, "run-0"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Flush on a writer not started = %v, want context.DeadlineExceeded", err)
	}
}

// TestApplyRunsInWriterTransaction checks that fn's writes commit together
// under the caller's tenant and raise the sequence once after commit, that an
// error from fn rolls them back and leaves the sequence, and that a ctx
// without a tenant is refused.
func TestApplyRunsInWriterTransaction(t *testing.T) {
	r := newRig(t, tenantA, tenantB)
	r.start()
	r.flush()
	const run ids.RunID = "run-1"
	cmd := telemetry.Command{
		ToolUseID: "toolu_1", At: t0, CommandText: telemetry.CommandText{Text: "make", FullLength: 4},
		Result: telemetry.ResultUnknown, Source: telemetry.SourceTranscript,
	}
	write := func(ctx context.Context, tx *gorm.DB) error {
		if id, _ := tenant.FromContext(ctx); id != tenantA {
			return fmt.Errorf("fn runs under tenant %q, want %q", id, tenantA)
		}
		if _, err := store.AddTranscriptCommands(ctx, tx, run, []telemetry.Command{cmd}, 64); err != nil {
			return err
		}
		return store.Complete(ctx, tx, run, telemetry.StateFilled)
	}

	boom := errors.New("boom")
	before := r.seq.ChangeSeq()
	err := r.apply(tenantA, func(ctx context.Context, tx *gorm.DB) error {
		if err := write(ctx, tx); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) || err.Error() != boom.Error() {
		t.Fatalf("Apply = %v, want fn's error itself", err)
	}
	if _, ok := r.run(tenantA, run); ok {
		t.Error("run row kept after fn failed")
	}
	if got := r.seq.ChangeSeq(); got != before {
		t.Errorf("sequence %d after a rolled-back Apply, want %d", got, before)
	}

	if err = r.apply(tenantA, write); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	row, ok := r.run(tenantA, run)
	if !ok || row.State != telemetry.StateFilled {
		t.Errorf("run = %+v (present %v), want filled", row, ok)
	}
	if cmds := find[store.CommandRow](r, tenantA, "tool_use_id"); len(cmds) != 1 {
		t.Errorf("commands = %+v, want one", cmds)
	}
	if got := r.seq.ChangeSeq(); got != before+1 {
		t.Errorf("sequence %d after one Apply, want %d", got, before+1)
	}
	if _, ok = r.run(tenantB, run); ok {
		t.Error("tenant B sees tenant A's run")
	}

	called := false
	err = r.w.Apply(t.Context(), func(context.Context, *gorm.DB) error {
		called = true
		return nil
	})
	if !errors.Is(err, tenant.ErrNoTenantInContext) || called {
		t.Errorf("Apply without tenant = %v (fn called %v), want tenant.ErrNoTenantInContext", err, called)
	}
}

// TestBumpAfterEachCommit checks that a reader that took the sequence before
// a batch is woken after the batch commits and reads it, and that a
// transaction that rolls back does not bump.
func TestBumpAfterEachCommit(t *testing.T) {
	r := newRig(t, tenantA)
	r.start()
	r.flush()
	seen := r.seq.ChangeSeq()
	type woken struct {
		seq    uint64
		events int
		err    error
	}
	wokenCh := make(chan woken, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
		defer cancel()
		s, err := r.seq.WaitChange(ctx, seen)
		var rows []store.RawEventRow
		if err == nil {
			err = r.db.WithContext(tenanttest.Enter(t, ctx, tenantA)).Find(&rows).Error
		}
		wokenCh <- woken{seq: s, events: len(rows), err: err}
	}()
	r.offer(requests(tenantA, "run-1", t0, 1, 2, 3))
	got := <-wokenCh
	if got.err != nil || got.seq <= seen || got.events != 3 {
		t.Errorf("woken reader = %+v, want a later sequence and 3 events", got)
	}

	r.flush()
	before := r.seq.ChangeSeq()
	err := r.apply(tenantA, func(ctx context.Context, tx *gorm.DB) error {
		if err := store.MarkPossiblyIncomplete(ctx, tx, []ids.RunID{"run-2"}); err != nil {
			return err
		}
		return errors.New("roll back")
	})
	if err == nil {
		t.Fatal("Apply of a failing fn succeeded")
	}
	r.flush()
	if got := r.seq.ChangeSeq(); got != before {
		t.Errorf("sequence %d after a rolled-back transaction, want %d", got, before)
	}
}

// TestNoBumpWhenNothingWritten checks that a round in which every batch of a
// tenant fails and its drop counts cannot be written either leaves the
// sequence alone, and that the round which then writes the drop counts raises
// it once.
func TestNoBumpWhenNothingWritten(t *testing.T) {
	r := newRig(t, tenantA)
	var failDrops atomic.Bool
	failDrops.Store(true)
	const hook = "test:fail-drop-counts"
	err := r.db.Callback().Create().Before("gorm:create").Register(hook, func(tx *gorm.DB) {
		if failDrops.Load() && tx.Statement.Table == "telemetry_drop_counts" {
			_ = tx.AddError(errors.New("drop counts refused"))
		}
	})
	if err != nil {
		t.Fatalf("register callback: %v", err)
	}
	ctx := log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(testLog{t}, nil)))

	r.offer(queue.Batch{Tenant: tenantA, Run: "run-bad", Events: []queue.Event{
		request(1, t0, math.MaxInt64), request(2, t0, math.MaxInt64),
	}})
	r.q.RecordDrop(queue.Drop{Tenant: tenantA, Day: t0, Reason: telemetry.DropNoSequence, Count: 1})
	before := r.seq.ChangeSeq()
	r.w.round(ctx)
	if got := r.seq.ChangeSeq(); got != before {
		t.Errorf("sequence %d after a round that wrote nothing, want %d", got, before)
	}
	if got := r.drops(tenantA); len(got) != 0 {
		t.Errorf("drops written = %+v, want none", got)
	}

	failDrops.Store(false)
	r.w.round(ctx)
	if got := r.seq.ChangeSeq(); got != before+1 {
		t.Errorf("sequence %d after the round that wrote the drop counts, want %d", got, before+1)
	}
	if got := r.drops(tenantA); len(got) != 2 {
		t.Errorf("drops written = %+v, want the no_sequence and write_failed counts", got)
	}
}

// TestCleanupBetweenBatches checks that expired raw events of a completed run
// are deleted a step per round, with a pause between rounds, while new
// batches keep being written.
func TestCleanupBetweenBatches(t *testing.T) {
	r := newRig(t, tenantA)
	r.w.cleanupStep = 2
	r.w.pause = pause
	r.start()
	const old, fresh ids.RunID = "run-old", "run-new"
	r.offer(requests(tenantA, old, t0, 1, 2, 3, 4, 5))
	r.flush()
	if err := r.apply(tenantA, func(ctx context.Context, tx *gorm.DB) error {
		return store.Complete(ctx, tx, old, telemetry.StateIntact)
	}); err != nil {
		t.Fatalf("complete %s: %v", old, err)
	}
	usageOf := func(run ids.RunID) []store.ModelUsageRow {
		var out []store.ModelUsageRow
		for _, u := range find[store.ModelUsageRow](r, tenantA, "run_id") {
			if u.RunID == run {
				out = append(out, u)
			}
		}
		return out
	}
	usage := usageOf(old)

	r.clk.Advance(2 * retention)
	for i, left := range []int{3, 1} {
		r.waitFor(fmt.Sprintf("pause after cleanup step %d", i+1), r.pausing)
		if got := r.events(tenantA, old); len(got) != left {
			t.Fatalf("after step %d: %d old events left, want %d", i+1, len(got), left)
		}
		if got := r.events(tenantA, fresh); len(got) != 2*i {
			t.Fatalf("after step %d: %d new events, want %d", i+1, len(got), 2*i)
		}
		r.offer(requests(tenantA, fresh, r.clk.Now(), int64(2*i+1), int64(2*i+2)))
		r.clk.Advance(pause)
	}
	r.waitFor("cleanup done", func() bool { return len(r.events(tenantA, old)) == 0 && len(r.events(tenantA, fresh)) == 4 })
	row, _ := r.run(tenantA, old)
	if !row.EventsExpired || row.State != telemetry.StateIntact {
		t.Errorf("old run = %+v, want intact with events expired", row)
	}
	if after := usageOf(old); len(usage) == 0 || !reflect.DeepEqual(after, usage) {
		t.Errorf("usage of the old run changed by cleanup: %+v, want %+v", after, usage)
	}
}

// TestStopDrainsQueue checks that Stop writes what was offered and runs the
// Apply calls made before it, and that Flush and Apply after Stop fail with
// queue.ErrStopped.
func TestStopDrainsQueue(t *testing.T) {
	r := newRig(t, tenantA)
	r.w.batchEvents = 2
	r.w.pause = pause
	for i := range int64(4) {
		r.offer(requests(tenantA, ids.RunID(fmt.Sprintf("run-%d", i)), t0, 1, 2))
	}
	r.start()
	r.waitFor("first pause", r.pausing)

	applied := make(chan error, 1)
	go func() {
		applied <- r.apply(tenantA, func(ctx context.Context, tx *gorm.DB) error {
			return store.MarkPossiblyIncomplete(ctx, tx, []ids.RunID{"run-9"})
		})
	}()
	r.waitFor("Apply waiting", func() bool {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()
		return len(r.w.jobs) == 1
	})

	if err := r.stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-applied; err != nil {
		t.Errorf("Apply made before Stop = %v, want nil", err)
	}
	if got := len(find[store.RawEventRow](r, tenantA, "run_id, sequence")); got != 8 {
		t.Errorf("%d events stored after Stop, want 8", got)
	}
	if row, ok := r.run(tenantA, "run-9"); !ok || !row.PossiblyIncomplete {
		t.Errorf("run-9 = %+v (present %v), want the Apply's mark", row, ok)
	}

	if err := r.w.Flush(t.Context(), "run-0"); !errors.Is(err, queue.ErrStopped) {
		t.Errorf("Flush after Stop = %v, want queue.ErrStopped", err)
	}
	err := r.apply(tenantA, func(context.Context, *gorm.DB) error { return nil })
	if !errors.Is(err, queue.ErrStopped) {
		t.Errorf("Apply after Stop = %v, want queue.ErrStopped", err)
	}
}

// TestIdleRoundsSkipCleanup checks that a tenant whose last clean-up step
// deleted nothing is not cleaned again until a minute later, and that a full
// step is followed by another at once.
func TestIdleRoundsSkipCleanup(t *testing.T) {
	r := newRig(t, tenantA)
	r.w.cleanupStep = 2
	var statements atomic.Int64
	err := r.db.Callback().Query().After("gorm:query").Register("test:count-cleanup", func(tx *gorm.DB) {
		if tx.Statement.Table == "telemetry_raw_events" && strings.Contains(tx.Statement.SQL.String(), "state") {
			statements.Add(1)
		}
	})
	if err != nil {
		t.Fatalf("register callback: %v", err)
	}
	ctx := log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(testLog{t}, nil)))
	cleanups := func(rounds int) (int64, bool) {
		before := statements.Load()
		more := false
		for range rounds {
			more = r.w.round(ctx)
		}
		return statements.Load() - before, more
	}

	const old ids.RunID = "run-old"
	r.offer(requests(tenantA, old, t0.Add(-2*retention), 1, 2, 3, 4, 5))
	if n, _ := cleanups(1); n != 1 {
		t.Fatalf("clean-up statements in the first round = %d, want 1", n)
	}
	if err := db.Transact(tenanttest.Enter(t, t.Context(), tenantA), r.db, func(ctx context.Context, tx *gorm.DB) error {
		return store.Complete(ctx, tx, old, telemetry.StateIntact)
	}); err != nil {
		t.Fatalf("complete %s: %v", old, err)
	}

	if n, _ := cleanups(3); n != 0 {
		t.Errorf("clean-up statements in idle rounds = %d, want 0", n)
	}
	if got := r.events(tenantA, old); len(got) != 5 {
		t.Errorf("%d expired events left before the minute, want 5", len(got))
	}
	r.clk.Advance(time.Minute - time.Second)
	if n, _ := cleanups(1); n != 0 {
		t.Errorf("clean-up statements just before the minute = %d, want 0", n)
	}
	r.clk.Advance(time.Second)
	for i, left := range []int{3, 1, 0} {
		_, more := cleanups(1)
		if got := r.events(tenantA, old); len(got) != left {
			t.Fatalf("after step %d: %d events left, want %d", i+1, len(got), left)
		}
		if wantMore := i < 2; more != wantMore {
			t.Errorf("round %d reports more work = %v, want %v", i+1, more, wantMore)
		}
	}
	if n, _ := cleanups(2); n != 1 {
		t.Errorf("clean-up statements after the last step = %d, want 1 (the step that finds nothing), then the wait", n)
	}
}

// TestUnlistedTenantDropsDiscardedOnce checks that the drop counts of a
// tenant the roster does not list are logged once and not recorded again,
// while other tenants are written as usual.
func TestUnlistedTenantDropsDiscardedOnce(t *testing.T) {
	const ghost tenant.ID = "tenant-ghost"
	r := newRig(t, tenantA)
	r.tenants.strict = true
	var lines strings.Builder
	ctx := log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(io.MultiWriter(testLog{t}, &lines), nil)))

	r.offer(requests(ghost, "run-ghost", t0, 1, 2, 3))
	r.offer(requests(tenantA, "run-a", t0, 1, 2))
	for range 4 {
		r.w.round(ctx)
	}
	if drops := r.q.TakeDrops(); len(drops) != 0 {
		t.Errorf("queue holds drops %+v after the rounds, want none", drops)
	}
	discards := 0
	for _, l := range strings.Split(lines.String(), "\n") {
		if strings.Contains(l, "discarded") {
			discards++
			for _, want := range []string{"tenant=" + string(ghost), "run=run-ghost", "count=3"} {
				if !strings.Contains(l, want) {
					t.Errorf("discard line %q lacks %q", l, want)
				}
			}
		}
	}
	if discards != 1 {
		t.Errorf("%d discard lines, want 1", discards)
	}
	if got := r.events(tenantA, "run-a"); len(got) != 2 {
		t.Errorf("events of the listed tenant = %v, want 2", got)
	}
}

// records keeps log records written from several goroutines.
type records struct {
	mu    sync.Mutex
	lines []string
}

func (l *records) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

func (l *records) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}

// hostPath stands for the host path that the text of a speed or database
// error can hold.
const hostPath = "/srv/deepflow/state/deepflow.db"

// TestStopDuringListingLogsNothing checks that a stop that ends the listing
// of the tenants in progress writes no log record: the failure of the
// listing is the stop's own cancellation.
func TestStopDuringListingLogsNothing(t *testing.T) {
	r := newRig(t, tenantA)
	listing := make(chan struct{})
	var once sync.Once
	r.tenants.mu.Lock()
	r.tenants.listHook = func(ctx context.Context) error {
		once.Do(func() { close(listing) })
		<-ctx.Done()
		return fmt.Errorf("list tenants: %w", ctx.Err())
	}
	r.tenants.mu.Unlock()
	var logs records
	handler := slog.NewTextHandler(io.MultiWriter(testLog{t}, &logs), nil)
	r.w.Start(log.WithLogger(t.Context(), slog.New(handler)))
	r.w.loop.Wake()
	<-listing
	stopCtx, cancelStop := context.WithCancel(context.WithoutCancel(t.Context()))
	cancelStop()
	if err := r.w.Stop(stopCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop with a canceled context = %v, want context.Canceled", err)
	}
	if err := r.stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if lines := logs.all(); len(lines) != 0 {
		t.Fatalf("stop during the listing logged %d records: %q", len(lines), lines)
	}
}

// TestLogsCarryErrorClassOnly checks that while the writer's loop runs, a
// failure of listing the tenants, of writing a batch, of writing drop counts
// or of cleaning up is logged with its class, and that no log record, the
// loop's own included, carries the text of the error, which holds a path.
func TestLogsCarryErrorClassOnly(t *testing.T) {
	pathErr := fmt.Errorf("disk I/O error: open %s", hostPath)
	failing := func(table string) func(*gorm.DB) {
		return func(tx *gorm.DB) {
			if tx.Statement.Table == table {
				_ = tx.AddError(pathErr)
			}
		}
	}
	register := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("register callback: %v", err)
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *rig)
		msg   string
	}{
		{
			name:  "listing the tenants",
			setup: func(_ *testing.T, r *rig) { r.tenants.failList(pathErr) },
			msg:   "could not list tenants",
		},
		{
			name: "writing a batch",
			setup: func(t *testing.T, r *rig) {
				register(t, r.db.Callback().Create().Before("gorm:create").Register("test:fail", failing("telemetry_raw_events")))
			},
			msg: "dropped a batch",
		},
		{
			name: "writing drop counts",
			setup: func(t *testing.T, r *rig) {
				register(t, r.db.Callback().Create().Before("gorm:create").Register("test:fail", failing("telemetry_drop_counts")))
			},
			msg: "could not write drop counts",
		},
		{
			name: "cleaning up",
			setup: func(t *testing.T, r *rig) {
				register(t, r.db.Callback().Query().Before("gorm:query").Register("test:fail", failing("telemetry_raw_events")))
			},
			msg: "could not clean up raw events",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, tenantA)
			tc.setup(t, r)
			var logs records
			r.startLogging(&logs)
			r.q.RecordDrop(queue.Drop{Tenant: tenantA, Run: "run-1", Day: t0, Reason: telemetry.DropQueueFull, Count: 1})
			r.offer(requests(tenantA, "run-1", t0, 1))
			r.flush()
			if err := r.stop(); err != nil {
				t.Fatalf("Stop: %v", err)
			}

			lines := logs.all()
			classed := false
			for _, l := range lines {
				if strings.Contains(l, hostPath) {
					t.Errorf("log record %q carries the error's text", l)
				}
				if strings.Contains(l, tc.msg) && strings.Contains(l, "error=failed") {
					classed = true
				}
			}
			if !classed {
				t.Errorf("no log record has %q with the class failed; logged %q", tc.msg, lines)
			}
		})
	}
}
