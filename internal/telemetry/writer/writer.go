// Package writer is telemetry's single writer: it takes what the receiver
// queued and writes it to telemetry's tables in small transactions, cleans up
// expired raw events, and runs the completion's writes between batches.
package writer

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	batchEvents = 256
	pause       = 50 * time.Millisecond
	cleanupStep = 500
	interval    = time.Second
	// idleCleanup is how long a tenant whose last clean-up step deleted
	// nothing waits before it is cleaned again.
	idleCleanup = time.Minute
)

// Tenants lists the tenants and enters one whatever its status. speed's
// tenant.Catalog satisfies it.
type Tenants interface {
	// List returns every registered tenant.
	List(ctx context.Context) ([]tenant.Tenant, error)
	// EnterRegistered returns ctx entered into tenant id, or an error when id
	// is not registered.
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Config is what New needs; every field is required.
type Config struct {
	// DB is the handle on the database that holds telemetry's tables.
	DB *gorm.DB
	// Queue is the queue the receiver offers to.
	Queue *queue.Queue
	// Seq is telemetry's change sequence.
	Seq changeseq.Seq
	// Tenants enters the tenant of each batch and lists the tenants that
	// service-level drops and cleanup go to.
	Tenants Tenants
	// Clock dates write_failed drops, ages raw events and times the pauses.
	Clock clock.Clock
	// RawEventRetention is telemetry.Options.RawEventRetention.
	RawEventRetention time.Duration
	// CommandTextLimit is telemetry.Options.CommandTextLimit.
	CommandTextLimit int
}

func (c Config) validate() error {
	var errs []error
	for _, f := range []struct {
		missing bool
		name    string
	}{
		{c.DB == nil, "DB"},
		{c.Queue == nil, "Queue"},
		{c.Seq == nil, "Seq"},
		{c.Tenants == nil, "Tenants"},
		{c.Clock == nil, "Clock"},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("telemetry/writer: %s is required", f.name))
		}
	}
	if c.RawEventRetention <= 0 {
		errs = append(errs, errors.New("telemetry/writer: RawEventRetention must be positive"))
	}
	if c.CommandTextLimit <= 0 {
		errs = append(errs, errors.New("telemetry/writer: CommandTextLimit must be positive"))
	}
	return errors.Join(errs...)
}

// Writer writes telemetry's tables from one goroutine driven by a speed loop.
// It implements queue.Flusher and queue.Applier. Every transaction that
// changes a table bumps the change sequence after it commits. A batch whose
// write fails is dropped and counted as write_failed; drops whose own write
// fails are counted again in the next round. Its methods are safe for
// concurrent use.
type Writer struct {
	cfg  Config
	loop *loop.Loop

	batchEvents int
	pause       time.Duration
	cleanupStep int
	idleCleanup time.Duration
	// nextCleanup holds, per tenant, when it is next cleaned; only rounds touch it.
	nextCleanup map[tenant.ID]time.Time

	quit    chan struct{}
	fwd     chan struct{}
	stopped chan struct{}

	mu         sync.Mutex
	forwarding bool
	stopping   bool
	// drained is set once Stop's drain is done; later rounds write nothing.
	drained bool
	// takenEvents and doneEvents count the queue's events taken and written
	// or dropped; takes and takesDone count the rounds started and ended,
	// each of which takes the queue's drops.
	takenEvents int64
	doneEvents  int64
	takes       int64
	takesDone   int64
	jobs        []*job
	waiters     []*waiter
}

// job is one Apply call; started and canceled are guarded by Writer.mu.
type job struct {
	ctx      context.Context
	id       tenant.ID
	fn       func(ctx context.Context, tx *gorm.DB) error
	result   chan error
	started  bool
	canceled bool
}

// waiter is released once doneEvents reaches events and round take has
// ended; a drain waiter also needs every job run.
type waiter struct {
	events int64
	take   int64
	drain  bool
	done   chan error
}

// New returns a writer for cfg, or an error naming every missing or
// non-positive field. It starts nothing.
func New(cfg Config) (*Writer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	w := &Writer{
		cfg:         cfg,
		batchEvents: batchEvents,
		pause:       pause,
		cleanupStep: cleanupStep,
		idleCleanup: idleCleanup,
		nextCleanup: map[tenant.ID]time.Time{},
		quit:        make(chan struct{}),
		fwd:         make(chan struct{}),
		stopped:     make(chan struct{}),
	}
	w.loop = loop.New(w.run, loop.Options{
		Name:       "telemetry-writer",
		Interval:   interval,
		RunAtStart: true,
		Clock:      cfg.Clock,
	})
	return w, nil
}

// Start starts writing. The writer logs through log.FromContext(ctx); ending
// ctx does not stop it. A Start after Stop does nothing; a second Start
// panics.
func (w *Writer) Start(ctx context.Context) {
	w.mu.Lock()
	if w.forwarding {
		w.mu.Unlock()
		panic("telemetry/writer: Start called twice")
	}
	if w.stopping {
		w.mu.Unlock()
		return
	}
	w.forwarding = true
	w.mu.Unlock()
	go w.forward()
	w.loop.Start(ctx)
}

func (w *Writer) forward() {
	defer close(w.fwd)
	for {
		select {
		case <-w.cfg.Queue.Ready():
			w.loop.Wake()
		case <-w.quit:
			return
		}
	}
}

// Stop refuses new Flush and Apply calls, writes what the queue holds and
// runs the Apply calls already made, then stops the writer. Calls still
// waiting when it returns fail with queue.ErrStopped. It returns an error
// wrapping ctx.Err() when ctx ends first. A later or concurrent Stop waits
// for the first to return and for the writer's goroutine to exit.
func (w *Writer) Stop(ctx context.Context) error {
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		select {
		case <-w.stopped:
			return w.loop.Stop(ctx)
		case <-ctx.Done():
			return fmt.Errorf("telemetry/writer: stop: %w", ctx.Err())
		}
	}
	w.stopping = true
	defer close(w.stopped)
	var drain *waiter
	if w.forwarding {
		drain = w.addWaiterLocked(true)
	}
	forwarding := w.forwarding
	w.mu.Unlock()
	var err error
	if drain != nil {
		w.loop.Wake()
		select {
		case err = <-drain.done:
		case <-ctx.Done():
			err = fmt.Errorf("telemetry/writer: stop: %w", ctx.Err())
		}
	}
	if lerr := w.loop.Stop(ctx); err == nil {
		err = lerr
	}
	close(w.quit)
	if forwarding {
		<-w.fwd
	}
	w.release(queue.ErrStopped)
	return err
}

// release ends every waiting Flush and Apply call with err.
func (w *Writer) release(err error) {
	w.mu.Lock()
	waiters, jobs := w.waiters, w.jobs
	w.waiters, w.jobs = nil, nil
	for _, j := range jobs {
		j.canceled = true
	}
	w.mu.Unlock()
	for _, wt := range waiters {
		wt.done <- err
	}
	for _, j := range jobs {
		j.result <- err
	}
}

// Flush returns once every batch and drop offered before the call has been
// committed or counted as a write_failed drop, whatever run it belongs to.
// It returns ctx.Err() when ctx ends first and queue.ErrStopped once the
// writer is stopping.
func (w *Writer) Flush(ctx context.Context, _ ids.RunID) error {
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		return queue.ErrStopped
	}
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return err
	}
	wt := w.addWaiterLocked(false)
	w.mu.Unlock()
	w.loop.Wake()
	select {
	case err := <-wt.done:
		return err
	case <-ctx.Done():
	}
	w.mu.Lock()
	for i, o := range w.waiters {
		if o == wt {
			w.waiters = append(w.waiters[:i], w.waiters[i+1:]...)
			w.mu.Unlock()
			return ctx.Err()
		}
	}
	w.mu.Unlock()
	return <-wt.done
}

// addWaiterLocked adds a waiter for what the queue holds and what the round
// in progress took; the next round takes every drop recorded before it.
func (w *Writer) addWaiterLocked(drain bool) *waiter {
	wt := &waiter{
		events: w.takenEvents + int64(w.cfg.Queue.Len()),
		take:   w.takes + 1,
		drain:  drain,
		done:   make(chan error, 1),
	}
	w.waiters = append(w.waiters, wt)
	return wt
}

// Apply implements queue.Applier. The tenant of ctx is entered with
// Tenants.EnterRegistered, whose error Apply returns.
func (w *Writer) Apply(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return fmt.Errorf("telemetry/writer: apply: %w", tenant.ErrNoTenantInContext)
	}
	j := &job{ctx: ctx, id: id, fn: fn, result: make(chan error, 1)}
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		return queue.ErrStopped
	}
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return err
	}
	w.jobs = append(w.jobs, j)
	w.mu.Unlock()
	w.loop.Wake()
	select {
	case err := <-j.result:
		return err
	case <-ctx.Done():
	}
	w.mu.Lock()
	if !j.started && !j.canceled {
		j.canceled = true
		w.mu.Unlock()
		return ctx.Err()
	}
	w.mu.Unlock()
	return <-j.result
}

// run writes rounds until one leaves nothing waiting, pausing between them.
func (w *Writer) run(ctx context.Context) error {
	for w.round(ctx) {
		t := w.cfg.Clock.NewTimer(w.pause)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return nil
		}
	}
	return nil
}

// round writes at most a batch of the queue's events with the queue's drops,
// one cleanup step per tenant and the waiting Apply calls, then releases the
// waiters it satisfied. It reports whether work is left waiting.
func (w *Writer) round(ctx context.Context) bool {
	w.mu.Lock()
	if w.drained {
		w.mu.Unlock()
		return false
	}
	batches := w.cfg.Queue.Take(w.batchEvents)
	drops := w.cfg.Queue.TakeDrops()
	var n int64
	for _, b := range batches {
		n += int64(b.Len())
	}
	w.takenEvents += n
	w.takes++
	w.mu.Unlock()

	tenants, listed := w.listTenants(ctx)
	failed := w.write(ctx, batches, drops, tenants, listed)
	more := w.cleanup(ctx, tenants)
	w.runJobs()

	w.mu.Lock()
	defer w.mu.Unlock()
	before := w.doneEvents
	w.doneEvents += n
	w.takesDone = w.takes
	kept := w.waiters[:0]
	for _, wt := range w.waiters {
		// The write_failed drops of this round's batches are taken next round.
		if failed && wt.events > before {
			wt.take = w.takes + 1
		}
		if wt.events <= w.doneEvents && wt.take <= w.takesDone && (!wt.drain || len(w.jobs) == 0) {
			w.drained = w.drained || wt.drain
			wt.done <- nil
			continue
		}
		kept = append(kept, wt)
	}
	w.waiters = kept
	return more || w.cfg.Queue.Len() > 0 || len(w.jobs) > 0 || len(w.waiters) > 0
}

// entered is a tenant of the round and its entered context, or why it could
// not be entered.
type entered struct {
	id  tenant.ID
	ctx context.Context
	err error
}

func (w *Writer) enter(ctx context.Context, id tenant.ID) entered {
	tctx, err := w.cfg.Tenants.EnterRegistered(ctx, id)
	return entered{id: id, ctx: tctx, err: err}
}

// listTenants enters every tenant Tenants lists, in its order; the second
// result is false when listing failed.
func (w *Writer) listTenants(ctx context.Context) ([]entered, bool) {
	list, err := w.cfg.Tenants.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.FromContext(ctx).Error("telemetry writer could not list tenants", "error", errorClass(err))
		}
		return nil, false
	}
	out := make([]entered, 0, len(list))
	for _, t := range list {
		out = append(out, w.enter(ctx, t.ID))
	}
	return out, true
}

// work is what one tenant's transaction of a round writes.
type work struct {
	entered
	batches []queue.Batch
	drops   []queue.Drop
	// service holds the service-level drops written under this tenant.
	service []queue.Drop
}

// write writes batches and drops in one transaction per tenant and reports
// whether a batch failed. Service-level drops go under every listed tenant
// that could be entered; they wait for the next round when listing failed.
func (w *Writer) write(ctx context.Context, batches []queue.Batch, drops []queue.Drop, tenants []entered, listed bool) bool {
	var order []*work
	byID := map[tenant.ID]*work{}
	get := func(id tenant.ID) *work {
		if wk, ok := byID[id]; ok {
			return wk
		}
		wk := &work{entered: entered{id: id}}
		byID[id] = wk
		order = append(order, wk)
		return wk
	}
	for _, b := range batches {
		wk := get(b.Tenant)
		wk.batches = append(wk.batches, b)
	}
	var service []queue.Drop
	for _, d := range drops {
		if d.Tenant != "" {
			wk := get(d.Tenant)
			wk.drops = append(wk.drops, d)
			continue
		}
		// A run belongs to one tenant; marking it under every tenant would
		// give it a row in each.
		d.Run = ""
		service = append(service, d)
	}
	placed := false
	for _, t := range tenants {
		if t.err == nil && len(service) > 0 {
			get(t.id).service = service
			placed = true
		}
		if wk, ok := byID[t.id]; ok {
			wk.entered = t
		}
	}
	switch {
	case !listed:
		for _, d := range service {
			w.cfg.Queue.RecordDrop(d)
		}
	case !placed:
		for _, d := range service {
			logDrop(ctx, "", d)
		}
	}
	if listed {
		w.discardUnlisted(ctx, order, tenants)
	}
	failed := false
	for _, wk := range order {
		if len(wk.batches) == 0 && len(wk.drops) == 0 && len(wk.service) == 0 {
			continue
		}
		if wk.ctx == nil && wk.err == nil {
			wk.entered = w.enter(ctx, wk.id)
		}
		if w.writeTenant(ctx, wk) {
			failed = true
		}
	}
	return failed
}

// discardUnlisted drops the drop counts of tenants the roster does not list:
// they can never be entered, so the counts have nowhere to be stored and are
// only logged, once.
func (w *Writer) discardUnlisted(ctx context.Context, order []*work, tenants []entered) {
	for _, wk := range order {
		if len(wk.drops) == 0 || slices.ContainsFunc(tenants, func(t entered) bool { return t.id == wk.id }) {
			continue
		}
		for _, d := range wk.drops {
			log.FromContext(ctx).Error("telemetry writer discarded drop counts of a tenant that is not listed",
				"tenant", wk.id, "run", d.Run, "day", d.Day.UTC().Format(time.DateOnly),
				"reason", d.Reason, "count", d.Count)
		}
		wk.drops = nil
	}
}

// writeTenant writes one tenant's work in one transaction, each batch in a
// savepoint of its own so that a failing batch drops only itself, and
// reports whether a batch failed.
func (w *Writer) writeTenant(ctx context.Context, wk *work) bool {
	drops := append(append([]queue.Drop(nil), wk.drops...), wk.service...)
	failed := map[int]error{}
	var dropsErr error
	err := wk.err
	if err == nil {
		err = db.Transact(wk.ctx, w.cfg.DB, func(ctx context.Context, tx *gorm.DB) error {
			for i, b := range wk.batches {
				berr := db.Transact(ctx, tx, func(ctx context.Context, tx *gorm.DB) error {
					_, aerr := store.ApplyBatch(ctx, tx, b, w.cfg.CommandTextLimit)
					return aerr
				})
				if berr != nil {
					failed[i] = berr
				}
			}
			if len(drops) > 0 {
				dropsErr = db.Transact(ctx, tx, func(ctx context.Context, tx *gorm.DB) error {
					return store.ApplyDrops(ctx, tx, drops)
				})
			}
			if len(failed) == len(wk.batches) && (len(drops) == 0 || dropsErr != nil) {
				return nil
			}
			return changeseq.BumpAfterCommit(ctx, w.cfg.Seq)
		})
	}
	if err != nil {
		dropsErr = err
		for i := range wk.batches {
			failed[i] = err
		}
	}
	logger := log.FromContext(ctx)
	for i, b := range wk.batches {
		ferr, ok := failed[i]
		if !ok {
			continue
		}
		logger.Error("telemetry writer dropped a batch it could not write",
			"tenant", b.Tenant, "run", b.Run, "events", b.Len(), "error", errorClass(ferr))
		w.cfg.Queue.RecordDrop(queue.Drop{
			Tenant: b.Tenant, Run: b.Run, Day: w.cfg.Clock.Now(),
			Reason: telemetry.DropWriteFailed, Count: int64(b.Len()),
		})
	}
	if len(drops) == 0 {
		return len(failed) > 0
	}
	if dropsErr != nil {
		logger.Error("telemetry writer could not write drop counts; they wait for the next round",
			"tenant", wk.id, "error", errorClass(dropsErr))
		for _, d := range drops {
			d.Tenant = wk.id
			w.cfg.Queue.RecordDrop(d)
		}
		return len(failed) > 0
	}
	for _, d := range drops {
		logDrop(ctx, wk.id, d)
	}
	return len(failed) > 0
}

// classes are the error classes logged in place of an error's text, which
// may carry the words of speed or the database driver, host paths among
// them, while sessions can read the service log.
var classes = []struct {
	err  error
	name string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{store.ErrOverflow, "counter overflow"},
	{tenant.ErrInvalidTenant, "invalid tenant"},
	{tenant.ErrTenantDeleted, "tenant deleted"},
}

// errorClass names the class of err for a log record, never its text.
func errorClass(err error) string {
	for _, c := range classes {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
}

func logDrop(ctx context.Context, id tenant.ID, d queue.Drop) {
	log.FromContext(ctx).Warn("telemetry dropped", "tenant", id, "run", d.Run,
		"day", d.Day.UTC().Format(time.DateOnly), "reason", d.Reason, "count", d.Count)
}

// cleanup deletes one step of expired raw events per tenant and reports
// whether a step was full, so that more may be waiting. A tenant whose step
// deleted nothing is left alone for idleCleanup.
func (w *Writer) cleanup(ctx context.Context, tenants []entered) bool {
	before := w.cfg.Clock.Now().Add(-w.cfg.RawEventRetention)
	more := false
	for _, t := range tenants {
		if t.err != nil {
			continue
		}
		if next, ok := w.nextCleanup[t.id]; ok && w.cfg.Clock.Now().Before(next) {
			continue
		}
		deleted := 0
		err := db.Transact(t.ctx, w.cfg.DB, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			deleted, err = store.DeleteExpired(ctx, tx, before, w.cleanupStep)
			if err != nil || deleted == 0 {
				return err
			}
			return changeseq.BumpAfterCommit(ctx, w.cfg.Seq)
		})
		if err != nil {
			if ctx.Err() == nil {
				log.FromContext(ctx).Error("telemetry writer could not clean up raw events",
					"tenant", t.id, "error", errorClass(err))
			}
			continue
		}
		if deleted >= w.cleanupStep {
			more = true
		}
		if deleted == 0 {
			w.nextCleanup[t.id] = w.cfg.Clock.Now().Add(w.idleCleanup)
		} else {
			delete(w.nextCleanup, t.id)
		}
	}
	return more
}

// runJobs runs, in order, the Apply calls waiting when it starts.
func (w *Writer) runJobs() {
	w.mu.Lock()
	var ready []*job
	for _, j := range w.jobs {
		if !j.canceled {
			j.started = true
			ready = append(ready, j)
		}
	}
	w.jobs = nil
	w.mu.Unlock()
	for _, j := range ready {
		j.result <- w.runJob(j)
	}
}

func (w *Writer) runJob(j *job) (err error) {
	if err = j.ctx.Err(); err != nil {
		return err
	}
	ctx, err := w.cfg.Tenants.EnterRegistered(j.ctx, j.id)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("telemetry/writer: apply function panicked: %v", p)
		}
	}()
	return db.Transact(ctx, w.cfg.DB, func(ctx context.Context, tx *gorm.DB) error {
		if berr := changeseq.BumpAfterCommit(ctx, w.cfg.Seq); berr != nil {
			return berr
		}
		return j.fn(ctx, tx)
	})
}
