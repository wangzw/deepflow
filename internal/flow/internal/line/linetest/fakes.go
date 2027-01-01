// Package linetest holds doubles of the processing line's seams for tests:
// a scripted Router and Loader, and a LedgerWriter, RecordWriter,
// ActionRecorder, Preparer, Checker and ActionWaker that record what they are
// given.
//
// The LedgerWriter, RecordWriter and ActionRecorder take a call made in a
// transaction of speed's db.Transact and keep it only once that transaction
// has committed, so a step that rolls back leaves nothing in them; a call
// with a ctx from no transaction fails with db.AfterCommit's error. Every
// double is safe for concurrent use.
package linetest

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	_ line.Router         = (*Router)(nil)
	_ line.Loader         = (*Loader)(nil)
	_ line.RecordWriter   = (*RecordWriter)(nil)
	_ line.ActionRecorder = (*ActionRecorder)(nil)
	_ line.Preparer       = (*Preparer)(nil)
	_ line.Checker        = (*Checker)(nil)
	_ line.ActionWaker    = (*ActionWaker)(nil)
)

// committed keeps the values added in a transaction once it commits.
type committed[T any] struct {
	mu   sync.Mutex
	list []T
}

func (c *committed[T]) add(ctx context.Context, vs ...T) error {
	return db.AfterCommit(ctx, func(context.Context) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.list = append(c.list, vs...)
	})
}

func (c *committed[T]) all() []T {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.list)
}

// Router routes with Func; a nil Func routes nothing.
type Router struct {
	Func func(ctx context.Context, tx *gorm.DB, in core.Input) ([]core.Route, error)
}

// Route returns what Func returns.
func (r *Router) Route(ctx context.Context, tx *gorm.DB, in core.Input) ([]core.Route, error) {
	if r.Func == nil {
		return nil, nil
	}
	return r.Func(ctx, tx, in)
}

// Load is one call of Loader.Load and the snapshot it returned.
type Load struct {
	Project  ids.ProjectID
	Scope    core.Scope
	Now      time.Time
	Snapshot *core.Snapshot
}

// Loader loads with Func, or returns an empty snapshot of the project when
// Func is nil, and keeps every call at once.
type Loader struct {
	Func func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error)

	mu    sync.Mutex
	loads []Load
}

// Load returns the snapshot, or Func's error.
func (l *Loader) Load(ctx context.Context, tx *gorm.DB, project ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
	s := &core.Snapshot{Project: project, Now: now}
	if l.Func != nil {
		var err error
		if s, err = l.Func(ctx, tx, project, scope, now); err != nil {
			return nil, err
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.loads = append(l.loads, Load{Project: project, Scope: scope, Now: now, Snapshot: s})
	return s, nil
}

// Loads returns the calls that returned a snapshot, in order.
func (l *Loader) Loads() []Load {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.loads)
}

// LedgerWriter writes to the ledger for porttest.Ledger's WriteFunc: Func
// gives each write's result, an applied write with no change when Func is
// nil, and the writes are kept once committed.
type LedgerWriter struct {
	Func func(w port.LedgerWrite) (port.WriteResult, error)

	writes committed[port.LedgerWrite]
}

// Write returns w's result and keeps w.
func (l *LedgerWriter) Write(ctx context.Context, _ *gorm.DB, w port.LedgerWrite) (port.WriteResult, error) {
	r := port.WriteResult{Applied: true}
	if l.Func != nil {
		var err error
		if r, err = l.Func(w); err != nil {
			return port.WriteResult{}, err
		}
	}
	return r, l.writes.add(ctx, w)
}

// Writes returns the committed writes in order.
func (l *LedgerWriter) Writes() []port.LedgerWrite { return l.writes.all() }

// Write is one flow write a RecordWriter kept, with the instant it was given.
type Write struct {
	Project ids.ProjectID
	Write   core.FlowWrite
	At      time.Time
}

// RecordWriter keeps the flow writes it is given once committed.
type RecordWriter struct {
	writes committed[Write]
}

// Write keeps w and at.
func (r *RecordWriter) Write(ctx context.Context, _ *gorm.DB, project ids.ProjectID, w core.FlowWrite, at time.Time) error {
	return r.writes.add(ctx, Write{Project: project, Write: w, At: at})
}

// Writes returns the committed writes in order.
func (r *RecordWriter) Writes() []Write { return r.writes.all() }

// Prune is one call of ActionRecorder.PruneActions.
type Prune struct {
	Project ids.ProjectID
	Before  time.Time
}

// ActionRecorder keeps the actions it records, finishes and updates, and the
// prunes it is asked for, once committed. FinishFunc decides whether Finish
// finishes; with a nil FinishFunc nothing is finished. PruneActions deletes
// nothing and returns 0.
type ActionRecorder struct {
	FinishFunc func(in core.Input) (bool, error)

	actions  committed[core.Action]
	finished committed[core.ActionRef]
	updates  committed[core.ActionWrite]
	prunes   committed[Prune]
}

// Record keeps actions.
func (r *ActionRecorder) Record(ctx context.Context, _ *gorm.DB, actions []core.Action, _ time.Time) error {
	return r.actions.add(ctx, actions...)
}

// Finish keeps the action whose result in is when FinishFunc finishes it.
func (r *ActionRecorder) Finish(ctx context.Context, _ *gorm.DB, in core.Input, _ time.Time) (bool, error) {
	res, ok := in.Payload.(core.ActionResultInput)
	if !ok || r.FinishFunc == nil {
		return false, nil
	}
	done, err := r.FinishFunc(in)
	if err == nil && done {
		err = r.finished.add(ctx, res.Action)
	}
	return done && err == nil, err
}

// Update keeps w.
func (r *ActionRecorder) Update(ctx context.Context, _ *gorm.DB, w core.ActionWrite, _ time.Time) error {
	return r.updates.add(ctx, w)
}

// PruneActions keeps the prune of project before before.
func (r *ActionRecorder) PruneActions(ctx context.Context, _ *gorm.DB, project ids.ProjectID, before time.Time) (int, error) {
	return 0, r.prunes.add(ctx, Prune{Project: project, Before: before})
}

// Actions returns the committed recorded actions in order.
func (r *ActionRecorder) Actions() []core.Action { return r.actions.all() }

// Finished returns the committed finished actions in order.
func (r *ActionRecorder) Finished() []core.ActionRef { return r.finished.all() }

// Updates returns the committed action writes in order.
func (r *ActionRecorder) Updates() []core.ActionWrite { return r.updates.all() }

// Prunes returns the committed prunes in order.
func (r *ActionRecorder) Prunes() []Prune { return r.prunes.all() }

// Preparer prepares with Func, or returns the input as it is when Func is
// nil, and keeps every input it is given at once.
type Preparer struct {
	Func func(ctx context.Context, in core.Input) (core.Input, error)

	mu     sync.Mutex
	inputs []core.Input
}

// Prepare returns what Func returns.
func (p *Preparer) Prepare(ctx context.Context, in core.Input) (core.Input, error) {
	p.mu.Lock()
	p.inputs = append(p.inputs, in)
	p.mu.Unlock()
	if p.Func == nil {
		return in, nil
	}
	return p.Func(ctx, in)
}

// Inputs returns the inputs Prepare was given, in order.
func (p *Preparer) Inputs() []core.Input {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.inputs)
}

// Check is one call of Checker.Check.
type Check struct {
	Tx       *gorm.DB
	Snapshot *core.Snapshot
	Input    core.Input
}

// Checker checks with Func, or returns the input as it is when Func is nil,
// and keeps every call at once.
type Checker struct {
	Func func(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, in core.Input) (core.Input, error)

	mu    sync.Mutex
	calls []Check
}

// Check returns what Func returns.
func (c *Checker) Check(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, in core.Input) (core.Input, error) {
	c.mu.Lock()
	c.calls = append(c.calls, Check{Tx: tx, Snapshot: pre, Input: in})
	c.mu.Unlock()
	if c.Func == nil {
		return in, nil
	}
	return c.Func(ctx, tx, pre, in)
}

// Calls returns the calls of Check, in order.
func (c *Checker) Calls() []Check {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls)
}

// ActionWaker counts its wakes.
type ActionWaker struct {
	wakes atomic.Int64
}

// Wake counts one wake.
func (w *ActionWaker) Wake() { w.wakes.Add(1) }

// Wakes returns how many times Wake ran.
func (w *ActionWaker) Wakes() int { return int(w.wakes.Load()) }
