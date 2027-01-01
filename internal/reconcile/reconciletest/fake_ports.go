package reconciletest

import (
	"context"
	"sync"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var (
	_ reconcile.FlowSource     = (*FakeFlow)(nil)
	_ reconcile.LedgerSource   = (*FakeLedger)(nil)
	_ reconcile.AgentSource    = (*FakeAgent)(nil)
	_ reconcile.TrainSource    = (*FakeTrain)(nil)
	_ reconcile.ExternalSource = (*FakeExternal)(nil)
	_ reconcile.StallSource    = (*FakeStallSource)(nil)
	_ reconcile.SandboxSource  = (*FakeSandboxes)(nil)
	_ reconcile.StallSink      = (*FakeStallSink)(nil)
)

// txLog records the transaction each call of a port received.
type txLog struct {
	mu  sync.Mutex
	txs []*gorm.DB
}

func (l *txLog) record(tx *gorm.DB) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.txs = append(l.txs, tx)
}

// Txs returns the transaction of every call so far, in order; a call made
// with a nil transaction contributes nil.
func (l *txLog) Txs() []*gorm.DB {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*gorm.DB(nil), l.txs...)
}

// FakeFlow implements reconcile.FlowSource.
type FakeFlow struct {
	txLog
	Result reconcile.FlowFacts
	Err    error
}

// Facts returns Result and Err.
func (f *FakeFlow) Facts(_ context.Context, tx *gorm.DB) (reconcile.FlowFacts, error) {
	f.record(tx)
	return f.Result, f.Err
}

// FakeLedger implements reconcile.LedgerSource.
type FakeLedger struct {
	txLog
	Result           reconcile.LedgerFacts
	Err              error
	UnprocessedItems []reconcile.Object
	UnprocessedErr   error

	mu        sync.Mutex
	positions []reconcile.Positions
}

// Facts returns Result and Err.
func (f *FakeLedger) Facts(_ context.Context, tx *gorm.DB) (reconcile.LedgerFacts, error) {
	f.record(tx)
	return f.Result, f.Err
}

// Unprocessed records the positions and returns UnprocessedItems and UnprocessedErr.
func (f *FakeLedger) Unprocessed(_ context.Context, tx *gorm.DB, p reconcile.Positions) ([]reconcile.Object, error) {
	f.record(tx)
	f.mu.Lock()
	f.positions = append(f.positions, p)
	f.mu.Unlock()
	return f.UnprocessedItems, f.UnprocessedErr
}

// Positions returns the positions of every Unprocessed call so far.
func (f *FakeLedger) Positions() []reconcile.Positions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]reconcile.Positions(nil), f.positions...)
}

// FakeAgent implements reconcile.AgentSource.
type FakeAgent struct {
	txLog
	Result           reconcile.AgentFacts
	Err              error
	UnprocessedItems []reconcile.Object
	UnprocessedErr   error

	mu        sync.Mutex
	positions []reconcile.Positions
	sandboxes [][]ids.SandboxID
}

// Facts records the sandbox ids and returns Result and Err.
func (f *FakeAgent) Facts(_ context.Context, tx *gorm.DB, sandboxes []ids.SandboxID) (reconcile.AgentFacts, error) {
	f.record(tx)
	f.mu.Lock()
	f.sandboxes = append(f.sandboxes, sandboxes)
	f.mu.Unlock()
	return f.Result, f.Err
}

// Sandboxes returns the sandbox ids of every Facts call so far.
func (f *FakeAgent) Sandboxes() [][]ids.SandboxID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]ids.SandboxID(nil), f.sandboxes...)
}

// Unprocessed records the positions and returns UnprocessedItems and UnprocessedErr.
func (f *FakeAgent) Unprocessed(_ context.Context, tx *gorm.DB, p reconcile.Positions) ([]reconcile.Object, error) {
	f.record(tx)
	f.mu.Lock()
	f.positions = append(f.positions, p)
	f.mu.Unlock()
	return f.UnprocessedItems, f.UnprocessedErr
}

// Positions returns the positions of every Unprocessed call so far.
func (f *FakeAgent) Positions() []reconcile.Positions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]reconcile.Positions(nil), f.positions...)
}

// FakeTrain implements reconcile.TrainSource.
type FakeTrain struct {
	txLog
	Result           reconcile.TrainFacts
	Err              error
	UnprocessedItems []reconcile.Object
	UnprocessedErr   error

	mu        sync.Mutex
	positions []reconcile.Positions
}

// Facts returns Result and Err.
func (f *FakeTrain) Facts(_ context.Context, tx *gorm.DB) (reconcile.TrainFacts, error) {
	f.record(tx)
	return f.Result, f.Err
}

// Unprocessed records the positions and returns UnprocessedItems and UnprocessedErr.
func (f *FakeTrain) Unprocessed(_ context.Context, tx *gorm.DB, p reconcile.Positions) ([]reconcile.Object, error) {
	f.record(tx)
	f.mu.Lock()
	f.positions = append(f.positions, p)
	f.mu.Unlock()
	return f.UnprocessedItems, f.UnprocessedErr
}

// Positions returns the positions of every Unprocessed call so far.
func (f *FakeTrain) Positions() []reconcile.Positions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]reconcile.Positions(nil), f.positions...)
}

// FakeExternal implements reconcile.ExternalSource.
type FakeExternal struct {
	txLog
	Result reconcile.ExternalFacts
	Err    error

	mu        sync.Mutex
	positions []reconcile.Positions
}

// Facts records the positions and returns Result and Err.
func (f *FakeExternal) Facts(_ context.Context, tx *gorm.DB, changesAfter reconcile.Positions) (reconcile.ExternalFacts, error) {
	f.record(tx)
	f.mu.Lock()
	f.positions = append(f.positions, changesAfter)
	f.mu.Unlock()
	return f.Result, f.Err
}

// Positions returns the positions of every Facts call so far.
func (f *FakeExternal) Positions() []reconcile.Positions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]reconcile.Positions(nil), f.positions...)
}

// FakeStallSource implements reconcile.StallSource.
type FakeStallSource struct {
	txLog
	Result []reconcile.StallFact
	Err    error
}

// Stalls returns Result and Err.
func (f *FakeStallSource) Stalls(_ context.Context, tx *gorm.DB) ([]reconcile.StallFact, error) {
	f.record(tx)
	return f.Result, f.Err
}

// FakeSandboxes implements reconcile.SandboxSource. It takes no transaction.
type FakeSandboxes struct {
	// Sandboxes is what List returns while the backend is reachable.
	Sandboxes []reconcile.SandboxFact
	// Unreachable makes List return reconcile.ErrSandboxBackendUnreachable.
	Unreachable bool
	// ListErr is returned by List when the backend is reachable.
	ListErr error
	// DestroyErr is returned by Destroy, after the id is recorded.
	DestroyErr error

	mu        sync.Mutex
	destroyed []ids.SandboxID
}

// List returns the sandboxes, or the unreachable error, or ListErr.
func (f *FakeSandboxes) List(context.Context) ([]reconcile.SandboxFact, error) {
	if f.Unreachable {
		return nil, reconcile.ErrSandboxBackendUnreachable
	}
	if f.ListErr != nil {
		return nil, f.ListErr
	}
	return f.Sandboxes, nil
}

// Destroy records the id and returns DestroyErr.
func (f *FakeSandboxes) Destroy(_ context.Context, id ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.destroyed = append(f.destroyed, id)
	return f.DestroyErr
}

// Destroyed returns the ids passed to Destroy, in order.
func (f *FakeSandboxes) Destroyed() []ids.SandboxID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ids.SandboxID(nil), f.destroyed...)
}

// StallCall is one proposal or clear of a stall.
type StallCall struct {
	Run       ids.RunID
	Situation reconcile.Situation
}

// FakeStallSink implements reconcile.StallSink.
type FakeStallSink struct {
	// ProposeErr and ClearErr are returned after the call is recorded.
	ProposeErr error
	ClearErr   error

	mu        sync.Mutex
	proposals []StallCall
	clears    []StallCall
}

// ProposeStall records the proposal and returns ProposeErr.
func (f *FakeStallSink) ProposeStall(_ context.Context, run ids.RunID, s reconcile.Situation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.proposals = append(f.proposals, StallCall{Run: run, Situation: s})
	return f.ProposeErr
}

// ClearStall records the clear and returns ClearErr.
func (f *FakeStallSink) ClearStall(_ context.Context, run ids.RunID, s reconcile.Situation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clears = append(f.clears, StallCall{Run: run, Situation: s})
	return f.ClearErr
}

// Proposals returns the proposals so far, in order.
func (f *FakeStallSink) Proposals() []StallCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]StallCall(nil), f.proposals...)
}

// Clears returns the clears so far, in order.
func (f *FakeStallSink) Clears() []StallCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]StallCall(nil), f.clears...)
}
