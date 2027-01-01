// Package reconciletest holds the test doubles of package reconcile: a
// programmable Service, fakes of every port, an Elapsed over an explicit list
// of periods, and a builder of small Snapshots.
package reconciletest

import (
	"context"
	"sync"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var (
	_ reconcile.Service = (*FakeService)(nil)
	_ changeseq.Seq     = (*FakeService)(nil)
)

// ServiceCall is one call made to a FakeService. Only the arguments of the
// method that was called are set.
type ServiceCall struct {
	Method string
	// TxNil reports whether the call passed a nil transaction.
	TxNil  bool
	Query  reconcile.RecordQuery
	After  reconcile.Position
	Limit  int
	Key    reconcile.CauseKey
	Reason string
}

// FakeService implements reconcile.Service. Each method returns the result
// and error set in its fields and records the call. The zero value is ready
// to use. Set the result fields before the fake is used concurrently.
type FakeService struct {
	CurrentResult      reconcile.CurrentAnomalies
	CurrentErr         error
	WaitingUnitsResult reconcile.WaitingUnits
	WaitingUnitsErr    error
	RecordsResult      reconcile.RecordPage
	RecordsErr         error
	RecordsSinceResult reconcile.RecordChanges
	RecordsSinceErr    error
	LastPositionResult reconcile.Position
	LastPositionErr    error
	MarkKnownResult    reconcile.MarkKnownResult
	MarkKnownErr       error

	mu      sync.Mutex
	calls   []ServiceCall
	seq     uint64
	changed chan struct{}
}

// Calls returns the calls made so far, in order.
func (f *FakeService) Calls() []ServiceCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ServiceCall(nil), f.calls...)
}

func (f *FakeService) record(c ServiceCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}

// Current returns CurrentResult and CurrentErr.
func (f *FakeService) Current(_ context.Context, tx *gorm.DB) (reconcile.CurrentAnomalies, error) {
	f.record(ServiceCall{Method: "Current", TxNil: tx == nil})
	return f.CurrentResult, f.CurrentErr
}

// WaitingUnits returns WaitingUnitsResult and WaitingUnitsErr.
func (f *FakeService) WaitingUnits(_ context.Context, tx *gorm.DB) (reconcile.WaitingUnits, error) {
	f.record(ServiceCall{Method: "WaitingUnits", TxNil: tx == nil})
	return f.WaitingUnitsResult, f.WaitingUnitsErr
}

// Records returns RecordsResult and RecordsErr.
func (f *FakeService) Records(_ context.Context, tx *gorm.DB, q reconcile.RecordQuery) (reconcile.RecordPage, error) {
	f.record(ServiceCall{Method: "Records", TxNil: tx == nil, Query: q})
	return f.RecordsResult, f.RecordsErr
}

// RecordsSince returns RecordsSinceResult and RecordsSinceErr.
func (f *FakeService) RecordsSince(_ context.Context, tx *gorm.DB, after reconcile.Position, limit int) (reconcile.RecordChanges, error) {
	f.record(ServiceCall{Method: "RecordsSince", TxNil: tx == nil, After: after, Limit: limit})
	return f.RecordsSinceResult, f.RecordsSinceErr
}

// LastPosition returns LastPositionResult and LastPositionErr.
func (f *FakeService) LastPosition(_ context.Context, tx *gorm.DB) (reconcile.Position, error) {
	f.record(ServiceCall{Method: "LastPosition", TxNil: tx == nil})
	return f.LastPositionResult, f.LastPositionErr
}

// MarkKnown returns MarkKnownResult and MarkKnownErr.
func (f *FakeService) MarkKnown(_ context.Context, key reconcile.CauseKey, reason string) (reconcile.MarkKnownResult, error) {
	f.record(ServiceCall{Method: "MarkKnown", TxNil: true, Key: key, Reason: reason})
	return f.MarkKnownResult, f.MarkKnownErr
}

// ChangeSeq returns the current sequence, which starts at zero.
func (f *FakeService) ChangeSeq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

// WaitChange returns the sequence at once when it is greater than seen and
// otherwise after the next Bump. It returns ctx.Err() when ctx ends first.
func (f *FakeService) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		f.mu.Lock()
		if f.seq > seen {
			seq := f.seq
			f.mu.Unlock()
			return seq, nil
		}
		if f.changed == nil {
			f.changed = make(chan struct{})
		}
		ch := f.changed
		f.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// Bump increments the sequence and wakes every waiter. It is not part of
// reconcile.Service.
func (f *FakeService) Bump() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}
