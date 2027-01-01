package intake_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var _ intake.LiveOutputs = (*liveFake)(nil)

// liveCall is one call liveFake received.
type liveCall struct {
	Run    ids.RunID
	From   int64
	Wait   bool
	Tenant tenant.ID
}

type liveFakeRun struct {
	items    []intake.LiveItem
	ended    bool
	empty    bool
	fail     error
	inFlight int
	returned int64
}

// liveFake is a LiveOutputs whose runs get items, an end, an empty answer or
// a failure from the test. It records every call, counts calls for a run that
// overlap and answers that repeat an item position already returned.
type liveFake struct {
	mu       sync.Mutex
	runs     map[ids.RunID]*liveFakeRun
	calls    []liveCall
	overlaps int
	repeats  int
	changed  chan struct{}
}

func newLiveFake() *liveFake {
	return &liveFake{runs: map[ids.RunID]*liveFakeRun{}, changed: make(chan struct{})}
}

// LiveOutput answers with every item of run from position from; with wait
// and nothing to answer it blocks until the test adds items, ends the run,
// asks for an empty answer or a failure, or ctx ends.
func (f *liveFake) LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (intake.LiveBatch, error) {
	id, _ := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runLocked(run)
	f.calls = append(f.calls, liveCall{Run: run, From: from, Wait: wait, Tenant: id})
	if r.inFlight > 0 {
		f.overlaps++
	}
	r.inFlight++
	defer func() { r.inFlight-- }()
	for {
		if err := r.fail; err != nil {
			r.fail = nil
			return intake.LiveBatch{}, err
		}
		if r.empty {
			r.empty = false
			return intake.LiveBatch{Next: from}, nil
		}
		n := int64(len(r.items))
		if from < n || r.ended || !wait {
			var items []intake.LiveItem
			if from < n {
				items = slices.Clone(r.items[from:])
				if from < r.returned {
					f.repeats++
				}
				r.returned = n
			}
			return intake.LiveBatch{Items: items, Next: max(from, n), Ended: r.ended}, nil
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
			f.mu.Lock()
		case <-ctx.Done():
			f.mu.Lock()
			return intake.LiveBatch{}, ctx.Err()
		}
	}
}

func (f *liveFake) runLocked(run ids.RunID) *liveFakeRun {
	r := f.runs[run]
	if r == nil {
		r = &liveFakeRun{}
		f.runs[run] = r
	}
	return r
}

func (f *liveFake) update(run ids.RunID, fn func(r *liveFakeRun)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f.runLocked(run))
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *liveFake) add(run ids.RunID, items ...intake.LiveItem) {
	f.update(run, func(r *liveFakeRun) { r.items = append(r.items, items...) })
}

func (f *liveFake) end(run ids.RunID) {
	f.update(run, func(r *liveFakeRun) { r.ended = true })
}

// emptyBatch makes the next answer for run an empty batch that has not ended.
func (f *liveFake) emptyBatch(run ids.RunID) {
	f.update(run, func(r *liveFakeRun) { r.empty = true })
}

// failNext makes the next answer for run, or the one it is blocked in, fail
// with err.
func (f *liveFake) failNext(run ids.RunID, err error) {
	f.update(run, func(r *liveFakeRun) { r.fail = err })
}

func (f *liveFake) callsOf(run ids.RunID) []liveCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var calls []liveCall
	for _, c := range f.calls {
		if c.Run == run {
			calls = append(calls, c)
		}
	}
	return calls
}

func (f *liveFake) anomalies() (overlaps, repeats int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.overlaps, f.repeats
}

// liveBumps counts Bump calls.
type liveBumps struct {
	n atomic.Int64
}

func (b *liveBumps) Bump() { b.n.Add(1) }

func (b *liveBumps) count() int64 { return b.n.Load() }

// liveWait fails the test unless cond holds within five seconds.
func liveWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// liveWaitDone fails the test unless done is closed within five seconds.
func liveWaitDone(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}
