// Package telemetrytest holds test doubles for the public interfaces of
// telemetry.
//
// Fake is an in-memory telemetry.Reads filled by script calls: SetCommands,
// SetRunDetail, SetDropCounts, CompleteOnFetch and FailNext. Every script
// call and every completion it models raises the change sequence. Calls
// returns every read made. FakeFlusher is a queue.Flusher that records the
// runs flushed; SetError scripts its result.
//
// Fake does not check that the ctx of a read carries a tenant.
package telemetrytest

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

var (
	_ telemetry.Reads  = (*Fake)(nil)
	_ queue.Flusher    = (*FakeFlusher)(nil)
	_ changeseq.Waiter = (*Fake)(nil)
)

// Read method names as recorded in Call.Method.
const (
	MethodCommandRecords = "CommandRecords"
	MethodRunDetail      = "RunDetail"
	MethodRunDetails     = "RunDetails"
	MethodDropCounts     = "DropCounts"
)

// Call is one read made on a Fake.
type Call struct {
	Method string
	// Runs is the runs argument; RunDetail records its single run.
	Runs []ids.RunID
	// From and To are the arguments of DropCounts.
	From, To time.Time
	// HasTx is true when a non-nil transaction was passed.
	HasTx bool
}

// Fake is a scripted telemetry.Reads, safe for concurrent use.
type Fake struct {
	mu       sync.Mutex
	seq      uint64
	changed  chan struct{}
	commands map[ids.RunID]telemetry.RunCommands
	finals   map[ids.RunID]telemetry.RunCommands
	details  map[ids.RunID]telemetry.RunDetail
	drops    []telemetry.DropCount
	failNext error
	calls    []Call
}

// NewFake returns an empty Fake with change sequence zero.
func NewFake() *Fake {
	return &Fake{
		changed:  make(chan struct{}),
		commands: map[ids.RunID]telemetry.RunCommands{},
		finals:   map[ids.RunID]telemetry.RunCommands{},
		details:  map[ids.RunID]telemetry.RunDetail{},
	}
}

// bump raises the sequence and wakes every waiter. The caller holds f.mu.
func (f *Fake) bump() {
	f.seq++
	close(f.changed)
	f.changed = make(chan struct{})
}

// SetCommands scripts the command record of rc.Run, replacing an earlier one
// and dropping a pending CompleteOnFetch for the run.
func (f *Fake) SetCommands(rc telemetry.RunCommands) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commands[rc.Run] = cloneCommands(rc)
	delete(f.finals, rc.Run)
	f.bump()
}

// CompleteOnFetch scripts that the first CommandRecords naming run returns
// the commands as scripted (normally in state pending) and every later one
// returns final. The switch models the on-the-spot completion, so it raises
// the change sequence. The run must have been scripted with SetCommands.
func (f *Fake) CompleteOnFetch(run ids.RunID, final telemetry.RunCommands) {
	f.mu.Lock()
	defer f.mu.Unlock()
	final.Run = run
	f.finals[run] = cloneCommands(final)
	f.bump()
}

// SetRunDetail scripts the detail of d.Run.
func (f *Fake) SetRunDetail(d telemetry.RunDetail) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.details[d.Run] = cloneDetail(d)
	f.bump()
}

// SetDropCounts scripts the drop counts, replacing earlier ones.
func (f *Fake) SetDropCounts(counts ...telemetry.DropCount) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drops = slices.Clone(counts)
	f.bump()
}

// FailNext makes the next read, of any method, return err. It does not raise
// the change sequence.
func (f *Fake) FailNext(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext = err
}

// Calls returns a copy of every read made so far, oldest first.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Call, len(f.calls))
	for i, c := range f.calls {
		c.Runs = slices.Clone(c.Runs)
		out[i] = c
	}
	return out
}

// ChangeSeq implements changeseq.Waiter.
func (f *Fake) ChangeSeq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

// WaitChange implements changeseq.Waiter.
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		f.mu.Lock()
		if f.seq > seen {
			s := f.seq
			f.mu.Unlock()
			return s, nil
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

// begin records the call and returns the scripted failure, if any. The caller
// holds f.mu.
func (f *Fake) begin(c Call) error {
	f.calls = append(f.calls, c)
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		return err
	}
	return nil
}

// CommandRecords implements telemetry.Reads.
func (f *Fake) CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(Call{Method: MethodCommandRecords, Runs: slices.Clone(runs)}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[ids.RunID]telemetry.RunCommands, len(runs))
	completed := false
	for _, run := range runs {
		if _, done := out[run]; done {
			continue
		}
		rc, ok := f.commands[run]
		if !ok {
			continue
		}
		out[run] = sortedCommands(rc)
		if final, ok := f.finals[run]; ok {
			f.commands[run] = final
			delete(f.finals, run)
			completed = true
		}
	}
	if completed {
		f.bump()
	}
	return out, nil
}

// RunDetail implements telemetry.Reads.
func (f *Fake) RunDetail(ctx context.Context, tx *gorm.DB, run ids.RunID) (telemetry.RunDetail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(Call{Method: MethodRunDetail, Runs: []ids.RunID{run}, HasTx: tx != nil}); err != nil {
		return telemetry.RunDetail{}, err
	}
	if err := ctx.Err(); err != nil {
		return telemetry.RunDetail{}, err
	}
	d, ok := f.details[run]
	if !ok {
		return telemetry.RunDetail{}, telemetry.ErrUnknownRun
	}
	return cloneDetail(d), nil
}

// RunDetails implements telemetry.Reads.
func (f *Fake) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunDetail, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(Call{Method: MethodRunDetails, Runs: slices.Clone(runs), HasTx: tx != nil}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[ids.RunID]telemetry.RunDetail, len(runs))
	for _, run := range runs {
		if d, ok := f.details[run]; ok {
			out[run] = cloneDetail(d)
		}
	}
	return out, nil
}

// DropCounts implements telemetry.Reads.
func (f *Fake) DropCounts(ctx context.Context, tx *gorm.DB, from, to time.Time) ([]telemetry.DropCount, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(Call{Method: MethodDropCounts, From: from, To: to, HasTx: tx != nil}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lo, hi := utcDay(from), utcDay(to)
	var out []telemetry.DropCount
	for _, d := range f.drops {
		if day := utcDay(d.Day); !day.Before(lo) && !day.After(hi) {
			out = append(out, d)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].Day.Equal(out[j].Day) {
			return out[i].Day.Before(out[j].Day)
		}
		return out[i].Reason < out[j].Reason
	})
	return out, nil
}

func utcDay(t time.Time) time.Time { return t.UTC().Truncate(24 * time.Hour) }

func cloneCommands(rc telemetry.RunCommands) telemetry.RunCommands {
	rc.Commands = slices.Clone(rc.Commands)
	return rc
}

func sortedCommands(rc telemetry.RunCommands) telemetry.RunCommands {
	rc = cloneCommands(rc)
	sort.SliceStable(rc.Commands, func(i, j int) bool {
		a, b := rc.Commands[i], rc.Commands[j]
		if !a.At.Equal(b.At) {
			return a.At.Before(b.At)
		}
		return a.ToolUseID < b.ToolUseID
	})
	return rc
}

func cloneDetail(d telemetry.RunDetail) telemetry.RunDetail {
	d.Models = slices.Clone(d.Models)
	d.Tools = slices.Clone(d.Tools)
	return d
}

// FakeFlusher is a queue.Flusher that records the runs flushed and returns a
// scripted error. It is safe for concurrent use.
type FakeFlusher struct {
	mu   sync.Mutex
	runs []ids.RunID
	err  error
}

// SetError makes every later Flush return err; nil clears it.
func (f *FakeFlusher) SetError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// Flush implements queue.Flusher. The run is recorded even when the scripted
// error is returned.
func (f *FakeFlusher) Flush(_ context.Context, run ids.RunID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, run)
	return f.err
}

// Flushed returns the runs flushed so far, oldest first.
func (f *FakeFlusher) Flushed() []ids.RunID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.runs)
}
