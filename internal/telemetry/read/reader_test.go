package read_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
	"github.com/wangzw/deepflow/internal/telemetry/read"
)

const tenantA tenant.ID = "tenant-a"

var t0 = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// openDB returns a handle on a fresh database with telemetry's migrations
// applied and speed's tenant plugin installed.
func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: telemetry.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), tables).DB()
}

// counter is a changeseq.Waiter whose sequence the test advances with bump.
// It records the seen value of every WaitChange call.
type counter struct {
	mu      sync.Mutex
	seq     uint64
	seen    []uint64
	changed chan struct{}
}

func newCounter() *counter { return &counter{changed: make(chan struct{})} }

func (c *counter) ChangeSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seq
}

func (c *counter) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	c.mu.Lock()
	c.seen = append(c.seen, seen)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		if c.seq > seen {
			s := c.seq
			c.mu.Unlock()
			return s, nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (c *counter) bump() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *counter) seenValues() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.seen)
}

// seed writes under the tenant of ctx a run with a request and a Bash
// command, and a drop of that run on the day of t0.
func seed(t *testing.T, ctx context.Context, h *gorm.DB) {
	t.Helper()
	id, _ := tenant.FromContext(ctx)
	b := queue.Batch{Tenant: id, Run: "run-1", Events: []queue.Event{
		{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0, Model: "opus", Tokens: telemetry.Tokens{Input: 10}, CostMicroUSD: 100},
		{
			Sequence: 2, Kind: queue.KindToolResult, Time: t0.Add(time.Second), Tool: "Bash", ToolUseID: "toolu_1",
			Result: telemetry.ResultSuccess, Command: &telemetry.CommandText{Text: "ls", FullLength: 2},
		},
	}}
	if _, err := store.ApplyBatch(ctx, h, b, 64); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if err := store.ApplyDrops(ctx, h, []queue.Drop{{Run: "run-1", Day: t0, Reason: telemetry.DropQueueFull, Count: 1}}); err != nil {
		t.Fatalf("ApplyDrops: %v", err)
	}
}

// TestReaderUsesCallerTx checks that every read runs in the caller's
// transaction when one is given, refuses a handle that is not a transaction,
// and with a nil tx reads the reader's own database in a transaction of its
// own.
func TestReaderUsesCallerTx(t *testing.T) {
	seeded, empty := openDB(t), openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	seed(t, ctx, seeded)
	c := newCounter()
	runs := []ids.RunID{"run-1"}

	type outcome struct {
		value any
		found int
		err   error
	}
	reads := map[string]func(r *read.Reader, tx *gorm.DB) outcome{
		"RunDetail": func(r *read.Reader, tx *gorm.DB) outcome {
			d, err := r.RunDetail(ctx, tx, "run-1")
			switch {
			case err == nil:
				return outcome{d, 1, nil}
			case errors.Is(err, telemetry.ErrUnknownRun):
				return outcome{d, 0, nil}
			}
			return outcome{d, 0, err}
		},
		"RunDetails": func(r *read.Reader, tx *gorm.DB) outcome {
			m, err := r.RunDetails(ctx, tx, runs)
			return outcome{m, len(m), err}
		},
		"Commands": func(r *read.Reader, tx *gorm.DB) outcome {
			m, err := r.Commands(ctx, tx, runs)
			return outcome{m, len(m), err}
		},
		"DropCounts": func(r *read.Reader, tx *gorm.DB) outcome {
			d, err := r.DropCounts(ctx, tx, t0, t0)
			return outcome{d, len(d), err}
		},
	}
	for name, call := range reads {
		want := call(read.New(seeded, c), nil)
		if want.err != nil || want.found != 1 {
			t.Fatalf("%s with nil tx on the seeded database found %d, %v; want one", name, want.found, want.err)
		}
		if got := call(read.New(empty, c), nil); got.err != nil || got.found != 0 {
			t.Errorf("%s with nil tx on an empty database found %d, %v; want nothing", name, got.found, got.err)
		}
		err := dbtx.ReadOnly(ctx, seeded, nil, func(tx *gorm.DB) error {
			if got := call(read.New(empty, c), tx); got.err != nil || !reflect.DeepEqual(got.value, want.value) {
				t.Errorf("%s in the caller's transaction = %+v, %v; want %+v from the caller's database", name, got.value, got.err, want.value)
			}
			if got := call(read.New(tx, c), nil); !errors.Is(got.err, dbtx.ErrInTransaction) {
				t.Errorf("%s with nil tx on a reader whose handle is a transaction: %v, want dbtx.ErrInTransaction", name, got.err)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("read-only transaction: %v", err)
		}
		if got := call(read.New(empty, c), seeded); !errors.Is(got.err, dbtx.ErrNotTransaction) {
			t.Errorf("%s with a handle that is not a transaction: %v, want dbtx.ErrNotTransaction", name, got.err)
		}
	}
}

// TestReaderWaitChangeDelegates checks that ChangeSeq and WaitChange answer
// with the waiter's sequence, pass the seen value on, and return the waiter's
// context error.
func TestReaderWaitChangeDelegates(t *testing.T) {
	c := newCounter()
	r := read.New(nil, c)
	if s := r.ChangeSeq(); s != 0 {
		t.Errorf("ChangeSeq = %d, want 0", s)
	}
	c.bump()
	if s := r.ChangeSeq(); s != 1 {
		t.Errorf("ChangeSeq after a bump = %d, want 1", s)
	}
	if s, err := r.WaitChange(t.Context(), 0); err != nil || s != 1 {
		t.Errorf("WaitChange(0) = %d, %v; want 1", s, err)
	}

	type result struct {
		seq uint64
		err error
	}
	done := make(chan result)
	go func() {
		s, err := r.WaitChange(t.Context(), 1)
		done <- result{s, err}
	}()
	c.bump()
	if got := <-done; got != (result{seq: 2}) {
		t.Errorf("WaitChange(1) across a bump = %+v, want 2", got)
	}

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if s, err := r.WaitChange(ended, 5); !errors.Is(err, context.Canceled) || s != 0 {
		t.Errorf("WaitChange with an ended ctx = %d, %v; want context.Canceled", s, err)
	}
	if got, want := c.seenValues(), []uint64{0, 1, 5}; !slices.Equal(got, want) {
		t.Errorf("waiter saw %v, want %v", got, want)
	}
}

// readerMethods lists what Reader provides: every method of telemetry.Reads
// but CommandRecords, and Commands.
type readerMethods interface {
	changeseq.Waiter
	RunDetail(ctx context.Context, tx *gorm.DB, run ids.RunID) (telemetry.RunDetail, error)
	RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunDetail, error)
	DropCounts(ctx context.Context, tx *gorm.DB, from, to time.Time) ([]telemetry.DropCount, error)
	Commands(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error)
}

// withCommandRecords is a Reader with a CommandRecords added.
type withCommandRecords struct{ *read.Reader }

func (withCommandRecords) CommandRecords(context.Context, []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	return nil, nil
}

var (
	_ readerMethods   = (*read.Reader)(nil)
	_ telemetry.Reads = withCommandRecords{}
)

// TestReaderSatisfiesReadsExceptCommandRecords checks that Reader has every
// method of telemetry.Reads but CommandRecords: adding that one method makes
// it a telemetry.Reads, and Reader alone is not one.
func TestReaderSatisfiesReadsExceptCommandRecords(t *testing.T) {
	var r any = read.New(nil, newCounter())
	if _, ok := r.(telemetry.Reads); ok {
		t.Error("Reader alone implements telemetry.Reads, want CommandRecords missing")
	}
	if _, ok := r.(readerMethods); !ok {
		t.Error("Reader lacks a method of readerMethods")
	}
}
