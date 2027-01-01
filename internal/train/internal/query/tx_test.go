package query

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// call is one query method of *Queries with fixed arguments for projA.
type call struct {
	name string
	// states is set for the queries that read the core states through
	// the snapshots, which must be given the transaction of the records.
	states bool
	run    func(ctx context.Context, tx *gorm.DB) (any, error)
}

const (
	viewedEntry   = 11
	viewedSegment = 11
)

func (f *fixture) calls() []call {
	filter := train.Filter{Project: projA}
	return []call{
		{"Params", false, func(ctx context.Context, tx *gorm.DB) (any, error) { return f.queries.Params(ctx, tx, projA) }},
		{"BuildDurations", false, func(ctx context.Context, tx *gorm.DB) (any, error) { return f.queries.BuildDurations(ctx, tx, filter) }},
		{"CheckDurations", false, func(ctx context.Context, tx *gorm.DB) (any, error) { return f.queries.CheckDurations(ctx, tx, filter) }},
		{"UnavailablePeriods", false, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.UnavailablePeriods(ctx, tx, filter)
		}},
		{"BlockedActions", false, func(ctx context.Context, tx *gorm.DB) (any, error) { return f.queries.BlockedActions(ctx, tx, projA) }},
		{"TrainView", true, func(ctx context.Context, tx *gorm.DB) (any, error) { return f.queries.TrainView(ctx, tx, projA) }},
		{"Entry", true, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.Entry(ctx, tx, projA, unitOf(viewedEntry))
		}},
		{"SegmentHistory", true, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.SegmentHistory(ctx, tx, projA, unitOf(viewedEntry))
		}},
		{"RecentEntries", true, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.RecentEntries(ctx, tx, projA, time.Time{})
		}},
		{"EntriesByID", true, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.EntriesByID(ctx, tx, projA, []train.EntryID{store.EntryIDOf(viewedEntry), store.EntryIDOf(12)})
		}},
		{"Segments", true, func(ctx context.Context, tx *gorm.DB) (any, error) {
			return f.queries.Segments(ctx, tx, projA, []train.SegmentID{store.SegmentIDOf(viewedSegment)})
		}},
	}
}

// seedAll stores in the first tenant what makes every query return
// something: a passed segment with one check, a blocked action, a closed
// period and stored params, and the records and states of two unfinished
// entries on main, one of them on the train.
func (f *fixture) seedAll() {
	f.t.Helper()
	passed := train.SegmentPassed
	stored := train.DefaultParams()
	stored.MaxSegments = 3
	f.put(f.first,
		entry(projA, 1),
		durationSegment(1, 0, 10, passed, [][2]int{{12, 20}}, map[train.SegmentState]int{passed: 20}),
		store.ActionRecord{
			Project: projA, Key: "fetch/1", Kind: train.ActionFetch, Target: "main", Entry: 1,
			Payload: json.RawMessage(`{}`), Attempts: 1, BlockedClass: train.BlockedOther,
			LastError: "failed", CreatedAt: minutes(1), FirstFailedAt: minutes(2),
		},
		store.PeriodRecord{Project: projA, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(5), EndedAt: minutes(6)},
	)
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main")},
		entries: []store.EntryRecord{
			state(projA, viewedEntry, train.EntryOnTrain),
			queued(projA, 12),
		},
		segments: []store.SegmentRecord{onTrain(projA, viewedSegment, viewedEntry, 1, train.SegmentChecking, 3)},
	})
	err := f.store.Transact(f.first, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutParams(ctx, tx, projA, stored)
	})
	if err != nil {
		f.t.Fatalf("PutParams: %v", err)
	}
}

// rowCounts returns the number of rows of every train table visible in ctx.
func (f *fixture) rowCounts(ctx context.Context) map[string]int64 {
	f.t.Helper()
	counts := map[string]int64{}
	for _, table := range store.Tables() {
		var n int64
		if err := f.db.WithContext(ctx).Table(table).Count(&n).Error; err != nil {
			f.t.Fatalf("count %s: %v", table, err)
		}
		counts[table] = n
	}
	return counts
}

// checkSnapshotTx checks that the query read the states once since the
// snapshots had before calls, in tx, or in a transaction the store opened
// when tx is nil.
func (f *fixture) checkSnapshotTx(name string, before int, tx *gorm.DB) {
	f.t.Helper()
	txs := f.snaps.txs[before:]
	if len(txs) != 1 || txs[0] == nil || (tx != nil && txs[0] != tx) {
		f.t.Errorf("%s gave the snapshots %v; want one call in the query's transaction", name, txs)
	}
}

var errRollBack = errors.New("roll back")

// TestQueriesInCallerTx checks that every query gives the same answer with
// no transaction, in a caller's read-only transaction and in a caller's
// write transaction; that in the write transaction it sees the rows the
// transaction wrote and has not committed, which do not outlive a roll
// back; and that no query writes a row or moves the change sequence.
func TestQueriesInCallerTx(t *testing.T) {
	f := newFixture(t)
	f.seedAll()
	rowsBefore, seqBefore := f.rowCounts(f.first), f.seq.ChangeSeq()

	want := map[string]any{}
	for _, c := range f.calls() {
		before := len(f.snaps.txs)
		got, err := c.run(f.first, nil)
		if err != nil {
			t.Fatalf("%s without a transaction: %v", c.name, err)
		}
		if c.states {
			f.checkSnapshotTx(c.name, before, nil)
		}
		want[c.name] = got
	}
	txErr := dbtx.ReadOnly(f.first, f.db, nil, func(tx *gorm.DB) error {
		for _, c := range f.calls() {
			before := len(f.snaps.txs)
			got, err := c.run(f.first, tx)
			if err != nil {
				t.Errorf("%s in a read-only transaction: %v", c.name, err)
			}
			if c.states {
				f.checkSnapshotTx(c.name, before, tx)
			}
			checkEqual(t, c.name+" in a read-only transaction", got, want[c.name])
		}
		return nil
	})
	if txErr != nil {
		t.Fatalf("read-only transaction: %v", txErr)
	}
	txErr = f.store.Transact(f.first, func(ctx context.Context, tx *gorm.DB) error {
		for _, c := range f.calls() {
			before := len(f.snaps.txs)
			got, err := c.run(ctx, tx)
			if err != nil {
				t.Errorf("%s in a write transaction: %v", c.name, err)
			}
			if c.states {
				f.checkSnapshotTx(c.name, before, tx)
			}
			checkEqual(t, c.name+" in a write transaction", got, want[c.name])
		}
		return errRollBack
	})
	if !errors.Is(txErr, errRollBack) {
		t.Fatalf("write transaction: err = %v, want the roll back", txErr)
	}
	checkEqual(t, "row counts after the queries", f.rowCounts(f.first), rowsBefore)
	if got := f.seq.ChangeSeq(); got != seqBefore {
		t.Errorf("change sequence = %d after the queries, want %d", got, seqBefore)
	}

	uncommitted := train.DefaultParams()
	uncommitted.MaxSegments = 7
	txErr = f.store.Transact(f.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := f.store.PutParams(ctx, tx, projA, uncommitted); err != nil {
			return err
		}
		_, _, err := f.store.AddAction(ctx, tx, store.ActionRecord{
			Project: projA, Key: "replay/1", Kind: train.ActionReplay, Target: "main", Entry: 1,
			Payload: json.RawMessage(`{}`), Attempts: 1, BlockedClass: train.BlockedOther,
			LastError: "failed", CreatedAt: minutes(1), FirstFailedAt: minutes(1),
		})
		if err != nil {
			return err
		}
		params, err := f.queries.Params(ctx, tx, projA)
		if err != nil || !reflect.DeepEqual(params, uncommitted) {
			t.Errorf("Params in the writing transaction = %+v, %v; want %+v", params, err, uncommitted)
		}
		blocked, err := f.queries.BlockedActions(ctx, tx, projA)
		if err != nil || len(blocked) != 2 {
			t.Errorf("BlockedActions in the writing transaction = %v, %v; want two actions", blocked, err)
		}
		return errRollBack
	})
	if !errors.Is(txErr, errRollBack) {
		t.Fatalf("writing transaction: err = %v, want the roll back", txErr)
	}
	for _, c := range f.calls() {
		got, err := c.run(f.first, nil)
		if err != nil {
			t.Fatalf("%s after the roll back: %v", c.name, err)
		}
		checkEqual(t, c.name+" after the roll back", got, want[c.name])
	}
}

// TestQueriesNeedTenant checks that every query refuses a context without a
// tenant, and that another tenant sees none of the first tenant's rows.
func TestQueriesNeedTenant(t *testing.T) {
	f := newFixture(t)
	f.seedAll()
	for _, c := range f.calls() {
		if _, err := c.run(context.Background(), nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: err = %v, want tenant.ErrNoTenantInContext", c.name, err)
		}
		got, err := c.run(f.second, nil)
		if c.name == "Entry" {
			if !errors.Is(err, train.ErrUnitNotSubmitted) {
				t.Errorf("Entry in the second tenant: err = %v, want train.ErrUnitNotSubmitted", err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s in the second tenant: %v", c.name, err)
			continue
		}
		var empty any
		switch c.name {
		case "Params":
			empty = train.DefaultParams()
		case "BuildDurations":
			empty = []train.BuildDuration(nil)
		case "CheckDurations":
			empty = []train.CheckDuration(nil)
		case "UnavailablePeriods":
			empty = []train.UnavailablePeriod(nil)
		case "BlockedActions":
			empty = []train.BlockedAction(nil)
		}
		if !isEmptyResult(got, empty) {
			t.Errorf("%s in the second tenant = %+v, want %+v", c.name, got, empty)
		}
	}
	if _, err := f.queries.Params(f.second, nil, projB); err != nil {
		t.Errorf("Params of an unseen project in the second tenant: %v", err)
	}
}

// isEmptyResult reports whether got is want, or an empty slice where want is
// a nil slice.
func isEmptyResult(got, want any) bool {
	if p, ok := got.(train.Params); ok {
		return reflect.DeepEqual(p, want)
	}
	switch g := got.(type) {
	case []train.BuildDuration:
		return len(g) == 0
	case []train.CheckDuration:
		return len(g) == 0
	case []train.UnavailablePeriod:
		return len(g) == 0
	case []train.BlockedAction:
		return len(g) == 0
	case train.TrainView:
		return len(g.Branches) == 0
	case []train.EntryView:
		return len(g) == 0
	case []train.SegmentView:
		return len(g) == 0
	}
	return false
}

// readerStub completes *Queries with the two methods of train.Reader it does
// not implement.
type readerStub struct {
	*Queries
	changeseq.Waiter
}

func (readerStub) ReadEvents(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
	return nil, nil
}

// TestQueriesCoverReader checks that the queries with stubs of ReadEvents
// and the change sequence satisfy train.Reader.
func TestQueriesCoverReader(t *testing.T) {
	f := newFixture(t)
	var _ train.Reader = readerStub{Queries: f.queries, Waiter: f.seq}
}
