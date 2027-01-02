package store

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/migrations"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

// counter is a changeseq.Seq held in memory.
type counter struct {
	mu      sync.Mutex
	n       uint64
	changed chan struct{}
}

func newCounter() *counter { return &counter{changed: make(chan struct{})} }

func (c *counter) ChangeSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *counter) Bump() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *counter) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		c.mu.Lock()
		n, changed := c.n, c.changed
		c.mu.Unlock()
		if n > seen {
			return n, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

type fixture struct {
	db     *gorm.DB
	stalls *reconciletest.FakeStallSource
	store  *Store
	// ctx carries tenant-a, other carries tenant-b.
	ctx   context.Context
	other context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	module := core.Module{
		Name:      reconcile.ModuleName,
		Resources: []any{db.Migrations{FS: migrations.FS}},
	}
	handle := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), module).DB()
	stalls := &reconciletest.FakeStallSource{}
	s, err := New(Config{DB: handle, Seq: newCounter(), Stalls: stalls, Clock: clocktest.New(t0)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &fixture{
		db:     handle,
		stalls: stalls,
		store:  s,
		ctx:    tenanttest.Enter(t, context.Background(), "tenant-a"),
		other:  tenanttest.Enter(t, context.Background(), "tenant-b"),
	}
}

func (f *fixture) create(t *testing.T, ctx context.Context, rows any) {
	t.Helper()
	if err := f.db.WithContext(ctx).Create(rows).Error; err != nil {
		t.Fatalf("seeding %T: %v", rows, err)
	}
}

func ptr[T any](v T) *T { return &v }

func (f *fixture) state(t *testing.T, ctx context.Context, checked, alive *time.Time, lastPos uint64) {
	t.Helper()
	f.create(t, ctx, &CheckStateRow{CheckedAt: checked, AliveAt: alive, LastPos: lastPos})
}

func (f *fixture) findings(t *testing.T, ctx context.Context, list ...reconcile.Anomaly) {
	t.Helper()
	for _, a := range list {
		row, err := findingRow(a)
		if err != nil {
			t.Fatalf("findingRow: %v", err)
		}
		f.create(t, ctx, &row)
	}
}

func (f *fixture) units(t *testing.T, ctx context.Context, list ...reconcile.WaitingUnit) {
	t.Helper()
	for _, u := range list {
		row, err := waitingUnitRow(u)
		if err != nil {
			t.Fatalf("waitingUnitRow: %v", err)
		}
		f.create(t, ctx, &row)
	}
}

func (f *fixture) records(t *testing.T, ctx context.Context, list ...reconcile.Record) {
	t.Helper()
	for _, r := range list {
		affected, err := encodeAffected(r.Affected)
		if err != nil {
			t.Fatalf("encodeAffected: %v", err)
		}
		projects, err := encodeProjects(r.Affected)
		if err != nil {
			t.Fatalf("encodeProjects: %v", err)
		}
		row := AnomalyRecordRow{
			AppearedPos: uint64(r.AppearedPos),
			CauseKey:    string(r.Key),
			Source:      text(r.Source),
			Affected:    affected,
			Projects:    projects,
			Since:       r.Since,
			AppearedAt:  r.AppearedAt,
			LastSeenAt:  r.LastSeenAt,
			ClearedAt:   r.ClearedAt,
		}
		if r.ClearedAt != nil {
			row.ClearedPos = ptr(uint64(r.ClearedPos))
		}
		if r.Known != nil {
			row.KnownReason, row.KnownAt = ptr(r.Known.Reason), ptr(r.Known.At)
		}
		f.create(t, ctx, &row)
	}
}

func (f *fixture) periods(t *testing.T, ctx context.Context, list ...reconcile.Period) {
	t.Helper()
	for _, p := range list {
		row := newExcludedPeriodRow(p)
		f.create(t, ctx, &row)
	}
}

// record returns a present, unknown record of key that appeared at pos and
// affects objects.
func record(key reconcile.CauseKey, pos uint64, objects ...reconcile.Object) reconcile.Record {
	affected := make([]reconcile.Affected, len(objects))
	for i, o := range objects {
		affected[i] = reconcile.Affected{Object: o, Since: at(int(pos))}
	}
	return reconcile.Record{
		Key:         key,
		Source:      reconcile.SourceReconcile,
		Affected:    affected,
		Since:       at(int(pos)),
		AppearedAt:  at(int(pos)),
		LastSeenAt:  at(int(pos) + 1),
		AppearedPos: reconcile.Position(pos),
	}
}

func clearedAt(r reconcile.Record, pos uint64) reconcile.Record {
	r.ClearedAt = ptr(at(int(pos)))
	r.ClearedPos = reconcile.Position(pos)
	return r
}

func knownAs(r reconcile.Record, reason string) reconcile.Record {
	r.Known = &reconcile.Known{Reason: reason, At: at(int(r.AppearedPos) + 2)}
	return r
}

func finding(key reconcile.CauseKey, since int, objects ...reconcile.Object) reconcile.Anomaly {
	affected := make([]reconcile.Affected, len(objects))
	for i, o := range objects {
		affected[i] = reconcile.Affected{Object: o, Since: at(since)}
	}
	return reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, Affected: affected, Since: at(since)}
}

// TestNewNamesMissingFields checks that New refuses a Config without its
// fields, naming each, and that the change sequence is the configured one.
func TestNewNamesMissingFields(t *testing.T) {
	_, err := New(Config{})
	if err == nil {
		t.Fatal("New(Config{}) succeeded, want an error")
	}
	for _, field := range []string{"DB", "Seq", "Stalls", "Clock"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}

	seq := newCounter()
	s, err := New(Config{DB: &gorm.DB{}, Seq: seq, Stalls: &reconciletest.FakeStallSource{}, Clock: clocktest.New(t0)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	seq.Bump()
	if got := s.ChangeSeq(); got != 1 {
		t.Errorf("ChangeSeq = %d, want 1", got)
	}
	if got, err := s.WaitChange(context.Background(), 0); got != 1 || err != nil {
		t.Errorf("WaitChange(0) = %d, %v; want 1, nil", got, err)
	}
}

// TestCurrentBeforeFirstCheck checks that before any saved check Current has
// a zero check time and lists the engine's stall records alone.
func TestCurrentBeforeFirstCheck(t *testing.T) {
	f := newFixture(t)
	got, err := f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	if len(got.Anomalies) != 0 || !got.CheckedAt.IsZero() {
		t.Errorf("Current of an empty store = %#v, want nothing and a zero check time", got)
	}

	silent := mustKey(t)(reconcile.RunSilentKey("r1"))
	f.stalls.Result = []reconcile.StallFact{{Key: silent, Object: run("r1"), Since: at(3)}}
	got, err = f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	want := reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{
		Key:      silent,
		Source:   reconcile.SourceStalledRun,
		Affected: []reconcile.Affected{{Object: run("r1"), Since: at(3)}},
		Since:    at(3),
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Current = %#v, want %#v", got, want)
	}
}

// TestCurrentComposesEngineStalls checks that Current composes the stored
// findings with the stall records read at the time of the call, merging a
// shared key, and reflects a stall record that went away without a check.
func TestCurrentComposesEngineStalls(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	unexplained := key(reconcile.ItemUnexplainedKey("c"))
	silent := key(reconcile.RunSilentKey("r1"))
	usage := finding(reconcile.CauseUsageLimit, 5, item("a"))
	lone := finding(unexplained, 1, item("c"))
	f.state(t, f.ctx, ptr(at(10)), nil, 0)
	f.findings(t, f.ctx, usage, lone)
	f.stalls.Result = []reconcile.StallFact{
		{Key: reconcile.CauseUsageLimit, Object: item("b"), Since: at(2), StopsDispatch: true},
		{Key: silent, Object: run("r1"), Since: at(3)},
	}

	got, err := f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	want := reconcile.CurrentAnomalies{
		Anomalies: []reconcile.Anomaly{
			lone,
			{
				Key:           reconcile.CauseUsageLimit,
				Source:        reconcile.SourceStallRecord,
				StopsDispatch: true,
				Affected:      []reconcile.Affected{usage.Affected[0], {Object: item("b"), Since: at(2)}},
				Since:         at(2),
			},
			{Key: silent, Source: reconcile.SourceStalledRun, Affected: []reconcile.Affected{{Object: run("r1"), Since: at(3)}}, Since: at(3)},
		},
		CheckedAt: at(10),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Current = %#v, want %#v", got, want)
	}

	f.stalls.Result = nil
	got, err = f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	want = reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{lone, usage}, CheckedAt: at(10)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Current after the stall records went = %#v, want %#v", got, want)
	}
}

// TestCurrentCarriesKnown checks that an anomaly carries the mark of the
// present record of its key only: a cleared record's mark does not carry over,
// and an engine stall the last check has not seen is known only when its
// record exists.
func TestCurrentCarriesKnown(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	cred := key(reconcile.CredentialKey("gh"))
	unexplained := key(reconcile.ItemUnexplainedKey("c"))
	deferred := key(reconcile.StallKey("deferred-input", "i1"))
	retried := key(reconcile.StallKey("retry-limit", "x"))
	unrecorded := key(reconcile.StallKey("input-never", "y"))
	f.state(t, f.ctx, ptr(at(10)), nil, 5)
	f.findings(t, f.ctx, finding(cred, 1, item("a")), finding(unexplained, 2, item("c")))
	markedCred := knownAs(record(cred, 1, item("a")), "rotation planned")
	markedStall := knownAs(record(retried, 5, item("x")), "waiting for the vendor")
	f.records(t, f.ctx,
		markedCred,
		record(unexplained, 2, item("c")),
		knownAs(clearedAt(record(deferred, 3, item("i1")), 4), "old mark"),
		markedStall,
	)
	f.stalls.Result = []reconcile.StallFact{
		{Key: deferred, Object: item("i1"), Since: at(6)},
		{Key: retried, Object: item("x"), Since: at(5)},
		{Key: unrecorded, Object: item("y"), Since: at(7)},
	}

	got, err := f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	want := map[reconcile.CauseKey]*reconcile.Known{
		cred:        markedCred.Known,
		unexplained: nil,
		deferred:    nil,
		retried:     markedStall.Known,
		unrecorded:  nil,
	}
	if len(got.Anomalies) != len(want) {
		t.Fatalf("Current listed %d anomalies, want %d: %#v", len(got.Anomalies), len(want), got.Anomalies)
	}
	for _, a := range got.Anomalies {
		if w, ok := want[a.Key]; !ok || !reflect.DeepEqual(a.Known, w) {
			t.Errorf("Known of %s = %#v, want %#v", a.Key, a.Known, w)
		}
	}
}

// TestWaitingUnitsFromLastCheck checks that WaitingUnits returns the waiting
// units of the last saved check by item id with its time, and nothing before
// the first check.
func TestWaitingUnitsFromLastCheck(t *testing.T) {
	f := newFixture(t)
	got, err := f.store.WaitingUnits(f.ctx, nil)
	if err != nil {
		t.Fatalf("WaitingUnits: %v", err)
	}
	if len(got.Units) != 0 || !got.CheckedAt.IsZero() {
		t.Errorf("WaitingUnits of an empty store = %#v, want nothing and a zero check time", got)
	}

	end := reconcile.EndKind(1)
	u1 := reconcile.WaitingUnit{
		Unit:   item("u1"),
		Direct: everyWait(),
		Ends:   []reconcile.End{{Class: end.Class(), Kind: end, Object: item("x"), Since: at(2)}},
		Via:    []ids.ItemID{"v1"},
	}
	u2 := reconcile.WaitingUnit{Unit: item("u2")}
	f.state(t, f.ctx, ptr(at(10)), nil, 0)
	f.units(t, f.ctx, u2, u1)
	f.findings(t, f.ctx, finding(reconcile.CauseUsageLimit, 1, item("a")))

	got, err = f.store.WaitingUnits(f.ctx, nil)
	if err != nil {
		t.Fatalf("WaitingUnits: %v", err)
	}
	want := reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{u1, u2}, CheckedAt: at(10)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("WaitingUnits = %#v, want %#v", got, want)
	}
}

// TestRecordsFiltersAndPages checks that Records filters by key, known and
// present, pages newest appearance first, counts every match and ends with an
// empty cursor.
func TestRecordsFiltersAndPages(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	cred := key(reconcile.CredentialKey("gh"))
	r1 := clearedAt(record(cred, 1, item("a")), 3)
	r2 := knownAs(record(key(reconcile.ItemUnexplainedKey("b")), 2, item("b")), "expected")
	r4 := record(cred, 4, item("a"))
	r5 := knownAs(record(key(reconcile.StallKey("hold", "c")), 5, item("c")), "on purpose")
	r6 := record(key(reconcile.SandboxUnrecordedKey("s1")), 6, reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "s1"})
	f.state(t, f.ctx, ptr(at(10)), nil, 6)
	f.records(t, f.ctx, r1, r2, r4, r5, r6)

	yes, no := ptr(true), ptr(false)
	cases := []struct {
		name  string
		query reconcile.RecordQuery
		pages [][]reconcile.Record
	}{
		{"all", reconcile.RecordQuery{Limit: 2}, [][]reconcile.Record{{r6, r5}, {r4, r2}, {r1}}},
		{"key", reconcile.RecordQuery{Key: cred, Limit: 5}, [][]reconcile.Record{{r4, r1}}},
		{"known", reconcile.RecordQuery{Known: yes, Limit: 1}, [][]reconcile.Record{{r5}, {r2}}},
		{"not known", reconcile.RecordQuery{Known: no, Limit: 3}, [][]reconcile.Record{{r6, r4, r1}}},
		{"present", reconcile.RecordQuery{Present: yes, Limit: 3}, [][]reconcile.Record{{r6, r5, r4}, {r2}}},
		{"cleared", reconcile.RecordQuery{Present: no, Limit: 3}, [][]reconcile.Record{{r1}}},
		{"key and present", reconcile.RecordQuery{Key: cred, Present: yes, Limit: 3}, [][]reconcile.Record{{r4}}},
		{"no match", reconcile.RecordQuery{Key: "credential:none", Limit: 3}, [][]reconcile.Record{nil}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			total := 0
			for _, p := range c.pages {
				total += len(p)
			}
			q := c.query
			for i, want := range c.pages {
				page, err := f.store.Records(f.ctx, nil, q)
				if err != nil {
					t.Fatalf("Records page %d: %v", i+1, err)
				}
				if len(page.Records) != len(want) || (len(want) > 0 && !reflect.DeepEqual(page.Records, want)) {
					t.Errorf("page %d = %#v, want %#v", i+1, page.Records, want)
				}
				if page.Total != total {
					t.Errorf("page %d Total = %d, want %d", i+1, page.Total, total)
				}
				last := i == len(c.pages)-1
				if last != (page.Next == "") {
					t.Fatalf("page %d of %d has Next %q", i+1, len(c.pages), page.Next)
				}
				q.Cursor = page.Next
			}
		})
	}
}

// TestRecordsProjectFilterMatchesAnyAffected checks that the project filter
// matches a record when any of its affected objects belongs to the project,
// and only that exact project.
func TestRecordsProjectFilterMatchesAnyAffected(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	inP2 := func(id string) reconcile.Object {
		return reconcile.Object{Project: "p2", Kind: reconcile.ObjectItem, ID: id}
	}
	across := record(key(reconcile.CredentialKey("across")), 1, item("a"), inP2("b"))
	onlyP2 := record(key(reconcile.CredentialKey("p2")), 2, inP2("c"))
	noProject := record(key(reconcile.SandboxUnrecordedKey("s1")), 3, reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "s1"})
	onlyP1 := record(key(reconcile.CredentialKey("p1")), 4, item("d"))
	similar := record(key(reconcile.CredentialKey("p10")), 5, reconcile.Object{Project: "p10", Kind: reconcile.ObjectItem, ID: "e"})
	f.state(t, f.ctx, nil, nil, 5)
	f.records(t, f.ctx, across, onlyP2, noProject, onlyP1, similar)

	for p, want := range map[string][]reconcile.Record{
		"p1": {onlyP1, across},
		"p2": {onlyP2, across},
		"p3": nil,
	} {
		page, err := f.store.Records(f.ctx, nil, reconcile.RecordQuery{Project: ids.ProjectID(p), Limit: 10})
		if err != nil {
			t.Fatalf("Records of %s: %v", p, err)
		}
		if len(page.Records) != len(want) || (len(want) > 0 && !reflect.DeepEqual(page.Records, want)) {
			t.Errorf("records of %s = %#v, want %#v", p, page.Records, want)
		}
		if page.Total != len(want) || page.Next != "" {
			t.Errorf("records of %s: Total %d, Next %q; want %d and none", p, page.Total, page.Next, len(want))
		}
	}
}

// TestRecordsForeignCursor checks that Records refuses a non-positive limit
// and every cursor it did not give for the tenant with ErrInvalidQuery.
func TestRecordsForeignCursor(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	f.state(t, f.ctx, nil, nil, 3)
	f.records(t, f.ctx,
		record(key(reconcile.CredentialKey("a")), 1, item("a")),
		record(key(reconcile.CredentialKey("b")), 2, item("b")),
		record(key(reconcile.CredentialKey("c")), 3, item("c")),
	)
	first, err := f.store.Records(f.ctx, nil, reconcile.RecordQuery{Limit: 1})
	if err != nil || first.Next == "" {
		t.Fatalf("Records first page: %#v, %v; want a cursor", first, err)
	}

	encode := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	queries := map[string]reconcile.RecordQuery{
		"zero limit":              {Limit: 0},
		"negative limit":          {Limit: -1},
		"not base64":              {Cursor: "not a cursor!", Limit: 1},
		"plain text":              {Cursor: "appeared-before:2", Limit: 1},
		"padded":                  {Cursor: base64.URLEncoding.EncodeToString([]byte("appeared-before:2")), Limit: 1},
		"another prefix":          {Cursor: encode("offset:2"), Limit: 1},
		"not a number":            {Cursor: encode("appeared-before:two"), Limit: 1},
		"leading zero":            {Cursor: encode("appeared-before:02"), Limit: 1},
		"zero position":           {Cursor: encode("appeared-before:0"), Limit: 1},
		"beyond the last":         {Cursor: encode("appeared-before:4"), Limit: 1},
		"another tenant's cursor": {Cursor: first.Next, Limit: 1},
	}
	for name, q := range queries {
		ctx := f.ctx
		if name == "another tenant's cursor" {
			ctx = f.other
		}
		if _, err := f.store.Records(ctx, nil, q); !errors.Is(err, reconcile.ErrInvalidQuery) {
			t.Errorf("%s: Records error = %v, want ErrInvalidQuery", name, err)
		}
	}
}

// TestRecordsAfterPosition checks that RecordsSince returns appearances and
// clearings in position order with each record as it is now, that Last is the
// last position returned or the given one, and that a page may end inside one
// check's changes.
func TestRecordsAfterPosition(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	// Check one: a and b appear at 1 and 2. Check two: c appears at 3, a and b
	// clear at 4 and 5.
	a := clearedAt(record(key(reconcile.CredentialKey("a")), 1, item("a")), 4)
	b := clearedAt(record(key(reconcile.CredentialKey("b")), 2, item("b")), 5)
	c := record(key(reconcile.CredentialKey("c")), 3, item("c"))
	f.state(t, f.ctx, ptr(at(20)), nil, 5)
	f.records(t, f.ctx, a, b, c)

	appeared := func(r reconcile.Record) reconcile.RecordChange {
		return reconcile.RecordChange{Pos: r.AppearedPos, Kind: reconcile.RecordAppeared, Record: r}
	}
	cleared := func(r reconcile.Record) reconcile.RecordChange {
		return reconcile.RecordChange{Pos: r.ClearedPos, Kind: reconcile.RecordCleared, Record: r}
	}
	cases := []struct {
		after reconcile.Position
		limit int
		want  reconcile.RecordChanges
	}{
		{0, 10, reconcile.RecordChanges{Changes: []reconcile.RecordChange{appeared(a), appeared(b), appeared(c), cleared(a), cleared(b)}, Last: 5}},
		{0, 2, reconcile.RecordChanges{Changes: []reconcile.RecordChange{appeared(a), appeared(b)}, Last: 2}},
		{2, 2, reconcile.RecordChanges{Changes: []reconcile.RecordChange{appeared(c), cleared(a)}, Last: 4}},
		{4, 2, reconcile.RecordChanges{Changes: []reconcile.RecordChange{cleared(b)}, Last: 5}},
		{5, 2, reconcile.RecordChanges{Last: 5}},
	}
	for _, c := range cases {
		got, err := f.store.RecordsSince(f.ctx, nil, c.after, c.limit)
		if err != nil {
			t.Fatalf("RecordsSince(%d, %d): %v", c.after, c.limit, err)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("RecordsSince(%d, %d) = %#v, want %#v", c.after, c.limit, got, c.want)
		}
	}
	for _, limit := range []int{0, -1} {
		if _, err := f.store.RecordsSince(f.ctx, nil, 0, limit); !errors.Is(err, reconcile.ErrInvalidQuery) {
			t.Errorf("RecordsSince with limit %d: error = %v, want ErrInvalidQuery", limit, err)
		}
	}
}

// TestRecordsSinceInvalidPosition checks that a position beyond the last one
// given out is ErrInvalidPosition, before the first position too, and that
// the last one itself is accepted.
func TestRecordsSinceInvalidPosition(t *testing.T) {
	f := newFixture(t)
	if got, err := f.store.RecordsSince(f.ctx, nil, 0, 1); err != nil || len(got.Changes) != 0 || got.Last != 0 {
		t.Errorf("RecordsSince(0) of an empty store = %#v, %v; want nothing at 0", got, err)
	}
	if _, err := f.store.RecordsSince(f.ctx, nil, 1, 1); !errors.Is(err, reconcile.ErrInvalidPosition) {
		t.Errorf("RecordsSince(1) of an empty store: error = %v, want ErrInvalidPosition", err)
	}

	f.state(t, f.ctx, ptr(at(10)), nil, 5)
	if got, err := f.store.RecordsSince(f.ctx, nil, 5, 1); err != nil || got.Last != 5 {
		t.Errorf("RecordsSince(5) = %#v, %v; want nothing at 5", got, err)
	}
	for _, after := range []reconcile.Position{6, math.MaxUint64} {
		if _, err := f.store.RecordsSince(f.ctx, nil, after, 1); !errors.Is(err, reconcile.ErrInvalidPosition) {
			t.Errorf("RecordsSince(%d): error = %v, want ErrInvalidPosition", after, err)
		}
	}
}

// TestLastPosition checks that LastPosition gives the position of the newest
// record change of the tenant in ctx, zero before the first, and that
// RecordsSince accepts it.
func TestLastPosition(t *testing.T) {
	f := newFixture(t)
	if got, err := f.store.LastPosition(f.ctx, nil); err != nil || got != 0 {
		t.Errorf("LastPosition of an empty store = %d, %v; want 0", got, err)
	}

	f.state(t, f.ctx, ptr(at(10)), nil, 7)
	f.state(t, f.other, ptr(at(10)), nil, 3)
	for ctx, want := range map[context.Context]reconcile.Position{f.ctx: 7, f.other: 3} {
		got, err := f.store.LastPosition(ctx, nil)
		if err != nil || got != want {
			t.Errorf("LastPosition = %d, %v; want %d", got, err, want)
		}
		if _, err := f.store.RecordsSince(ctx, nil, got, 1); err != nil {
			t.Errorf("RecordsSince(%d): %v", got, err)
		}
	}
}

// reads calls every read of the store once with ctx and tx.
func reads(s *Store, ctx context.Context, tx *gorm.DB) map[string]error {
	out := make(map[string]error)
	_, out["Current"] = s.Current(ctx, tx)
	_, out["WaitingUnits"] = s.WaitingUnits(ctx, tx)
	_, out["Records"] = s.Records(ctx, tx, reconcile.RecordQuery{Limit: 1})
	_, out["RecordsSince"] = s.RecordsSince(ctx, tx, 0, 1)
	_, out["LastPosition"] = s.LastPosition(ctx, tx)
	_, out["OpenPeriods"] = s.OpenPeriods(ctx, tx)
	_, out["Periods"] = s.Periods(ctx, tx, t0)
	_, out["LastAlive"] = s.LastAlive(ctx, tx)
	return out
}

// TestReadsUseCallerTx checks that every read runs in the caller's
// transaction when given one, handing it to the stall source, opens a
// transaction of its own when given nil, and refuses a handle that is not a
// transaction.
func TestReadsUseCallerTx(t *testing.T) {
	f := newFixture(t)
	f.state(t, f.ctx, ptr(at(10)), ptr(at(11)), 0)

	err := dbtx.ReadOnly(f.ctx, f.db, nil, func(tx *gorm.DB) error {
		for name, err := range reads(f.store, f.ctx, tx) {
			if err != nil {
				t.Errorf("%s in the caller's transaction: %v", name, err)
			}
		}
		txs := f.stalls.Txs()
		if len(txs) != 1 || txs[0] == nil || txs[0].Statement.ConnPool != tx.Statement.ConnPool {
			t.Errorf("the stall source did not receive the caller's transaction: %v", txs)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}

	if _, err := f.store.Current(f.ctx, nil); err != nil {
		t.Fatalf("Current: %v", err)
	}
	txs := f.stalls.Txs()
	if len(txs) != 2 || txs[1] == nil {
		t.Fatalf("the stall source received %v, want a transaction for the second call", txs)
	}
	if _, ok := txs[1].Statement.ConnPool.(gorm.TxCommitter); !ok || txs[1].Statement.ConnPool == txs[0].Statement.ConnPool {
		t.Errorf("Current with a nil tx handed the stall source %v, want a new transaction", txs[1].Statement.ConnPool)
	}

	for name, err := range reads(f.store, f.ctx, f.db) {
		if !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("%s with a handle that is not a transaction: error = %v, want ErrNotTransaction", name, err)
		}
	}
}

// TestReadsRequireTenant checks that every read returns speed's
// ErrNoTenantInContext for a ctx without a tenant, with or without the
// caller's transaction, and does not reach the stall source.
func TestReadsRequireTenant(t *testing.T) {
	f := newFixture(t)
	f.state(t, f.ctx, ptr(at(10)), ptr(at(11)), 0)

	for name, err := range reads(f.store, context.Background(), nil) {
		if !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: error = %v, want ErrNoTenantInContext", name, err)
		}
	}
	err := dbtx.ReadOnly(f.ctx, f.db, nil, func(tx *gorm.DB) error {
		for name, err := range reads(f.store, context.Background(), tx) {
			if !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s without a tenant in the caller's transaction: error = %v, want ErrNoTenantInContext", name, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}
	if txs := f.stalls.Txs(); len(txs) != 0 {
		t.Errorf("the stall source was called %d times without a tenant", len(txs))
	}
}

// TestReadsTenantScoped checks that every read sees the rows of the tenant in
// its ctx only.
func TestReadsTenantScoped(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	cred := key(reconcile.CredentialKey("gh"))
	type data struct {
		checked, alive time.Time
		finding        reconcile.Anomaly
		unit           reconcile.WaitingUnit
		records        []reconcile.Record
		period         reconcile.Period
	}
	tenants := map[context.Context]data{
		f.ctx: {
			checked: at(10), alive: at(11),
			finding: finding(cred, 1, item("a")),
			unit:    reconcile.WaitingUnit{Unit: item("ua")},
			records: []reconcile.Record{
				knownAs(record(cred, 1, item("a")), "tenant a knows"),
				record(key(reconcile.ItemUnexplainedKey("a2")), 2, item("a2")),
			},
			period: reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("ia"), Start: at(1)},
		},
		f.other: {
			checked: at(20), alive: at(21),
			finding: finding(cred, 2, item("b")),
			unit:    reconcile.WaitingUnit{Unit: item("ub")},
			records: []reconcile.Record{record(cred, 1, item("b"))},
			period:  reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: reconcile.Object{Project: "p2", Kind: reconcile.ObjectProject}, Start: at(2)},
		},
	}
	for ctx, d := range tenants {
		f.state(t, ctx, ptr(d.checked), ptr(d.alive), uint64(len(d.records)))
		f.findings(t, ctx, d.finding)
		f.units(t, ctx, d.unit)
		f.records(t, ctx, d.records...)
		f.periods(t, ctx, d.period)
	}

	for ctx, d := range tenants {
		name, _ := tenant.FromContext(ctx)
		t.Run(string(name), func(t *testing.T) {
			current, err := f.store.Current(ctx, nil)
			wantFinding := d.finding
			if d.records[0].Known != nil {
				wantFinding.Known = d.records[0].Known
			}
			if err != nil || !reflect.DeepEqual(current, reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{wantFinding}, CheckedAt: d.checked}) {
				t.Errorf("Current = %#v, %v; want %#v at %v", current, err, wantFinding, d.checked)
			}
			units, err := f.store.WaitingUnits(ctx, nil)
			if err != nil || !reflect.DeepEqual(units, reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{d.unit}, CheckedAt: d.checked}) {
				t.Errorf("WaitingUnits = %#v, %v; want %#v", units, err, d.unit)
			}
			page, err := f.store.Records(ctx, nil, reconcile.RecordQuery{Limit: 10})
			if err != nil || page.Total != len(d.records) || len(page.Records) != len(d.records) ||
				!reflect.DeepEqual(page.Records[len(page.Records)-1], d.records[0]) {
				t.Errorf("Records = %#v, %v; want the %d records of the tenant", page, err, len(d.records))
			}
			changes, err := f.store.RecordsSince(ctx, nil, 0, 10)
			if err != nil || len(changes.Changes) != len(d.records) || changes.Last != reconcile.Position(len(d.records)) {
				t.Errorf("RecordsSince = %#v, %v; want the %d appearances of the tenant", changes, err, len(d.records))
			}
			open, err := f.store.OpenPeriods(ctx, nil)
			if err != nil || !reflect.DeepEqual(open, []reconcile.Period{d.period}) {
				t.Errorf("OpenPeriods = %#v, %v; want %#v", open, err, d.period)
			}
			all, err := f.store.Periods(ctx, nil, t0)
			if err != nil || !reflect.DeepEqual(all, []reconcile.Period{d.period}) {
				t.Errorf("Periods = %#v, %v; want %#v", all, err, d.period)
			}
			alive, err := f.store.LastAlive(ctx, nil)
			if err != nil || !alive.Equal(d.alive) {
				t.Errorf("LastAlive = %v, %v; want %v", alive, err, d.alive)
			}
		})
	}
}

// TestPeriodReads checks that OpenPeriods returns the periods that have not
// ended and Periods adds those that ended strictly after the instant, both by
// start, then kind and scope.
func TestPeriodReads(t *testing.T) {
	f := newFixture(t)
	if open, err := f.store.OpenPeriods(f.ctx, nil); err != nil || len(open) != 0 {
		t.Errorf("OpenPeriods of an empty store = %#v, %v; want none", open, err)
	}

	serviceDown := reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(0), End: ptr(at(5))}
	held := reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("i1"), Start: at(1), End: ptr(at(10))}
	unreadable := reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: reconcile.Object{Project: project, Kind: reconcile.ObjectProject}, Start: at(2), End: ptr(at(15))}
	branchFault := reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: reconcile.Object{Project: project, Kind: reconcile.ObjectProject, ID: "main"}, Start: at(3)}
	heldOpen := reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("i2"), Start: at(3)}
	f.periods(t, f.ctx, branchFault, unreadable, heldOpen, held, serviceDown)

	open, err := f.store.OpenPeriods(f.ctx, nil)
	if err != nil || !reflect.DeepEqual(open, []reconcile.Period{heldOpen, branchFault}) {
		t.Errorf("OpenPeriods = %#v, %v; want %#v", open, err, []reconcile.Period{heldOpen, branchFault})
	}
	zone := time.FixedZone("east", 8*3600)
	cases := []struct {
		endedAfter time.Time
		want       []reconcile.Period
	}{
		{at(4), []reconcile.Period{serviceDown, held, unreadable, heldOpen, branchFault}},
		{at(9), []reconcile.Period{held, unreadable, heldOpen, branchFault}},
		{at(10), []reconcile.Period{unreadable, heldOpen, branchFault}},
		{at(10).In(zone), []reconcile.Period{unreadable, heldOpen, branchFault}},
		{at(15), []reconcile.Period{heldOpen, branchFault}},
	}
	for _, c := range cases {
		got, err := f.store.Periods(f.ctx, nil, c.endedAfter)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("Periods(%v) = %#v, %v; want %#v", c.endedAfter, got, err, c.want)
		}
	}
}

// TestLastAlive checks that LastAlive is zero until an alive instant is
// recorded and then returns it.
func TestLastAlive(t *testing.T) {
	f := newFixture(t)
	if got, err := f.store.LastAlive(f.ctx, nil); err != nil || !got.IsZero() {
		t.Errorf("LastAlive of an empty store = %v, %v; want zero", got, err)
	}
	f.state(t, f.ctx, ptr(at(10)), nil, 0)
	if got, err := f.store.LastAlive(f.ctx, nil); err != nil || !got.IsZero() {
		t.Errorf("LastAlive with only a check time = %v, %v; want zero", got, err)
	}
	f.state(t, f.other, nil, ptr(at(7).In(time.FixedZone("east", 8*3600))), 0)
	got, err := f.store.LastAlive(f.other, nil)
	if err != nil || !reflect.DeepEqual(got, at(7)) {
		t.Errorf("LastAlive = %v, %v; want %v", got, err, at(7))
	}
}
