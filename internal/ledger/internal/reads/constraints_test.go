package reads_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// constraintRecorder is a Mem that records every Load scope and every
// constraint and hold query, and hands back the lists of Waiters, Holds and
// HoldsNaming in descending order so that a test sees the reader sort them.
type constraintRecorder struct {
	*Mem
	scopes      []model.Scope
	constraints []model.ConstraintQuery
	holds       []model.HoldQuery
	lookups     int
	waiters     int
}

func (m *constraintRecorder) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	m.scopes = append(m.scopes, s)
	return m.Mem.Load(ctx, tx, s)
}

func (m *constraintRecorder) Items(ctx context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	m.lookups++
	return m.Mem.Items(ctx, tx, q)
}

func (m *constraintRecorder) Constraints(ctx context.Context, tx *gorm.DB, q model.ConstraintQuery) ([]ledger.ConstraintRecord, error) {
	m.lookups++
	m.constraints = append(m.constraints, q)
	return m.Mem.Constraints(ctx, tx, q)
}

func (m *constraintRecorder) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	m.lookups++
	m.waiters++
	got, err := m.Mem.Waiters(ctx, tx, items)
	for _, list := range got {
		slices.Reverse(list)
	}
	return got, err
}

func (m *constraintRecorder) Holds(ctx context.Context, tx *gorm.DB, q model.HoldQuery) ([]ledger.HoldRecord, error) {
	m.lookups++
	m.holds = append(m.holds, q)
	got, err := m.Mem.Holds(ctx, tx, q)
	slices.Reverse(got)
	return got, err
}

func (m *constraintRecorder) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
	m.lookups++
	got, err := m.Mem.HoldsNaming(ctx, tx, items)
	for _, list := range got {
		slices.Reverse(list)
	}
	return got, err
}

func newConstraintReader(t *testing.T, book *model.Book) (*reads.Reader, *constraintRecorder) {
	t.Helper()
	rec := &constraintRecorder{Mem: NewMem(book)}
	r, err := reads.New(reads.Config{DB: sqlitetest.Open(t).DB(), Store: rec, Lookup: rec})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, rec
}

// pairs returns the waiting item, counterpart and value of each constraint.
func pairs(list []ledger.Constraint) [][3]string {
	out := [][3]string{}
	for _, c := range list {
		out = append(out, [3]string{string(c.Key.Waiting), string(c.Key.Counterpart), string(c.Value)})
	}
	return out
}

func pair(waiting, counterpart ids.ItemID, v ledger.ConstraintValue) [3]string {
	return [3]string{string(waiting), string(counterpart), string(v)}
}

// TestConstraintsValues checks every value on the fixture, the empty value of
// a removed dependency and a cancelled wait, and that the zero filter costs a
// fixed number of statements.
func TestConstraintsValues(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	got, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{})
	if err != nil {
		t.Fatalf("Constraints: %v", err)
	}
	want := [][3]string{
		pair(UnitBlocked, UnitLanded, ledger.Met),
		pair(UnitBlocked, TaskEnded, ledger.Met),
		pair(UnitBlocked, UnitStartedB, ledger.NotMet),
		pair(UnitOfEndedTask, UnitCancelled, ledger.NeverMet),
		pair(UnitStartableB, WorkItemCompleted, ledger.Met),
		pair(UnitStartableB, UnitLanded, ledger.Met),
	}
	if !reflect.DeepEqual(pairs(got), want) {
		t.Errorf("Constraints = %v, want %v", pairs(got), want)
	}
	if len(rec.scopes) > 2 || len(rec.constraints) != 1 || rec.lookups != 1 {
		t.Errorf("Constraints made %d Load rounds and %d Lookup calls, want at most 2 and 1", len(rec.scopes), rec.lookups)
	}

	all, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{IncludeRemoved: true})
	if err != nil {
		t.Fatalf("Constraints(IncludeRemoved): %v", err)
	}
	var empty []ledger.ConstraintRecord
	for _, c := range all {
		if c.Removed != nil {
			empty = append(empty, c.ConstraintRecord)
			if c.Value != "" {
				t.Errorf("removed %+v has value %q, want none", c.Key, c.Value)
			}
		}
	}
	if len(all) != 8 || len(empty) != 2 {
		t.Errorf("Constraints(IncludeRemoved) = %d records, %d removed, want 8 and 2", len(all), len(empty))
	}
}

// TestConstraintsFilters checks that the filter reaches the port and that an
// unknown identifier selects nothing.
func TestConstraintsFilters(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	ctx := tenantContext(t)
	f := ledger.ConstraintFilter{
		Waiting: []ids.ItemID{UnitBlocked}, Counterparts: []ids.ItemID{UnitLanded}, Project: ProjectA, IncludeRemoved: true,
	}
	got, err := r.Constraints(ctx, nil, f)
	if err != nil || !reflect.DeepEqual(pairs(got), [][3]string{pair(UnitBlocked, UnitLanded, ledger.Met)}) {
		t.Errorf("Constraints(%+v) = %v, %v, want UnitBlocked on UnitLanded", f, pairs(got), err)
	}
	wantQuery := model.ConstraintQuery{Waiting: f.Waiting, Counterparts: f.Counterparts, Project: ProjectA, IncludeRemoved: true}
	if !reflect.DeepEqual(rec.constraints, []model.ConstraintQuery{wantQuery}) {
		t.Errorf("port queries = %+v, want %+v", rec.constraints, wantQuery)
	}

	got, err = r.Constraints(ctx, nil, ledger.ConstraintFilter{Project: ProjectB})
	if err != nil || len(got) != 2 || got[0].Key.Waiting != UnitStartableB {
		t.Errorf("Constraints(project B) = %v, %v, want the two of UnitStartableB", pairs(got), err)
	}
	got, err = r.Constraints(ctx, nil, ledger.ConstraintFilter{Counterparts: []ids.ItemID{UnknownItem}})
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("Constraints(unknown) = %#v, %v, want an empty result and no error", got, err)
	}
}

// TestConstraintsOpenWaiting checks that a constraint whose waiting item has
// ended is left out, and that this costs no further Load round.
func TestConstraintsOpenWaiting(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	got, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{OpenWaiting: true})
	if err != nil {
		t.Fatalf("Constraints: %v", err)
	}
	for _, c := range got {
		if c.Key.Waiting == UnitOfEndedTask {
			t.Errorf("Constraints(OpenWaiting) has %+v, whose waiting item landed", c.Key)
		}
	}
	if len(got) != 5 || len(rec.scopes) > 2 {
		t.Errorf("Constraints(OpenWaiting) = %d records in %d Load rounds, want 5 in at most 2", len(got), len(rec.scopes))
	}
	if !slices.Contains(rec.scopes[0].Items, UnitOfEndedTask) {
		t.Errorf("first Load scope = %+v, want it to name the waiting items", rec.scopes[0])
	}
}

// TestConstraintsOrderTies checks that two records equal in key and
// registration time, differing only in whether they were removed, come out in
// one order whichever order the port returns them in.
func TestConstraintsOrderTies(t *testing.T) {
	at := time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)
	key := ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: UnitBlocked, Counterpart: UnitStartedB,
		Until: ledger.UntilStarted, Blocks: ledger.BlocksPlan,
	}
	live := ledger.ConstraintRecord{Key: key, Reason: "needs it", RegisteredAt: at}
	removed := live
	removed.Removed = &ledger.Removal{At: at}
	for _, c := range []struct {
		name    string
		records []ledger.ConstraintRecord
	}{
		{"live first", []ledger.ConstraintRecord{live, removed}},
		{"removed first", []ledger.ConstraintRecord{removed, live}},
	} {
		book := Fixture()
		book.Constraints = append(book.Constraints, c.records...)
		r, _ := newConstraintReader(t, book)
		got, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{
			Waiting: []ids.ItemID{UnitBlocked}, Counterparts: []ids.ItemID{UnitStartedB}, IncludeRemoved: true,
		})
		if err != nil {
			t.Fatalf("%s: Constraints: %v", c.name, err)
		}
		var removals []bool
		for _, g := range got {
			if g.Key == key {
				removals = append(removals, g.Removed != nil)
			}
		}
		if !slices.Equal(removals, []bool{true, false}) {
			t.Errorf("%s: removed flags of the tied records = %v, want [true false]", c.name, removals)
		}
	}
}

// TestConstraintsOrder checks the documented order with records the port
// returns in reverse: by counterpart, kind, until, blocks and registration.
func TestConstraintsOrder(t *testing.T) {
	book := Fixture()
	at := time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)
	landed := ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: UnitBlocked, Counterpart: UnitStartedB,
		Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
	}
	started := landed
	started.Until, started.Blocks = ledger.UntilStarted, ledger.BlocksPlan
	book.Constraints = append(book.Constraints,
		ledger.ConstraintRecord{Key: started, RegisteredAt: at},
		ledger.ConstraintRecord{Key: landed, RegisteredAt: at, Removed: &ledger.Removal{At: at}},
	)
	slices.Reverse(book.Constraints)
	r, _ := newConstraintReader(t, book)
	got, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{
		Waiting: []ids.ItemID{UnitBlocked}, Counterparts: []ids.ItemID{UnitStartedB}, IncludeRemoved: true,
	})
	if err != nil {
		t.Fatalf("Constraints: %v", err)
	}
	type row struct {
		until   ledger.Until
		removed bool
		value   ledger.ConstraintValue
	}
	var rows []row
	for _, c := range got {
		rows = append(rows, row{c.Key.Until, c.Removed != nil, c.Value})
	}
	want := []row{{ledger.UntilLanded, true, ""}, {ledger.UntilLanded, false, ledger.NotMet}, {ledger.UntilStarted, false, ledger.Met}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("order = %v, want %v", rows, want)
	}

	whole, err := r.Constraints(tenantContext(t), nil, ledger.ConstraintFilter{IncludeRemoved: true})
	if err != nil {
		t.Fatalf("Constraints: %v", err)
	}
	if !slices.IsSortedFunc(whole, func(a, b ledger.Constraint) int {
		return stringsCompare(string(a.Key.Waiting)+string(a.Key.Counterpart), string(b.Key.Waiting)+string(b.Key.Counterpart))
	}) {
		t.Errorf("Constraints are not in ascending order of waiting item and counterpart: %v", pairs(whole))
	}
}

func stringsCompare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// TestWaitersIncludeWorkItems checks that an item nothing waits on directly is
// found through its work item, that an ended waiter is listed, and that the
// port's order is not relied on.
func TestWaitersIncludeWorkItems(t *testing.T) {
	r, _ := newConstraintReader(t, Fixture())
	got, err := r.Waiters(tenantContext(t), nil, []ids.ItemID{UnitReturned, UnitLanded, UnitCancelled, UnitLanded})
	if err != nil {
		t.Fatalf("Waiters: %v", err)
	}
	want := map[ids.ItemID][]ids.ItemID{
		UnitReturned:  {UnitStartableB},
		UnitLanded:    {UnitBlocked, UnitStartableB},
		UnitCancelled: {UnitOfEndedTask},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Waiters = %v, want %v", got, want)
	}
	if empty, err := r.Waiters(tenantContext(t), nil, nil); err != nil || len(empty) != 0 {
		t.Errorf("Waiters(nil) = %v, %v, want an empty result", empty, err)
	}
}

// TestWaitersTaskNotUnits checks that a task is not expanded to its units.
func TestWaitersTaskNotUnits(t *testing.T) {
	r, _ := newConstraintReader(t, Fixture())
	got, err := r.Waiters(tenantContext(t), nil, []ids.ItemID{TaskB, UnitStartedB, TaskEnded})
	if err != nil {
		t.Fatalf("Waiters: %v", err)
	}
	want := map[ids.ItemID][]ids.ItemID{UnitStartedB: {UnitBlocked}, TaskEnded: {UnitBlocked}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Waiters = %v, want %v, with nothing for %s whose unit is waited on", got, want, TaskB)
	}
}

// TestWaitersUnknown checks that the first unknown identifier fails the query
// before the port is asked for waiters.
func TestWaitersUnknown(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	const other ids.ItemID = "00000000-0000-7000-8000-04fffffffffe"
	for name, call := range map[string]func() error{
		"Waiters": func() error {
			_, err := r.Waiters(tenantContext(t), nil, []ids.ItemID{UnitLanded, other, UnknownItem})
			return err
		},
		"HoldsNaming": func() error {
			_, err := r.HoldsNaming(tenantContext(t), nil, []ids.ItemID{UnitLanded, other, UnknownItem})
			return err
		},
	} {
		var nf *ledger.NotFoundError
		if err := call(); !errors.As(err, &nf) || nf.Kind != ledger.RecordKindItem || nf.ID != string(other) {
			t.Errorf("%s error = %v, want *NotFoundError for %s", name, err, other)
		}
	}
	if rec.waiters != 0 {
		t.Errorf("the port was asked for waiters %d times after an unknown item", rec.waiters)
	}
}

// TestHoldsFilters checks that the filter reaches the port and that the holds
// are in ascending order of identifier.
func TestHoldsFilters(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	ctx := tenantContext(t)
	got, err := r.Holds(ctx, nil, ledger.HoldFilter{IncludeReleased: true})
	if err != nil || !slices.Equal(holdIDsOf(got), []ids.HoldID{HoldOpen, HoldNaming, HoldReleased}) {
		t.Errorf("Holds(IncludeReleased) = %v, %v, want all three in order", holdIDsOf(got), err)
	}
	f := ledger.HoldFilter{Items: []ids.ItemID{UnitBlocked, UnitStartedB}, Project: ProjectB}
	got, err = r.Holds(ctx, nil, f)
	if err != nil || !slices.Equal(holdIDsOf(got), []ids.HoldID{HoldNaming}) {
		t.Errorf("Holds(%+v) = %v, %v, want %s", f, holdIDsOf(got), err, HoldNaming)
	}
	if want := (model.HoldQuery{Items: f.Items, Project: ProjectB}); rec.holds[1].Project != want.Project || !slices.Equal(rec.holds[1].Items, want.Items) || rec.holds[1].IncludeReleased {
		t.Errorf("port query = %+v, want %+v", rec.holds[1], want)
	}
	none, err := r.Holds(ctx, nil, ledger.HoldFilter{Items: []ids.ItemID{UnknownItem}})
	if err != nil || none == nil || len(none) != 0 {
		t.Errorf("Holds(unknown) = %#v, %v, want an empty result", none, err)
	}
}

func holdIDsOf(list []ledger.HoldRecord) []ids.HoldID {
	out := []ids.HoldID{}
	for _, h := range list {
		out = append(out, h.ID)
	}
	return out
}

// TestHoldsNamingUnreleased checks that a released hold does not count and
// that several holds naming one item come in ascending order of identifier.
func TestHoldsNamingUnreleased(t *testing.T) {
	book := Fixture()
	const later ids.HoldID = "00000000-0000-7000-8000-06000000ff01"
	extra := book.Holds[HoldNaming]
	extra.ID = later
	book.Holds[later] = extra
	r, _ := newConstraintReader(t, book)
	got, err := r.HoldsNaming(tenantContext(t), nil, []ids.ItemID{UnitReturned, UnitStartedB, UnitReturned})
	if err != nil {
		t.Fatalf("HoldsNaming: %v", err)
	}
	if len(got) != 1 || !slices.Equal(holdIDsOf(got[UnitReturned]), []ids.HoldID{HoldNaming, later}) {
		t.Errorf("HoldsNaming = %v, want %s and %s for %s and nothing for %s (its hold %s is released)",
			got, HoldNaming, later, UnitReturned, UnitStartedB, HoldReleased)
	}
}

// TestConstraintQueriesRequireTenant checks that each query fails without a
// tenant, whatever its arguments, before it reads.
func TestConstraintQueriesRequireTenant(t *testing.T) {
	r, rec := newConstraintReader(t, Fixture())
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"Constraints": func() error { _, err := r.Constraints(ctx, nil, ledger.ConstraintFilter{}); return err },
		"Waiters":     func() error { _, err := r.Waiters(ctx, nil, nil); return err },
		"Holds":       func() error { _, err := r.Holds(ctx, nil, ledger.HoldFilter{}); return err },
		"HoldsNaming": func() error { _, err := r.HoldsNaming(ctx, nil, []ids.ItemID{UnitLanded}); return err },
	} {
		if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s error = %v, want one matching ErrNoTenantInContext", name, err)
		}
	}
	if rec.lookups != 0 || len(rec.scopes) != 0 {
		t.Errorf("%d Lookup calls and %d Load rounds without a tenant, want none", rec.lookups, len(rec.scopes))
	}
}
