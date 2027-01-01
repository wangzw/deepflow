package assembly

import (
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

const (
	pend2 = ids.PendingID("00000004-0000-4000-8000-000000000002")
	pend3 = ids.PendingID("00000004-0000-4000-8000-000000000003")
	pend4 = ids.PendingID("00000004-0000-4000-8000-000000000004")
	hold1 = ids.HoldID("00000005-0000-4000-8000-000000000001")
	hold2 = ids.HoldID("00000005-0000-4000-8000-000000000002")
	hold3 = ids.HoldID("00000005-0000-4000-8000-000000000003")
)

// ledgerRig is a ledger source over a ledgertest.Fake that answers from the
// rig's records, with the project lister of an externalRig, called with a
// tenant's ctx and a non-nil tx.
type ledgerRig struct {
	*externalRig
	led *ledgertest.Fake
	// items, constraints, holds and pendings are returned whatever the
	// filter; changes are selected by project and number.
	items       []ledger.Item
	constraints []ledger.Constraint
	holds       []ledger.HoldRecord
	pendings    []ledger.PendingRecord
	changes     []ledger.Change
	// tenants are the tenants of the ctx of each ledger call.
	tenants []tenant.ID
	source  *ledgerSource
}

func newLedgerRig(t *testing.T) *ledgerRig {
	t.Helper()
	r := &ledgerRig{externalRig: newExternalRig(t)}
	r.led = &ledgertest.Fake{
		ListItemsFunc: func(ctx context.Context, _ *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
			r.note(ctx)
			items, next := pageOf(r.items, f.Cursor, f.Limit)
			return ledger.ItemPage{Items: items, Total: len(r.items), Next: next}, nil
		},
		ConstraintsFunc: func(ctx context.Context, _ *gorm.DB, _ ledger.ConstraintFilter) ([]ledger.Constraint, error) {
			r.note(ctx)
			return r.constraints, nil
		},
		HoldsFunc: func(ctx context.Context, _ *gorm.DB, _ ledger.HoldFilter) ([]ledger.HoldRecord, error) {
			r.note(ctx)
			return r.holds, nil
		},
		PendingsFunc: func(ctx context.Context, _ *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
			r.note(ctx)
			pendings, next := pageOf(r.pendings, f.Cursor, f.Limit)
			return ledger.PendingPage{Pendings: pendings, Total: len(r.pendings), Next: next}, nil
		},
		ChangesFunc: r.changesAfter,
	}
	r.source = newLedgerSource(r.lister, r.led)
	return r
}

func (r *ledgerRig) note(ctx context.Context) {
	id, _ := tenant.FromContext(ctx)
	r.tenants = append(r.tenants, id)
}

// pageOf returns the page of all that starts at the index cursor holds, at
// most limit long, and the cursor of the next page, empty after the last.
func pageOf[T any](all []T, cursor string, limit int) ([]T, string) {
	start, _ := strconv.Atoi(cursor)
	end := min(start+limit, len(all))
	if end == len(all) {
		return all[start:end], ""
	}
	return all[start:end], strconv.Itoa(end)
}

func (r *ledgerRig) changesAfter(ctx context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
	r.note(ctx)
	page := ledger.ChangePage{Next: q.After}
	for _, c := range r.changes {
		if c.Project != q.Project || c.Number <= q.After {
			continue
		}
		if len(page.Changes) == q.Limit {
			page.More = true
			break
		}
		page.Changes = append(page.Changes, c)
		page.Next = c.Number
	}
	return page, nil
}

// facts returns the facts of the source and fails the test on an error.
func (r *ledgerRig) facts() reconcile.LedgerFacts {
	r.t.Helper()
	f, err := r.source.Facts(r.ctx, r.tx)
	if err != nil {
		r.t.Fatalf("Facts: %v", err)
	}
	return f
}

// refused checks that Facts fails with an error naming each of names.
func (r *ledgerRig) refused(names ...string) {
	r.t.Helper()
	_, err := r.source.Facts(r.ctx, r.tx)
	if err == nil {
		r.t.Fatalf("Facts succeeded, want an error naming %q", names)
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			r.t.Errorf("error %q does not name %q", err, n)
		}
	}
}

// filters returns the argument of each call of method, in order.
func filters[F any](r *ledgerRig, method string) []F {
	var out []F
	for _, c := range r.led.Calls() {
		if c.Method == method {
			out = append(out, c.Args[0].(F))
		}
	}
	return out
}

func ledgerItem(id ids.ItemID, kind ledger.ItemKind, p ids.ProjectID, status ledger.Status, since time.Time) ledger.Item {
	return ledger.Item{ItemRecord: ledger.ItemRecord{ID: id, Kind: kind, Project: p}, Status: status, StatusSince: since}
}

func constraint(kind ledger.ConstraintKind, waiting, counterpart ids.ItemID, v ledger.ConstraintValue, registered time.Time) ledger.Constraint {
	k := ledger.ConstraintKey{Kind: kind, Waiting: waiting, Counterpart: counterpart}
	if kind == ledger.ConstraintDependency {
		k.Until, k.Blocks = ledger.UntilLanded, ledger.BlocksStart
	}
	return ledger.Constraint{ConstraintRecord: ledger.ConstraintRecord{Key: k, RegisteredAt: registered}, Value: v}
}

// openUnits makes unit1 and unit2 of projA and unitB of projB the open items.
func (r *ledgerRig) openUnits() {
	r.items = []ledger.Item{
		ledgerItem(unit1, ledger.ItemUnit, projA, ledger.StatusStarted, at(1)),
		ledgerItem(unit2, ledger.ItemUnit, projA, ledger.StatusRegistered, at(1)),
		ledgerItem(unitB, ledger.ItemUnit, projB, ledger.StatusStarted, at(1)),
	}
}

// TestLedgerOpenItems checks that every page of the items not ended becomes
// open-item facts with the item's own project, kind, status and the time the
// status began, and that an unknown kind or a page that does not advance
// fails the read.
func TestLedgerOpenItems(t *testing.T) {
	r := newLedgerRig(t)
	r.source.pageSize = 2
	r.items = []ledger.Item{
		ledgerItem(task1, ledger.ItemTask, projA, ledger.StatusStarted, at(1)),
		ledgerItem(unit1, ledger.ItemUnit, projA, ledger.StatusRegistered, at(2)),
		ledgerItem(work1, ledger.ItemWorkItem, projA, ledger.StatusStarted, at(3)),
		ledgerItem(unitB, ledger.ItemUnit, projB, ledger.StatusLanded, at(4)),
	}
	want := []reconcile.OpenItemFact{
		{Object: obj(reconcile.ObjectItem, projA, string(task1)), State: "started", Since: at(1), Type: reconcile.ItemTask},
		{Object: obj(reconcile.ObjectItem, projA, string(unit1)), State: "registered", Since: at(2), Type: reconcile.ItemUnit},
		{Object: obj(reconcile.ObjectItem, projA, string(work1)), State: "started", Since: at(3), Type: reconcile.ItemWorkItem},
		{Object: obj(reconcile.ObjectItem, projB, string(unitB)), State: "landed", Since: at(4), Type: reconcile.ItemUnit},
	}
	if got := r.facts().Open; !reflect.DeepEqual(got, want) {
		t.Errorf("Open = %+v, want %+v", got, want)
	}
	wantFilters := []ledger.ItemFilter{{Ended: ptr(false), Limit: 2}, {Ended: ptr(false), Cursor: "2", Limit: 2}}
	if got := filters[ledger.ItemFilter](r, "ListItems"); !reflect.DeepEqual(got, wantFilters) {
		t.Errorf("ListItems filters %+v, want %+v", got, wantFilters)
	}

	t.Run("unknown kind", func(t *testing.T) {
		r := newLedgerRig(t)
		r.items = []ledger.Item{ledgerItem(unit1, "epic", projA, ledger.StatusStarted, at(1))}
		r.refused(string(unit1), "epic")
	})
	t.Run("page not advancing", func(t *testing.T) {
		r := newLedgerRig(t)
		r.led.ListItemsFunc = func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
			return ledger.ItemPage{Next: "stuck"}, nil
		}
		r.refused("open items")
	})
}

// TestLedgerDependencies checks that each live dependency and wait of an open
// item becomes a fact with the waiting item's project, the counterpart, the
// written form of the dependency or wait, its value and its registration
// time, and that a constraint that cannot be converted fails the read.
func TestLedgerDependencies(t *testing.T) {
	r := newLedgerRig(t)
	r.openUnits()
	never := constraint(ledger.ConstraintDependency, unitB, unit1, ledger.NeverMet, at(7))
	never.Key.Until, never.Key.Blocks = ledger.UntilApproved, ledger.BlocksBoard
	r.constraints = []ledger.Constraint{
		constraint(ledger.ConstraintDependency, unit1, unitB, ledger.NotMet, at(5)),
		constraint(ledger.ConstraintWait, unit2, unit1, ledger.Met, at(6)),
		never,
	}
	want := []reconcile.DependencyFact{
		{Project: projA, From: unit1, To: unitB, Ref: "dependency:" + string(unit1) + ":" + string(unitB) + ":landed:start", Value: reconcile.NotMet, Since: at(5)},
		{Project: projA, From: unit2, To: unit1, Ref: "wait:" + string(unit2) + ":" + string(unit1), Value: reconcile.Met, Since: at(6)},
		{Project: projB, From: unitB, To: unit1, Ref: "dependency:" + string(unitB) + ":" + string(unit1) + ":approved:board", Value: reconcile.NeverMet, Since: at(7)},
	}
	if got := r.facts().Dependencies; !reflect.DeepEqual(got, want) {
		t.Errorf("Dependencies = %+v\nwant %+v", got, want)
	}
	if got, want := filters[ledger.ConstraintFilter](r, "Constraints"), []ledger.ConstraintFilter{{OpenWaiting: true}}; !reflect.DeepEqual(got, want) {
		t.Errorf("Constraints filters %+v, want %+v", got, want)
	}

	cases := []struct {
		name  string
		c     ledger.Constraint
		names []string
	}{
		{"unknown value", constraint(ledger.ConstraintWait, unit2, unit1, "", at(6)), []string{string(unit2), string(unit1)}},
		{"unknown kind", constraint("blocker", unit2, unit1, ledger.Met, at(6)), []string{string(unit2), string(unit1), "blocker"}},
		{"waiting item not open", constraint(ledger.ConstraintWait, work1, unit1, ledger.Met, at(6)), []string{string(work1), string(unit1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newLedgerRig(t)
			r.openUnits()
			r.constraints = []ledger.Constraint{c.c}
			r.refused(c.names...)
		})
	}
}

// TestLedgerHolds checks that the holds of the open items, released ones
// included, become facts with the item's project, the counterpart or nil,
// and the times placed and released; with no open item nothing is read, and
// a hold of an item not open fails the read.
func TestLedgerHolds(t *testing.T) {
	r := newLedgerRig(t)
	r.openUnits()
	r.items = append(r.items, ledgerItem(task1, ledger.ItemTask, projA, ledger.StatusStarted, at(0)))
	r.holds = []ledger.HoldRecord{
		{ID: hold1, Item: unit1, Reason: "definition-conflict", Counterpart: unitB, PlacedAt: at(2)},
		{ID: hold2, Item: unitB, Reason: "user-pause", PlacedAt: at(3)},
		{ID: hold3, Item: task1, Reason: "user-pause", PlacedAt: at(1), Released: &ledger.Removal{At: at(4), Reason: "resumed"}},
	}
	want := []reconcile.HoldFact{
		{Project: projA, Item: unit1, Counterpart: ptr(unitB), At: at(2)},
		{Project: projB, Item: unitB, At: at(3)},
		{Project: projA, Item: task1, At: at(1), ReleasedAt: ptr(at(4))},
	}
	if got := r.facts().Holds; !reflect.DeepEqual(got, want) {
		t.Errorf("Holds = %+v\nwant %+v", got, want)
	}
	wantFilters := []ledger.HoldFilter{{Items: []ids.ItemID{unit1, unit2, unitB, task1}, IncludeReleased: true}}
	if got := filters[ledger.HoldFilter](r, "Holds"); !reflect.DeepEqual(got, wantFilters) {
		t.Errorf("Holds filters %+v, want %+v", got, wantFilters)
	}

	t.Run("no open items", func(t *testing.T) {
		r := newLedgerRig(t)
		r.holds = []ledger.HoldRecord{{ID: hold1, Item: unit1, PlacedAt: at(2)}}
		if got := r.facts().Holds; got != nil {
			t.Errorf("Holds = %+v, want none", got)
		}
		if got := filters[ledger.HoldFilter](r, "Holds"); got != nil {
			t.Errorf("Holds read with %+v, want no read", got)
		}
	})
	t.Run("item not open", func(t *testing.T) {
		r := newLedgerRig(t)
		r.openUnits()
		r.holds = []ledger.HoldRecord{{ID: hold1, Item: work1, PlacedAt: at(2)}}
		r.refused(string(hold1), string(work1))
	})
}

// TestLedgerPending checks that every page of the pending items becomes facts
// with the subject's project and item, unanswered only when neither answered
// nor withdrawn, the time raised and the credential of a pending item on the
// project.
func TestLedgerPending(t *testing.T) {
	r := newLedgerRig(t)
	r.source.pageSize = 3
	r.pendings = []ledger.PendingRecord{
		{ID: pend1, Subject: ledger.PendingSubject{Project: projA, Item: unit1}, RaisedAt: at(1)},
		{ID: pend2, Subject: ledger.PendingSubject{Project: projA, Item: unit2}, RaisedAt: at(2), Answer: &ledger.PendingAnswer{At: at(3), Text: "go on"}},
		{ID: pend3, Subject: ledger.PendingSubject{Project: projB, Item: unitB}, RaisedAt: at(3), Withdrawn: &ledger.Removal{At: at(4), Reason: "moot"}},
		{ID: pend4, Subject: ledger.PendingSubject{Project: projA, Credential: "svc-a"}, RaisedAt: at(5)},
	}
	want := []reconcile.PendingFact{
		{Project: projA, ID: pend1, Items: []ids.ItemID{unit1}, Unanswered: true, Since: at(1)},
		{Project: projA, ID: pend2, Items: []ids.ItemID{unit2}, Since: at(2)},
		{Project: projB, ID: pend3, Items: []ids.ItemID{unitB}, Since: at(3)},
		{Project: projA, ID: pend4, Unanswered: true, Since: at(5), Credential: "svc-a"},
	}
	if got := r.facts().Pending; !reflect.DeepEqual(got, want) {
		t.Errorf("Pending = %+v\nwant %+v", got, want)
	}
	wantFilters := []ledger.PendingFilter{{Limit: 3}, {Cursor: "3", Limit: 3}}
	if got := filters[ledger.PendingFilter](r, "Pendings"); !reflect.DeepEqual(got, wantFilters) {
		t.Errorf("Pendings filters %+v, want %+v", got, wantFilters)
	}
}

// TestLedgerUnprocessed checks that the items of each confirmed project's
// changes after its position are listed once each, a project missing from the
// positions reading from 0, a change of the project alone naming no item, and
// that a position the ledger cannot number or a page that does not advance
// fails the read naming the project.
func TestLedgerUnprocessed(t *testing.T) {
	item := func(p ids.ProjectID, id ids.ItemID) reconcile.Object { return obj(reconcile.ObjectItem, p, string(id)) }
	r := newLedgerRig(t)
	r.source.pageSize = 2
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	r.changes = []ledger.Change{
		{Number: 3, Project: projA, Item: unit1},
		{Number: 4, Project: projB, Item: unitB},
		{Number: 5, Project: projA, Item: unit2},
		{Number: 6, Project: projA},
		{Number: 7, Project: projA, Item: unit1},
		{Number: 8, Project: projC, Item: task1},
	}
	cases := []struct {
		name      string
		positions reconcile.Positions
		want      []reconcile.Object
		// reads are the After of each Changes call per project.
		reads map[ids.ProjectID][]int64
	}{
		{
			name:      "after the position",
			positions: reconcile.Positions{projA: 3},
			want:      []reconcile.Object{item(projA, unit2), item(projA, unit1), item(projB, unitB)},
			reads:     map[ids.ProjectID][]int64{projA: {3, 6}, projB: {0}},
		},
		{
			name:  "each item once",
			want:  []reconcile.Object{item(projA, unit1), item(projA, unit2), item(projB, unitB)},
			reads: map[ids.ProjectID][]int64{projA: {0, 5}, projB: {0}},
		},
		{
			name:      "nothing after",
			positions: reconcile.Positions{projA: 7, projB: 4, projC: 0},
			reads:     map[ids.ProjectID][]int64{projA: {7}, projB: {4}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := len(r.led.Calls())
			got, err := r.source.Unprocessed(r.ctx, r.tx, c.positions)
			if err != nil {
				t.Fatalf("Unprocessed: %v", err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("Unprocessed = %+v, want %+v", got, c.want)
			}
			reads := map[ids.ProjectID][]int64{}
			for _, call := range r.led.Calls()[before:] {
				q := call.Args[0].(ledger.ChangeQuery)
				if q.Limit != 2 {
					t.Errorf("Changes of %s read %d changes, want 2", q.Project, q.Limit)
				}
				reads[q.Project] = append(reads[q.Project], q.After)
			}
			if !reflect.DeepEqual(reads, c.reads) {
				t.Errorf("Changes read after %v, want %v", reads, c.reads)
			}
		})
	}

	t.Run("position past the ledger's numbers", func(t *testing.T) {
		_, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projB: math.MaxInt64 + 1})
		if err == nil || !strings.Contains(err.Error(), string(projB)) {
			t.Errorf("Unprocessed: %v, want an error naming %s", err, projB)
		}
	})
	t.Run("page not advancing", func(t *testing.T) {
		r := newLedgerRig(t)
		r.confirm(projA, "alpha")
		r.led.ChangesFunc = func(_ context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
			return ledger.ChangePage{Next: q.After, More: true}, nil
		}
		_, err := r.source.Unprocessed(r.ctx, r.tx, nil)
		if err == nil || !strings.Contains(err.Error(), string(projA)) {
			t.Errorf("Unprocessed: %v, want an error naming %s", err, projA)
		}
	})
}

// TestLedgerUsesCallerTx checks that the ledger source runs every query of
// the ledger and of the project lister in the caller's tx and tenant, and
// returns the error of a failing query unchanged.
func TestLedgerUsesCallerTx(t *testing.T) {
	r := newLedgerRig(t)
	r.source.pageSize = 1
	r.confirm(projA, "alpha")
	r.openUnits()
	r.constraints = []ledger.Constraint{constraint(ledger.ConstraintWait, unit2, unit1, ledger.Met, at(6))}
	r.holds = []ledger.HoldRecord{{ID: hold1, Item: unit1, PlacedAt: at(2)}}
	r.pendings = []ledger.PendingRecord{
		{ID: pend1, Subject: ledger.PendingSubject{Project: projA, Item: unit1}, RaisedAt: at(1)},
		{ID: pend2, Subject: ledger.PendingSubject{Project: projA}, RaisedAt: at(2)},
	}
	r.changes = []ledger.Change{{Number: 1, Project: projA, Item: unit1}, {Number: 2, Project: projA, Item: unit2}}
	r.facts()
	if _, err := r.source.Unprocessed(r.ctx, r.tx, nil); err != nil {
		t.Fatalf("Unprocessed: %v", err)
	}

	calls := r.led.Calls()
	var methods []string
	for _, c := range calls {
		if c.Tx != r.tx {
			t.Errorf("%s ran in tx %p, want the caller's %p", c.Method, c.Tx, r.tx)
		}
		methods = append(methods, c.Method)
	}
	slices.Sort(methods)
	want := []string{"Changes", "Changes", "Constraints", "Holds", "ListItems", "ListItems", "ListItems", "Pendings", "Pendings"}
	if !reflect.DeepEqual(methods, want) {
		t.Errorf("ledger calls %q, want %q", methods, want)
	}
	if len(r.tenants) != len(calls) {
		t.Errorf("%d ledger calls noted, want %d", len(r.tenants), len(calls))
	}
	for i, id := range r.tenants {
		if id != "tenant-a" {
			t.Errorf("ledger call %d ran in tenant %q, want tenant-a", i, id)
		}
	}
	for _, c := range r.ext.Calls() {
		if c.Tx != r.tx {
			t.Errorf("external %s ran in tx %p, want the caller's %p", c.Method, c.Tx, r.tx)
		}
	}

	boom := errors.New("ledger failed")
	failing := map[string]func(f *ledgertest.Fake){
		"ListItems": func(f *ledgertest.Fake) {
			f.ListItemsFunc = func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
				return ledger.ItemPage{}, boom
			}
		},
		"Constraints": func(f *ledgertest.Fake) {
			f.ConstraintsFunc = func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
				return nil, boom
			}
		},
		"Holds": func(f *ledgertest.Fake) {
			f.HoldsFunc = func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) { return nil, boom }
		},
		"Pendings": func(f *ledgertest.Fake) {
			f.PendingsFunc = func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
				return ledger.PendingPage{}, boom
			}
		},
	}
	for m, fail := range failing {
		t.Run(m+" error unchanged", func(t *testing.T) {
			r := newLedgerRig(t)
			r.openUnits()
			fail(r.led)
			if _, err := r.source.Facts(r.ctx, r.tx); !errors.Is(err, boom) {
				t.Errorf("Facts: %v, want %v", err, boom)
			}
		})
	}
	t.Run("Changes error unchanged", func(t *testing.T) {
		r := newLedgerRig(t)
		r.confirm(projA, "alpha")
		r.led.ChangesFunc = func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
			return ledger.ChangePage{}, boom
		}
		if _, err := r.source.Unprocessed(r.ctx, r.tx, nil); !errors.Is(err, boom) {
			t.Errorf("Unprocessed: %v, want %v", err, boom)
		}
	})
	t.Run("ListProjects error unchanged", func(t *testing.T) {
		r := newLedgerRig(t)
		r.ext.FailAlways(externaltest.MethodListProjects, boom)
		if _, err := r.source.Unprocessed(r.ctx, r.tx, nil); !errors.Is(err, boom) {
			t.Errorf("Unprocessed: %v, want %v", err, boom)
		}
	})
}

// TestLedgerRefusesZeroInstants checks that a zero time on an open item, a
// constraint, a hold or a pending item fails the read naming the record.
func TestLedgerRefusesZeroInstants(t *testing.T) {
	cases := []struct {
		name  string
		setup func(r *ledgerRig)
		names []string
	}{
		{"item", func(r *ledgerRig) {
			r.items[0].StatusSince = time.Time{}
		}, []string{string(unit1)}},
		{"constraint", func(r *ledgerRig) {
			r.constraints = []ledger.Constraint{constraint(ledger.ConstraintDependency, unit1, unitB, ledger.NotMet, time.Time{})}
		}, []string{string(unit1), string(unitB)}},
		{"hold placed", func(r *ledgerRig) {
			r.holds = []ledger.HoldRecord{{ID: hold1, Item: unit1}}
		}, []string{string(hold1)}},
		{"hold released", func(r *ledgerRig) {
			r.holds = []ledger.HoldRecord{{ID: hold1, Item: unit1, PlacedAt: at(2), Released: &ledger.Removal{Reason: "resumed"}}}
		}, []string{string(hold1)}},
		{"pending", func(r *ledgerRig) {
			r.pendings = []ledger.PendingRecord{{ID: pend1, Subject: ledger.PendingSubject{Project: projA, Item: unit1}}}
		}, []string{string(pend1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newLedgerRig(t)
			r.openUnits()
			c.setup(r)
			r.refused(c.names...)
		})
	}
}
