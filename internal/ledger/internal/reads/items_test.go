package reads_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// recorder is a Mem that records every Load scope and every item query.
type recorder struct {
	*Mem
	scopes  []model.Scope
	queries []model.ItemQuery
}

func (m *recorder) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	m.scopes = append(m.scopes, s)
	return m.Mem.Load(ctx, tx, s)
}

func (m *recorder) Items(ctx context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	m.queries = append(m.queries, q)
	return m.Mem.Items(ctx, tx, q)
}

func tenantContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("reads-tenant"))
}

// newMemReader returns a Reader over Fixture, on a database without tables.
func newMemReader(t *testing.T) (*reads.Reader, *recorder) {
	t.Helper()
	rec := &recorder{Mem: NewMem(Fixture())}
	r, err := reads.New(reads.Config{DB: sqlitetest.Open(t).DB(), Store: rec, Lookup: rec})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, rec
}

func idsOf(items []ledger.Item) []ids.ItemID {
	out := make([]ids.ItemID, len(items))
	for i, it := range items {
		out[i] = it.ID
	}
	return out
}

func listIDs(t *testing.T, r *reads.Reader, f ledger.ItemFilter) ([]ids.ItemID, ledger.ItemPage) {
	t.Helper()
	if f.Limit == 0 {
		f.Limit = 1000
	}
	page, err := r.ListItems(tenantContext(t), nil, f)
	if err != nil {
		t.Fatalf("ListItems(%+v): %v", f, err)
	}
	return idsOf(page.Items), page
}

func wantIDs(t *testing.T, what string, got, want []ids.ItemID) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

// TestItemsView checks the derived values of the items returned.
func TestItemsView(t *testing.T) {
	r, _ := newMemReader(t)
	got, err := r.Items(tenantContext(t), nil, []ids.ItemID{UnitReturned, UnitLanded, UnitStartableB})
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("Items returned %d items, want 3", len(got))
	}
	if got[0].Status != ledger.StatusStarted || got[0].Kind != ledger.ItemUnit || got[0].Task != TaskA {
		t.Errorf("unit returned = %s %s task %s", got[0].Kind, got[0].Status, got[0].Task)
	}
	if got[1].Status != ledger.StatusLanded || got[1].Issue != nil {
		t.Errorf("unit landed = %s issue %v, want landed and no issue", got[1].Status, got[1].Issue)
	}
	if got[2].Status != ledger.StatusRegistered || got[2].Issue == nil || got[2].Issue.Ref != "issue-ref-6" {
		t.Errorf("unit startable = %s issue %v", got[2].Status, got[2].Issue)
	}
}

// TestItemsOrderAndDuplicates checks one result per identifier, in the order
// given, a repeated identifier included, and the empty list.
func TestItemsOrderAndDuplicates(t *testing.T) {
	r, rec := newMemReader(t)
	in := []ids.ItemID{UnitLanded, TaskA, UnitLanded}
	got, err := r.Items(tenantContext(t), nil, in)
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	wantIDs(t, "Items", idsOf(got), in)
	empty, err := r.Items(tenantContext(t), nil, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("Items(nil) = %v, %v; want an empty result", empty, err)
	}
	for _, s := range rec.scopes {
		if len(s.Items) == 0 {
			t.Errorf("Load with empty scope %+v", s)
		}
	}
}

// TestItemsUnknown checks that the first unknown identifier in the order given
// fails the query.
func TestItemsUnknown(t *testing.T) {
	r, _ := newMemReader(t)
	other := ids.ItemID("00000000-0000-7000-8000-04fffffffffe")
	_, err := r.Items(tenantContext(t), nil, []ids.ItemID{TaskA, other, UnknownItem})
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindItem || nf.ID != string(other) {
		t.Fatalf("error = %v, want NotFoundError for %s", err, other)
	}
}

// TestItemTaskResolution checks the task of a work item, a unit and a task,
// and that the ancestors cost at most two more Load rounds.
func TestItemTaskResolution(t *testing.T) {
	r, rec := newMemReader(t)
	in := []ids.ItemID{WorkItemCompleted, WorkItemStarted, UnitLanded, TaskEnded, UnitOfEndedTask}
	got, err := r.Items(tenantContext(t), nil, in)
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	want := []ids.ItemID{TaskA, TaskA, TaskA, TaskEnded, TaskEnded}
	for i, it := range got {
		if it.Task != want[i] {
			t.Errorf("task of %s = %s, want %s", it.ID, it.Task, want[i])
		}
	}
	if len(rec.scopes) > 3 {
		t.Errorf("Load ran %d rounds, want at most 3", len(rec.scopes))
	}
}

// TestListItemsFilters checks the filters that only stored attributes decide.
func TestListItemsFilters(t *testing.T) {
	r, _ := newMemReader(t)
	cases := []struct {
		name string
		f    ledger.ItemFilter
		want []ids.ItemID
	}{
		{
			"project",
			ledger.ItemFilter{Project: ProjectB},
			[]ids.ItemID{TaskB, UnitStartedB, UnitStartableB, UnitApprovedReturned, UnitReworkedApproved},
		},
		{"kinds", ledger.ItemFilter{Kinds: []ledger.ItemKind{ledger.ItemWorkItem}}, []ids.ItemID{WorkItemCompleted, WorkItemStarted}},
		{"parent", ledger.ItemFilter{Parent: UnitReturned}, []ids.ItemID{WorkItemCompleted, WorkItemStarted}},
		{"requirement", ledger.ItemFilter{Requirement: RequirementA}, []ids.ItemID{TaskA}},
		{"report", ledger.ItemFilter{Report: ReportA}, []ids.ItemID{TaskEnded}},
		{"project and kind", ledger.ItemFilter{Project: ProjectA, Kinds: []ledger.ItemKind{ledger.ItemTask}}, []ids.ItemID{TaskA, TaskEnded}},
		{"unknown parent", ledger.ItemFilter{Parent: UnknownItem}, []ids.ItemID{}},
	}
	for _, c := range cases {
		got, page := listIDs(t, r, c.f)
		wantIDs(t, c.name, got, c.want)
		if page.Total != len(c.want) {
			t.Errorf("%s total = %d, want %d", c.name, page.Total, len(c.want))
		}
	}
}

// TestListItemsEnded checks the filters on whether an item ended and when.
func TestListItemsEnded(t *testing.T) {
	r, _ := newMemReader(t)
	yes, no := true, false
	all, _ := listIDs(t, r, ledger.ItemFilter{Ended: &yes})
	wantIDs(t, "ended", all, []ids.ItemID{WorkItemCompleted, UnitLanded, UnitCancelled, TaskEnded, UnitOfEndedTask})
	open, _ := listIDs(t, r, ledger.ItemFilter{Ended: &no})
	if len(open) != 9 {
		t.Errorf("open items = %v, want 9", open)
	}
	since := map[ids.ItemID]time.Time{}
	page, err := r.Items(tenantContext(t), nil, []ids.ItemID{UnitLanded, UnitCancelled, UnitOfEndedTask})
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	for _, it := range page {
		since[it.ID] = it.StatusSince
	}
	got, _ := listIDs(t, r, ledger.ItemFilter{EndedFrom: since[UnitLanded], EndedTo: since[UnitOfEndedTask]})
	wantIDs(t, "range", got, []ids.ItemID{UnitLanded, UnitCancelled})
	got, _ = listIDs(t, r, ledger.ItemFilter{EndedFrom: since[UnitCancelled], Ended: &yes})
	wantIDs(t, "from, inclusive", got, []ids.ItemID{UnitCancelled, TaskEnded, UnitOfEndedTask})
	got, _ = listIDs(t, r, ledger.ItemFilter{EndedFrom: since[UnitLanded], Ended: &no})
	wantIDs(t, "not ended with a bound", got, []ids.ItemID{})
}

// TestListItemsStatuses checks the filter on the current status and that it
// narrows the candidates by the events that can make the status.
func TestListItemsStatuses(t *testing.T) {
	r, rec := newMemReader(t)
	got, page := listIDs(t, r, ledger.ItemFilter{Statuses: []ledger.Status{ledger.StatusStarted}, Limit: 1})
	wantIDs(t, "started", got, []ids.ItemID{UnitReturned})
	if page.Total != 5 {
		t.Errorf("total of started = %d, want 5", page.Total)
	}
	got, _ = listIDs(t, r, ledger.ItemFilter{Statuses: []ledger.Status{ledger.StatusRegistered, ledger.StatusCancelled}, Kinds: []ledger.ItemKind{ledger.ItemUnit}})
	wantIDs(t, "registered or cancelled units", got, []ids.ItemID{UnitCancelled, UnitBlocked, UnitStartableB})
	last := rec.queries[len(rec.queries)-1]
	want := []ledger.EventKind{ledger.EventCancelled, ledger.EventCreated, ledger.EventReopened}
	if !slices.Equal(last.LatestStateKinds, want) {
		t.Errorf("LatestStateKinds = %v, want %v", last.LatestStateKinds, want)
	}
	got, _ = listIDs(t, r, ledger.ItemFilter{Statuses: []ledger.Status{ledger.StatusStarted}, EndedFrom: time.Unix(1, 0)})
	wantIDs(t, "started and ended", got, []ids.ItemID{})
}

// TestListItemsPagingCoversAll checks that pages of any limit concatenate to
// the unpaged result and carry the same total.
func TestListItemsPagingCoversAll(t *testing.T) {
	r, _ := newMemReader(t)
	yes := true
	for _, f := range []ledger.ItemFilter{{}, {Ended: &yes}} {
		f.Limit = 1000
		want, _ := listIDs(t, r, f)
		for _, limit := range []int{1, 2, 3, 1000} {
			f.Limit = limit
			var got []ids.ItemID
			for pages := 0; ; pages++ {
				ids, page := listIDs(t, r, f)
				got = append(got, ids...)
				if page.Total != len(want) {
					t.Fatalf("limit %d: total = %d, want %d", limit, page.Total, len(want))
				}
				if page.Next == "" {
					break
				}
				if len(ids) != limit || pages > len(want) {
					t.Fatalf("limit %d: page of %d with next %q", limit, len(ids), page.Next)
				}
				f.Cursor = page.Next
			}
			f.Cursor = ""
			wantIDs(t, "concatenated pages", got, want)
		}
	}
}

// TestListItemsInvalidQuery checks that a limit out of range and a cursor
// another method gave fail the query.
func TestListItemsInvalidQuery(t *testing.T) {
	r, _ := newMemReader(t)
	for _, f := range []ledger.ItemFilter{
		{Limit: 0}, {Limit: -1}, {Limit: 1001}, {Limit: 5, Cursor: "not a cursor"},
	} {
		_, err := r.ListItems(tenantContext(t), nil, f)
		if !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("ListItems(%+v) error = %v, want ErrInvalidQuery", f, err)
		}
	}
}

// TestItemQueriesRequireTenant checks that both queries fail without a tenant
// and read nothing.
func TestItemQueriesRequireTenant(t *testing.T) {
	r, rec := newMemReader(t)
	_, err := r.Items(context.Background(), nil, nil)
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Items error = %v, want ErrNoTenantInContext", err)
	}
	_, err = r.ListItems(context.Background(), nil, ledger.ItemFilter{Limit: 1})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("ListItems error = %v, want ErrNoTenantInContext", err)
	}
	if len(rec.scopes)+len(rec.queries) != 0 {
		t.Errorf("ports called %d times, want none", len(rec.scopes)+len(rec.queries))
	}
}
