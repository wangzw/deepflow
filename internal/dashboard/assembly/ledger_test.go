package assembly

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

const rawLedgerFailure = "pq: relation ledger_items secret-host:5432 refused"

func ledgerCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "t_acme")
}

func itemsFunc(known ...ledger.Item) func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) {
	byID := make(map[ids.ItemID]ledger.Item)
	for _, it := range known {
		byID[it.ID] = it
	}
	return func(_ context.Context, _ *gorm.DB, want []ids.ItemID) ([]ledger.Item, error) {
		out := make([]ledger.Item, 0, len(want))
		for _, id := range want {
			it, ok := byID[id]
			if !ok {
				return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(id)}
			}
			out = append(out, it)
		}
		return out, nil
	}
}

func ledgerItem(id ids.ItemID, kind ledger.ItemKind, title string) ledger.Item {
	return ledger.Item{ItemRecord: ledger.ItemRecord{ID: id, Kind: kind, Project: "pr-1", Title: title}, Task: "task-1"}
}

func wantFailure(t *testing.T, err error, text string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want %q", text)
	}
	if err.Error() != text {
		t.Errorf("Error() = %q, want %q", err, text)
	}
	if strings.Contains(err.Error(), "secret-host") {
		t.Errorf("Error() = %q shows the cause", err)
	}
}

func TestLedgerItemLookup(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	unit := ledgerItem("unit-1", ledger.ItemUnit, "Add the reader")
	unit.Issue = &ledger.IssueRef{Ref: "acme/app#12", Link: "https://example.test/12"}
	fake := &ledgertest.Fake{ItemsFunc: itemsFunc(
		ledgerItem("task-1", ledger.ItemTask, "The task"), unit, ledgerItem("wi-1", ledger.ItemWorkItem, "A step"),
	)}
	port := newItemLookup(fake)

	got, err := port.Items(ctx, tx, []ids.ItemID{"task-1", "unit-1", "wi-1", "gone", "unit-1"})
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	want := []dashboard.ItemLabel{
		{ID: "task-1", Kind: dashboard.ItemTask, Project: "pr-1", Title: "The task"},
		{ID: "unit-1", Kind: dashboard.ItemUnit, Project: "pr-1", Title: "Add the reader", Issue: &dashboard.Ref{Text: "acme/app#12", URL: "https://example.test/12"}},
	}
	if len(got) != len(want) {
		t.Fatalf("Items = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].Kind != want[i].Kind || got[i].Project != want[i].Project || got[i].Title != want[i].Title {
			t.Errorf("Items[%d] = %+v, want %+v", i, got[i], want[i])
		}
		if (got[i].Issue == nil) != (want[i].Issue == nil) || got[i].Issue != nil && *got[i].Issue != *want[i].Issue {
			t.Errorf("Items[%d].Issue = %v, want %v", i, got[i].Issue, want[i].Issue)
		}
	}
	for _, c := range fake.Calls() {
		if c.Tx != tx {
			t.Errorf("%s got a different transaction", c.Method)
		}
	}

	empty := &ledgertest.Fake{}
	if none, noneErr := newItemLookup(empty).Items(ctx, nil, nil); noneErr != nil || len(none) != 0 || len(empty.Calls()) != 0 {
		t.Errorf("Items(nil) = %v, %v with %d calls", none, noneErr, len(empty.Calls()))
	}

	failing := &ledgertest.Fake{ItemsFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) {
		return nil, errors.New(rawLedgerFailure)
	}}
	_, err = newItemLookup(failing).Items(ctx, nil, []ids.ItemID{"unit-1"})
	wantFailure(t, err, "dashboard: ledger: read items")
	_, err = newItemLookup(&ledgertest.Fake{ItemsFunc: itemsFunc(ledgerItem("x", "bogus-kind", "t"))}).Items(ctx, nil, []ids.ItemID{"x"})
	wantFailure(t, err, "dashboard: ledger: map item kind")
	_, err = newItemLookup(fake).Items(context.Background(), nil, []ids.ItemID{"unit-1"})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("no tenant: %v", err)
	}
}

func pendingRecord(id ids.PendingID, question string) ledger.PendingRecord {
	return ledger.PendingRecord{ID: id, Question: question, Subject: ledger.PendingSubject{Project: "pr-1", Item: "unit-1"}}
}

func TestLedgerPendingLookup(t *testing.T) {
	ctx := ledgerCtx(t)
	var filters []ledger.PendingFilter
	fake := &ledgertest.Fake{PendingsFunc: func(_ context.Context, _ *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
		filters = append(filters, f)
		if f.Cursor == "" {
			return ledger.PendingPage{Pendings: []ledger.PendingRecord{pendingRecord("pe-1", "Which branch?")}, Next: "c1"}, nil
		}
		return ledger.PendingPage{Pendings: []ledger.PendingRecord{{ID: "pe-2", Question: "Why?"}}}, nil
	}}
	got, err := newPendings(fake).PendingQuestions(ctx, nil, []ids.PendingID{"pe-1", "pe-2", "pe-9"})
	if err != nil {
		t.Fatalf("PendingQuestions: %v", err)
	}
	want := []dashboard.PendingQuestion{{ID: "pe-1", Item: "unit-1", Question: "Which branch?"}, {ID: "pe-2", Question: "Why?"}}
	if !slices.Equal(got, want) {
		t.Errorf("PendingQuestions = %+v, want %+v", got, want)
	}
	if len(filters) != 2 || filters[1].Cursor != "c1" || filters[0].Limit != 1000 || !slices.Equal(filters[0].IDs, []ids.PendingID{"pe-1", "pe-2", "pe-9"}) {
		t.Errorf("filters = %+v", filters)
	}
	if none, noneErr := newPendings(&ledgertest.Fake{}).PendingQuestions(ctx, nil, nil); noneErr != nil || len(none) != 0 {
		t.Errorf("PendingQuestions(nil) = %v, %v", none, noneErr)
	}
	failing := &ledgertest.Fake{PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
		return ledger.PendingPage{}, errors.New(rawLedgerFailure)
	}}
	_, err = newPendings(failing).PendingQuestions(ctx, nil, []ids.PendingID{"pe-1"})
	wantFailure(t, err, "dashboard: ledger: read pending items")
}

func TestLedgerOpenPendings(t *testing.T) {
	ctx := ledgerCtx(t)
	raised := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	var filters []ledger.PendingFilter
	fake := &ledgertest.Fake{PendingsFunc: func(_ context.Context, _ *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
		filters = append(filters, f)
		if f.Cursor == "" {
			return ledger.PendingPage{Next: "c1", Pendings: []ledger.PendingRecord{{
				ID: "pe-1", Question: "Q1", Background: "B1", Options: []string{"a", "b"}, Recommendation: "a",
				Raiser: "run-1", RaisedAt: raised,
				Subject: ledger.PendingSubject{Project: "pr-1", Item: "unit-1", TargetBranch: "main"},
			}}}, nil
		}
		return ledger.PendingPage{Pendings: []ledger.PendingRecord{{
			ID: "pe-2", Question: "Q2", RaisedAt: raised,
			Subject: ledger.PendingSubject{Project: "pr-1", Credential: "deploy-key", Report: "rp-1"},
		}}}, nil
	}}
	got, err := newPendings(fake).OpenPendings(ctx, nil, "pr-1")
	if err != nil {
		t.Fatalf("OpenPendings: %v", err)
	}
	want := []dashboard.PendingFact{
		{ID: "pe-1", Question: "Q1", Background: "B1", Options: []string{"a", "b"}, Recommendation: "a", Raiser: "run-1", Project: "pr-1", Item: "unit-1", TargetBranch: "main", RaisedAt: raised},
		{ID: "pe-2", Question: "Q2", Project: "pr-1", Credential: "deploy-key", Report: "rp-1", RaisedAt: raised},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("OpenPendings = %+v, want %+v", got, want)
	}
	if len(filters) != 2 {
		t.Fatalf("filters = %+v", filters)
	}
	f := filters[0]
	if f.Project != "pr-1" || f.Answered == nil || *f.Answered || f.Withdrawn == nil || *f.Withdrawn || f.Limit != 1000 || filters[1].Cursor != "c1" {
		t.Errorf("filters = %+v", filters)
	}
	failing := &ledgertest.Fake{PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
		return ledger.PendingPage{}, errors.New(rawLedgerFailure)
	}}
	_, err = newPendings(failing).OpenPendings(ctx, nil, "")
	wantFailure(t, err, "dashboard: ledger: read pending items")
}

func TestLedgerHeldForPending(t *testing.T) {
	ctx := ledgerCtx(t)
	var filter ledger.HoldFilter
	fake := &ledgertest.Fake{HoldsFunc: func(_ context.Context, _ *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error) {
		filter = f
		return []ledger.HoldRecord{
			{ID: "h-1", Item: "unit-1", Awaiting: ledger.HoldAwaiting{Pending: "pe-1"}},
			{ID: "h-2", Item: "unit-2", Awaiting: ledger.HoldAwaiting{Change: "chg"}},
			{ID: "h-3", Item: "unit-3"},
			{ID: "h-4", Item: "unit-4", Awaiting: ledger.HoldAwaiting{Pending: "pe-2"}, Released: &ledger.Removal{}},
			{ID: "h-5", Item: "unit-5", Awaiting: ledger.HoldAwaiting{Pending: "pe-3"}},
		}, nil
	}}
	got, err := newPendings(fake).HeldForPending(ctx, nil, "pr-1")
	if err != nil {
		t.Fatalf("HeldForPending: %v", err)
	}
	want := []dashboard.PendingHoldFact{{Pending: "pe-1", Item: "unit-1"}, {Pending: "pe-3", Item: "unit-5"}}
	if !slices.Equal(got, want) {
		t.Errorf("HeldForPending = %+v, want %+v", got, want)
	}
	if filter.Project != "pr-1" || filter.IncludeReleased {
		t.Errorf("filter = %+v", filter)
	}
	failing := &ledgertest.Fake{HoldsFunc: func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) {
		return nil, errors.New(rawLedgerFailure)
	}}
	_, err = newPendings(failing).HeldForPending(ctx, nil, "")
	wantFailure(t, err, "dashboard: ledger: read holds")
}

func eventChange(number int64, item ids.ItemID, kind ledger.EventKind, event string) ledger.Change {
	return ledger.Change{
		Number: number, Project: "pr-1", Item: item, Kind: ledger.ChangeEvent,
		At:      time.Date(2027, 1, 2, 3, 0, int(number), 0, time.UTC),
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: event}},
		Detail:  ledger.ChangeDetail{EventKind: kind},
	}
}

func pendingChange(number int64, kind ledger.ChangeKind, pending string) ledger.Change {
	return ledger.Change{
		Number: number, Project: "pr-1", Item: "unit-1", Kind: kind,
		At:      time.Date(2027, 1, 2, 3, 0, int(number), 0, time.UTC),
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindPending, ID: pending}},
	}
}

func TestLedgerRecentEvents(t *testing.T) {
	ctx := ledgerCtx(t)
	var queries []ledger.RecentQuery
	changes := []ledger.Change{
		pendingChange(9, ledger.ChangePendingAnswered, "pe-1"),
		eventChange(8, "task-1", ledger.EventCompleted, "ev-8"),
		eventChange(7, "unit-2", ledger.EventCancelled, "ev-7"),
		pendingChange(6, ledger.ChangePendingRaised, "pe-2"),
		eventChange(5, "unit-1", ledger.EventLanded, "ev-5"),
		eventChange(4, "wi-1", ledger.EventCompleted, "ev-4"),
		eventChange(3, "unit-1", ledger.EventCompleted, "ev-3"),
	}
	fake := &ledgertest.Fake{
		RecentChangesFunc: func(_ context.Context, _ *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error) {
			queries = append(queries, q)
			return changes[:min(q.Limit, len(changes))], nil
		},
		ItemsFunc: itemsFunc(
			ledgerItem("task-1", ledger.ItemTask, "t"), ledgerItem("unit-1", ledger.ItemUnit, "u1"),
			ledgerItem("unit-2", ledger.ItemUnit, "u2"), ledgerItem("wi-1", ledger.ItemWorkItem, "w"),
		),
		EventFunc: func(_ context.Context, _ *gorm.DB, id ids.EventID) (ledger.EventRecord, error) {
			return ledger.EventRecord{ID: id, By: ledger.By{Reason: "reason of " + string(id)}}, nil
		},
		PendingsFunc: func(_ context.Context, _ *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
			return ledger.PendingPage{Pendings: []ledger.PendingRecord{
				{ID: "pe-1", Answer: &ledger.PendingAnswer{Text: "use main"}, By: ledger.By{Reason: "raised"}},
				{ID: "pe-2", By: ledger.By{Reason: "needs a decision"}},
			}}, nil
		},
	}
	got, err := newRecentLedger(fake).RecentLedger(ctx, nil, "pr-1", 3)
	if err != nil {
		t.Fatalf("RecentLedger: %v", err)
	}
	type row struct {
		id      string
		kind    dashboard.RecentKind
		item    ids.ItemID
		pending ids.PendingID
		outcome string
		detail  string
	}
	want := []row{
		{"9", dashboard.RecentPendingAnswered, "unit-1", "pe-1", "", "use main"},
		{"7", dashboard.RecentUnitEnded, "unit-2", "", "cancelled", "reason of ev-7"},
		{"6", dashboard.RecentPendingRaised, "unit-1", "pe-2", "", "needs a decision"},
	}
	var rows []row
	for _, f := range got {
		if f.Project != "pr-1" {
			t.Errorf("fact %s project = %q", f.ID, f.Project)
		}
		rows = append(rows, row{f.ID, f.Kind, f.Item, f.Pending, f.Outcome, f.Detail})
	}
	if !slices.Equal(rows, want) {
		t.Errorf("RecentLedger = %+v, want %+v", rows, want)
	}
	if len(queries) == 0 {
		t.Fatal("no query")
	}
	q := queries[0]
	if q.Project != "pr-1" || q.Limit != 3 ||
		!slices.Equal(q.Kinds, []ledger.ChangeKind{ledger.ChangeEvent, ledger.ChangePendingRaised, ledger.ChangePendingAnswered}) ||
		!slices.Equal(q.EventKinds, []ledger.EventKind{ledger.EventLanded, ledger.EventCompleted, ledger.EventCancelled}) {
		t.Errorf("query = %+v", q)
	}
	if len(queries) != 2 || queries[1].Limit != 6 {
		t.Errorf("queries = %+v, want one widening to 6 after the task and work item took slots", queries)
	}

	landed, err := newRecentLedger(fake).RecentLedger(ctx, nil, "", 100)
	if err != nil || len(landed) != 5 {
		t.Fatalf("RecentLedger all = %d facts, %v", len(landed), err)
	}
	if f := landed[3]; f.Kind != dashboard.RecentUnitLanded || f.ID != "5" || f.Outcome != "" {
		t.Errorf("landed fact = %+v", f)
	}
	if f := landed[4]; f.Kind != dashboard.RecentUnitEnded || f.Outcome != "completed" {
		t.Errorf("completed fact = %+v", f)
	}
	if got, err := newRecentLedger(&ledgertest.Fake{}).RecentLedger(ctx, nil, "", 0); err != nil || len(got) != 0 {
		t.Errorf("RecentLedger(limit 0) = %v, %v", got, err)
	}
}

func TestLedgerRecentEventsSkipDeleted(t *testing.T) {
	ctx := ledgerCtx(t)
	changes := []ledger.Change{
		eventChange(3, "unit-1", ledger.EventCancelled, "ev-3"),
		eventChange(2, "unit-1", ledger.EventLanded, "ev-2"),
		eventChange(1, "unit-1", ledger.EventCompleted, "ev-1"),
	}
	reads := map[ids.EventID]int{}
	fake := &ledgertest.Fake{
		RecentChangesFunc: func(_ context.Context, _ *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error) {
			return changes[:min(q.Limit, len(changes))], nil
		},
		ItemsFunc: itemsFunc(ledgerItem("unit-1", ledger.ItemUnit, "u1")),
		EventFunc: func(_ context.Context, _ *gorm.DB, id ids.EventID) (ledger.EventRecord, error) {
			reads[id]++
			ev := ledger.EventRecord{ID: id, By: ledger.By{Reason: "reason of " + string(id)}}
			if id == "ev-3" {
				ev.Deleted = &ledger.Deletion{Reason: "registered by mistake"}
			}
			return ev, nil
		},
	}
	got, err := newRecentLedger(fake).RecentLedger(ctx, nil, "pr-1", 2)
	if err != nil {
		t.Fatalf("RecentLedger: %v", err)
	}
	var rows []string
	for _, f := range got {
		rows = append(rows, f.ID+": "+f.Detail)
	}
	if want := []string{"2: reason of ev-2", "1: reason of ev-1"}; !slices.Equal(rows, want) {
		t.Errorf("RecentLedger = %q, want %q: a deleted event is no fact and the next one takes its place", rows, want)
	}
	for id, n := range reads {
		if n != 1 {
			t.Errorf("event %s read %d times, want once", id, n)
		}
	}
}

func TestLedgerRecentEventsFailures(t *testing.T) {
	ctx := ledgerCtx(t)
	raw := errors.New(rawLedgerFailure)
	one := []ledger.Change{eventChange(1, "unit-1", ledger.EventLanded, "ev-1")}
	recent := func(context.Context, *gorm.DB, ledger.RecentQuery) ([]ledger.Change, error) { return one, nil }
	for _, tc := range []struct {
		name string
		fake *ledgertest.Fake
		text string
	}{
		{"changes", &ledgertest.Fake{RecentChangesFunc: func(context.Context, *gorm.DB, ledger.RecentQuery) ([]ledger.Change, error) { return nil, raw }}, "dashboard: ledger: read recent changes"},
		{"items", &ledgertest.Fake{RecentChangesFunc: recent, ItemsFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) { return nil, raw }}, "dashboard: ledger: read items"},
		{"event", &ledgertest.Fake{
			RecentChangesFunc: recent, ItemsFunc: itemsFunc(ledgerItem("unit-1", ledger.ItemUnit, "u")),
			EventFunc: func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) {
				return ledger.EventRecord{}, raw
			},
		}, "dashboard: ledger: read event"},
		{"event kind", &ledgertest.Fake{RecentChangesFunc: func(context.Context, *gorm.DB, ledger.RecentQuery) ([]ledger.Change, error) {
			return []ledger.Change{eventChange(1, "unit-1", ledger.EventStarted, "ev-1")}, nil
		}, ItemsFunc: itemsFunc(ledgerItem("unit-1", ledger.ItemUnit, "u"))}, "dashboard: ledger: map event kind"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newRecentLedger(tc.fake).RecentLedger(ctx, nil, "", 5)
			wantFailure(t, err, tc.text)
		})
	}
}
