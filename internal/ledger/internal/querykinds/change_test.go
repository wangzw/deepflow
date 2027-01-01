package querykinds

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func sampleChange(n int64, kind ledger.ChangeKind) ledger.Change {
	return ledger.Change{
		Number: n, Project: "p1", Item: testID[ids.ItemID](1), Kind: kind,
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: "e" + strconv.FormatInt(n, 10)}},
		At:      t0.Add(time.Duration(n) * time.Second),
		By:      ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

// stream serves changes like Reader.Changes: ascending after the given
// number, at most Limit, Next the last number returned, More whether later
// changes exist. reads collects the queries.
func stream(all []ledger.Change, reads *[]ledger.ChangeQuery) func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
	return func(_ context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
		*reads = append(*reads, q)
		var page ledger.ChangePage
		page.Next = q.After
		for i, c := range all {
			if c.Number <= q.After {
				continue
			}
			if len(page.Changes) == q.Limit {
				page.More = i < len(all)
				break
			}
			page.Changes = append(page.Changes, c)
			page.Next = c.Number
		}
		return page, nil
	}
}

func numbers(items []querykind.Summary) []string {
	out := make([]string, len(items))
	for i, s := range items {
		out[i] = s.ID
	}
	return out
}

func sequence(n int, kindOf func(i int64) ledger.ChangeKind) []ledger.Change {
	all := make([]ledger.Change, n)
	for i := range all {
		all[i] = sampleChange(int64(i+1), kindOf(int64(i+1)))
	}
	return all
}

func allEvents(int64) ledger.ChangeKind { return ledger.ChangeEvent }

func TestChangeKindAscendingPaging(t *testing.T) {
	var reads []ledger.ChangeQuery
	fake := &ledgertest.Fake{ChangesFunc: stream(sequence(7, allEvents), &reads)}
	k := changeKind{r: fake}
	ctx := tenantCtx(t)

	var seen []string
	cursor := ""
	for range 10 {
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 3, Cursor: cursor, Filter: map[string]any{"project": "p1"}})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total > 7 || len(page.Items) > 3 {
			t.Errorf("page %+v", page)
		}
		seen = append(seen, numbers(page.Items)...)
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if !slices.Equal(seen, []string{"1", "2", "3", "4", "5", "6", "7"}) {
		t.Errorf("visited %v", seen)
	}
	if reads[0].Project != "p1" || reads[0].After != 0 {
		t.Errorf("first read %+v", reads[0])
	}

	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 3, Filter: map[string]any{"after": 5.0}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(numbers(page.Items), []string{"6", "7"}) || page.Next != "" || page.Total != 2 {
		t.Errorf("after 5: %+v", page)
	}
	first := page.Items[0]
	if first.Title != "event on "+string(testID[ids.ItemID](1)) || first.Status != "event" || !first.Time.Equal(t0.Add(6*time.Second)) {
		t.Errorf("summary %+v", first)
	}

	for name, req := range map[string]querykind.ListRequest{
		"foreign cursor": {Limit: 1, Cursor: encodeCursor("ledger.other", "3")},
		"garbled cursor": {Limit: 1, Cursor: "%%%"},
		"text position":  {Limit: 1, Cursor: encodeCursor(changeKindName, "x")},
		"negative after": {Limit: 1, Filter: map[string]any{"after": -1.0}},
		"text after":     {Limit: 1, Filter: map[string]any{"after": "1"}},
		"unknown kind":   {Limit: 1, Filter: map[string]any{"kind": "nope"}},
	} {
		if _, err := k.List(ctx, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	_, noTenant := k.List(context.Background(), nil, querykind.ListRequest{Limit: 1})
	requireNoTenant(t, noTenant)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Error(err)
	}
}

func TestChangeKindLatest(t *testing.T) {
	var got ledger.RecentQuery
	var gotTx *gorm.DB
	fake := &ledgertest.Fake{RecentChangesFunc: func(_ context.Context, tx *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error) {
		got, gotTx = q, tx
		return []ledger.Change{sampleChange(9, ledger.ChangeEvent), sampleChange(8, ledger.ChangeEventDeleted)}, nil
	}}
	k := changeKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 5000, Filter: map[string]any{
		"latest": true, "project": "p1", "kind": []any{"event", "event-deleted"}, "event_kind": []any{"started"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(numbers(page.Items), []string{"9", "8"}) || page.Next != "" || page.Total != 2 {
		t.Errorf("page %+v", page)
	}
	if gotTx != tx || got.Project != "p1" || got.Limit != 1000 ||
		!slices.Equal(got.Kinds, []ledger.ChangeKind{ledger.ChangeEvent, ledger.ChangeEventDeleted}) ||
		!slices.Equal(got.EventKinds, []ledger.EventKind{"started"}) {
		t.Errorf("query %+v", got)
	}
	for name, req := range map[string]querykind.ListRequest{
		"with after":  {Limit: 1, Filter: map[string]any{"latest": true, "after": 1.0}},
		"with cursor": {Limit: 1, Cursor: encodeCursor(changeKindName, "1"), Filter: map[string]any{"latest": true}},
	} {
		if _, err := k.List(ctx, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
}

func TestChangeKindKindFilterFillsPage(t *testing.T) {
	// Every fourth change is a hold-placed one, so a page of three matches
	// spans twelve changes within one read of up to 1000.
	all := sequence(40, func(i int64) ledger.ChangeKind {
		if i%4 == 0 {
			return ledger.ChangeHoldPlaced
		}
		return ledger.ChangeEvent
	})
	var reads []ledger.ChangeQuery
	k := changeKind{r: &ledgertest.Fake{ChangesFunc: stream(all, &reads)}}
	page, err := k.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 3, Filter: map[string]any{"kind": "hold-placed"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(numbers(page.Items), []string{"4", "8", "12"}) || page.Total != 10 {
		t.Errorf("page %+v", page)
	}
	cursor := page.Next
	if cursor == "" {
		t.Fatal("no next page")
	}
	page, err = k.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 3, Cursor: cursor, Filter: map[string]any{"kind": "hold-placed"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(numbers(page.Items), []string{"16", "20", "24"}) || page.Total != 7 {
		t.Errorf("second page %+v", page)
	}
}

func TestChangeKindEventKindFilter(t *testing.T) {
	all := []ledger.Change{sampleChange(1, ledger.ChangeEvent), sampleChange(2, ledger.ChangeEvent), sampleChange(3, ledger.ChangeHoldPlaced)}
	all[0].Detail.EventKind = "started"
	all[1].Detail.EventKind = "landed"
	var reads []ledger.ChangeQuery
	k := changeKind{r: &ledgertest.Fake{ChangesFunc: stream(all, &reads)}}
	page, err := k.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 10, Filter: map[string]any{"event_kind": "landed"}})
	if err != nil {
		t.Fatal(err)
	}
	// As RecentQuery does, event_kind narrows only changes of kind event.
	if !slices.Equal(numbers(page.Items), []string{"2", "3"}) || page.Total != 2 {
		t.Errorf("page %+v", page)
	}
	if _, err := k.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 1, Filter: map[string]any{"event_kind": "nope"}}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("unknown event kind: %v", err)
	}
}

func TestChangeKindTotal(t *testing.T) {
	ctx := tenantCtx(t)
	t.Run("counted", func(t *testing.T) {
		var reads []ledger.ChangeQuery
		k := changeKind{r: &ledgertest.Fake{ChangesFunc: stream(sequence(2500, allEvents), &reads)}}
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10, Filter: map[string]any{"after": 100.0}})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 2400 || len(page.Items) != 10 || page.Next == "" {
			t.Errorf("total %d, items %d, next %q", page.Total, len(page.Items), page.Next)
		}
		page, err = k.List(ctx, nil, querykind.ListRequest{Limit: 10, Cursor: page.Next, Filter: map[string]any{"after": 100.0}})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 2390 || page.Items[0].ID != "111" {
			t.Errorf("second page: total %d, first %s", page.Total, page.Items[0].ID)
		}
	})
	t.Run("capped", func(t *testing.T) {
		var reads []ledger.ChangeQuery
		k := changeKind{r: &ledgertest.Fake{ChangesFunc: stream(sequence(7000, allEvents), &reads)}}
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 5000 || page.Next == "" {
			t.Errorf("total %d, next %q", page.Total, page.Next)
		}
		examined := 0
		for _, q := range reads {
			examined += q.Limit
			if q.Limit > 1000 {
				t.Errorf("read of %d changes", q.Limit)
			}
		}
		if examined != 5000 {
			t.Errorf("reads asked for %d changes, want 5000", examined)
		}
	})
	t.Run("another tenant in between", func(t *testing.T) {
		// Numbers are global: the tenant sees only every third one.
		var mine []ledger.Change
		for n := int64(3); n <= 30; n += 3 {
			mine = append(mine, sampleChange(n, ledger.ChangeEvent))
		}
		var reads []ledger.ChangeQuery
		k := changeKind{r: &ledgertest.Fake{ChangesFunc: stream(mine, &reads)}}
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 10 || page.Next != "" {
			t.Errorf("total %d, next %q, want 10 and none", page.Total, page.Next)
		}
	})
	t.Run("latest", func(t *testing.T) {
		calls := 0
		k := changeKind{r: &ledgertest.Fake{
			RecentChangesFunc: func(context.Context, *gorm.DB, ledger.RecentQuery) ([]ledger.Change, error) {
				return []ledger.Change{sampleChange(5, ledger.ChangeEvent)}, nil
			},
			LatestChangeFunc: func(context.Context, *gorm.DB, ids.ProjectID) (int64, error) { calls++; return 99, nil },
		}}
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10, Filter: map[string]any{"latest": true}})
		if err != nil || page.Total != 1 || calls != 0 {
			t.Errorf("total %d, latest calls %d, err %v", page.Total, calls, err)
		}
	})
}

func TestChangeKindGet(t *testing.T) {
	c := sampleChange(12, ledger.ChangeHoldPlaced)
	c.Detail.HoldReason = "waiting"
	var gotNumber int64
	var gotTx *gorm.DB
	fake := &ledgertest.Fake{ChangeFunc: func(_ context.Context, tx *gorm.DB, n int64) (ledger.Change, error) {
		gotNumber, gotTx = n, tx
		if n == 12 {
			return c, nil
		}
		return ledger.Change{}, &ledger.NotFoundError{Kind: ledger.RecordKindChange, ID: strconv.FormatInt(n, 10)}
	}}
	k := changeKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	rec, err := k.Get(ctx, tx, "12")
	if err != nil {
		t.Fatal(err)
	}
	if gotNumber != 12 || gotTx != tx {
		t.Errorf("read %d", gotNumber)
	}
	if !slices.Equal(recordKeys(rec), fieldNames(k.Descriptor())) {
		t.Errorf("record keys %v, fields %v", recordKeys(rec), fieldNames(k.Descriptor()))
	}
	if rec["number"] != int64(12) || rec["kind"] != "hold-placed" {
		t.Errorf("record %v", rec)
	}
	if d, _ := rec["detail"].(map[string]any); d["hold_reason"] != "waiting" {
		t.Errorf("detail %v", rec["detail"])
	}
	for _, id := range []string{"13", "0", "-1", "012", "1e1", "abc", ""} {
		if _, err := k.Get(ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", id, err)
		}
	}
}

// TestChangeKindCappedScanCursor scripts a ledger of 9000 change numbers of
// which the tenant owns those not divisible by three. Each read covers a
// window of numbers and reports the window's end as ChangePage.Next, beyond
// the last change it returns. Five changes match the kind filter, fewer than
// the limit, so the scan ends on its cap of 5000 changes and the page is not
// cut by the limit.
func TestChangeKindCappedScanCursor(t *testing.T) {
	const total = 9000
	var reads []ledger.ChangeQuery
	var nexts, lasts []int64
	fake := &ledgertest.Fake{ChangesFunc: func(_ context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
		reads = append(reads, q)
		end := min(q.After+int64(q.Limit)*3/2, total)
		page := ledger.ChangePage{Next: end, More: end < total}
		for n := q.After + 1; n <= end; n++ {
			switch {
			case n%3 == 0:
			case n%1500 == 1 && n < 7000:
				page.Changes = append(page.Changes, sampleChange(n, ledger.ChangeHoldPlaced))
			default:
				page.Changes = append(page.Changes, sampleChange(n, ledger.ChangeEvent))
			}
		}
		nexts = append(nexts, page.Next)
		lasts = append(lasts, page.Changes[len(page.Changes)-1].Number)
		return page, nil
	}}
	k := changeKind{r: fake}
	ctx := tenantCtx(t)
	filter := map[string]any{"kind": "hold-placed"}

	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10, Filter: filter})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(numbers(page.Items), []string{"1", "1501", "3001", "4501", "6001"}) || page.Total != 5 {
		t.Fatalf("page %+v", page)
	}
	if page.Next == "" {
		t.Fatal("a scan that reached its cap gave no next page")
	}
	first := len(reads)
	last := nexts[first-1]
	if last <= lasts[first-1] {
		t.Fatalf("script error: Next %d is not beyond the last number %d", last, lasts[first-1])
	}

	page, err = k.List(ctx, nil, querykind.ListRequest{Limit: 10, Cursor: page.Next, Filter: filter})
	if err != nil {
		t.Fatal(err)
	}
	if reads[first].After != last {
		t.Errorf("next read after %d, want the previous ChangePage.Next %d", reads[first].After, last)
	}
	if len(page.Items) != 0 || page.Total != 0 || page.Next != "" {
		t.Errorf("second page %+v", page)
	}
}

func TestChangeKindNextAdvances(t *testing.T) {
	// A Reader whose More is set while Next does not move must end the scan
	// instead of reading the same stretch again.
	reads := 0
	fake := &ledgertest.Fake{ChangesFunc: func(_ context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
		reads++
		return ledger.ChangePage{Next: q.After, More: true}, nil
	}}
	page, err := changeKind{r: fake}.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if reads != 1 || page.Next != "" {
		t.Errorf("reads %d, next %q", reads, page.Next)
	}
}

func TestKindsRequireTenant(t *testing.T) {
	kinds := Kinds(&ledgertest.Fake{})
	if len(kinds) != 9 {
		t.Fatalf("%d kinds", len(kinds))
	}
	item := string(testID[ids.ItemID](1))
	for _, k := range kinds {
		name := k.Descriptor().Name
		filter := map[string]any{}
		if name == "ledger.event" || name == "ledger.plan_version" || name == "ledger.submission" {
			filter["item"] = item
		}
		_, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 1, Filter: filter})
		if !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s List: got %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
}
