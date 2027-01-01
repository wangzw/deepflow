package querykinds

import (
	"context"
	"errors"
	"math/rand"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func sampleEvent(item ids.ItemID, seq int, kind ledger.EventKind) ledger.EventRecord {
	var payload ledger.Payload = ledger.Created{}
	if kind == ledger.EventSubmitted {
		payload = ledger.Submitted{Submission: testID[ids.SubmissionID](seq)}
	}
	return ledger.EventRecord{
		ID:      testID[ids.EventID](int(item[len(item)-1]-'0')*100 + seq),
		Item:    item,
		Seq:     seq,
		Kind:    kind,
		Payload: payload,
		By: ledger.By{
			Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
			Cause:      ledger.Cause{Kind: ledger.CauseKindEvent, Event: testID[ids.EventID](1)},
			Reason:     "because",
		},
		At: t0.Add(time.Duration(seq) * time.Minute),
	}
}

// eventsOf returns an EventsFunc that serves the given events grouped by item
// in the order requested, and records the requests.
func eventsOf(all []ledger.EventRecord, asked *[][]ids.ItemID) func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.EventRecord, error) {
	return func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]ledger.EventRecord, error) {
		*asked = append(*asked, items)
		var out []ledger.EventRecord
		for _, it := range items {
			for _, e := range all {
				if e.Item == it {
					out = append(out, e)
				}
			}
		}
		return out, nil
	}
}

func eventIDs(items []querykind.Summary) []string {
	out := make([]string, len(items))
	for i, s := range items {
		out[i] = s.ID
	}
	return out
}

func TestEventKindRequiresItem(t *testing.T) {
	called := false
	fake := &ledgertest.Fake{EventsFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.EventRecord, error) {
		called = true
		return nil, nil
	}}
	k := eventKind{r: fake}
	ctx := tenantCtx(t)
	for name, filter := range map[string]map[string]any{
		"absent":      nil,
		"only a kind": {"kind": "created"},
		"empty":       {"item": []any{}},
	} {
		_, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: filter})
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	if called {
		t.Error("the Reader was called without an item filter")
	}
}

func TestEventKindListAndGet(t *testing.T) {
	a, b := testID[ids.ItemID](1), testID[ids.ItemID](2)
	all := []ledger.EventRecord{
		sampleEvent(a, 1, ledger.EventCreated), sampleEvent(a, 2, ledger.EventSubmitted), sampleEvent(b, 1, ledger.EventCreated),
	}
	var asked [][]ids.ItemID
	var getTx *gorm.DB
	fake := &ledgertest.Fake{
		EventsFunc: eventsOf(all, &asked),
		EventFunc: func(_ context.Context, tx *gorm.DB, id ids.EventID) (ledger.EventRecord, error) {
			getTx = tx
			for _, e := range all {
				if e.ID == id {
					return e, nil
				}
			}
			return ledger.EventRecord{}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: string(id)}
		},
	}
	k := eventKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}

	page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 10, Filter: map[string]any{"item": []any{string(b), string(a), string(b)}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || !slices.Equal(asked[0], []ids.ItemID{b, a}) {
		t.Errorf("Reader asked for %v, want [b a] once", asked)
	}
	want := []string{string(all[2].ID), string(all[0].ID), string(all[1].ID)}
	if got := eventIDs(page.Items); !slices.Equal(got, want) || page.Total != 3 || page.Next != "" {
		t.Errorf("page: %v %+v", got, page)
	}
	if first := page.Items[2]; first.Title != "submitted" || first.Status != "registered" || !first.Time.Equal(all[1].At) {
		t.Errorf("summary: %+v", first)
	}

	rec, err := k.Get(ctx, tx, string(all[1].ID))
	if err != nil {
		t.Fatal(err)
	}
	if getTx != tx {
		t.Error("Get did not pass the caller's transaction on")
	}
	if got, want := recordKeys(rec), fieldNames(k.Descriptor()); !slices.Equal(got, want) {
		t.Errorf("record keys %v, fields %v", got, want)
	}
	if rec["id"] != string(all[1].ID) || rec["item"] != string(a) || rec["seq"] != 2 || rec["kind"] != "submitted" ||
		rec["reason"] != "because" || rec["deleted"] != nil || rec["cause_deleted"] != false {
		t.Errorf("record: %v", rec)
	}
	if p, _ := rec["payload"].(map[string]any); p["submission"] != string(testID[ids.SubmissionID](2)) {
		t.Errorf("payload: %v", rec["payload"])
	}

	for _, id := range []string{string(testID[ids.EventID](77)), "not an identifier", "", string(a) + "/" + string(all[1].ID)} {
		if _, err := k.Get(ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", id, err)
		}
	}
}

func TestEventKindFilters(t *testing.T) {
	a := testID[ids.ItemID](1)
	gone := sampleEvent(a, 3, ledger.EventSubmitted)
	gone.Deleted = &ledger.Deletion{At: t0}
	all := []ledger.EventRecord{sampleEvent(a, 1, ledger.EventCreated), sampleEvent(a, 2, ledger.EventSubmitted), gone}
	var asked [][]ids.ItemID
	k := eventKind{r: &ledgertest.Fake{EventsFunc: eventsOf(all, &asked)}}
	ctx := tenantCtx(t)
	item := []any{string(a)}
	for name, c := range map[string]struct {
		filter map[string]any
		want   []string
	}{
		"kind":         {map[string]any{"item": item, "kind": "submitted"}, []string{string(all[1].ID), string(all[2].ID)}},
		"deleted":      {map[string]any{"item": item, "deleted": true}, []string{string(all[2].ID)}},
		"not deleted":  {map[string]any{"item": item, "deleted": false, "kind": []any{"created", "submitted"}}, []string{string(all[0].ID), string(all[1].ID)}},
		"another kind": {map[string]any{"item": item, "kind": "approved"}, []string{}},
	} {
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10, Filter: c.filter})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := eventIDs(page.Items); !slices.Equal(got, c.want) || page.Total != len(c.want) {
			t.Errorf("%s: got %v total %d, want %v", name, got, page.Total, c.want)
		}
	}
	for name, filter := range map[string]map[string]any{
		"unknown kind": {"item": item, "kind": "dancing"},
		"deleted text": {"item": item, "deleted": "yes"},
	} {
		if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: filter}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
}

func TestEventKindShowsDeletionAndCorrections(t *testing.T) {
	a := testID[ids.ItemID](1)
	e := sampleEvent(a, 1, ledger.EventCreated)
	e.CauseDeleted = true
	reason := "old reason"
	e.Corrections = []ledger.CorrectionRecord{{
		At: t0.Add(time.Hour), By: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Reason: "typo",
		Event: &ledger.EventFix{Reason: &reason},
	}}
	e.Deleted = &ledger.Deletion{At: t0.Add(2 * time.Hour), By: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: testID[ids.RunID](9)}, Reason: "mistaken"}
	var asked [][]ids.ItemID
	k := eventKind{r: &ledgertest.Fake{
		EventsFunc: eventsOf([]ledger.EventRecord{e}, &asked),
		EventFunc:  func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) { return e, nil },
	}}
	ctx := tenantCtx(t)

	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: map[string]any{"item": string(a)}})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].Status != "deleted" {
		t.Fatalf("page: %+v", page)
	}
	rec, err := k.Get(ctx, nil, string(e.ID))
	if err != nil {
		t.Fatal(err)
	}
	del, _ := rec["deleted"].(map[string]any)
	by, _ := del["by"].(map[string]any)
	if del["reason"] != "mistaken" || del["at"] != "2027-01-01T10:00:00Z" || by["run"] != string(testID[ids.RunID](9)) {
		t.Errorf("deleted: %v", rec["deleted"])
	}
	corrections, _ := rec["corrections"].([]any)
	if len(corrections) != 1 {
		t.Fatalf("corrections: %v", rec["corrections"])
	}
	fix, _ := corrections[0].(map[string]any)["event"].(map[string]any)
	if fix["reason"] != "old reason" || rec["cause_deleted"] != true {
		t.Errorf("correction: %v, cause_deleted %v", corrections[0], rec["cause_deleted"])
	}
}

func TestEventKindPaging(t *testing.T) {
	rng := rand.New(rand.NewSource(20270101))
	items := []ids.ItemID{testID[ids.ItemID](1), testID[ids.ItemID](2), testID[ids.ItemID](3)}
	kinds := ledger.EventKind("").Values()
	for round := range 60 {
		var all []ledger.EventRecord
		for _, it := range items {
			for seq := 1; seq <= rng.Intn(7); seq++ {
				all = append(all, sampleEvent(it, seq, kinds[rng.Intn(len(kinds))]))
			}
		}
		order := slices.Clone(items)
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		given := make([]any, len(order))
		for i, it := range order {
			given[i] = string(it)
		}
		var asked [][]ids.ItemID
		k := eventKind{r: &ledgertest.Fake{EventsFunc: eventsOf(all, &asked)}}
		ctx := tenantCtx(t)

		var want []string
		for _, it := range order {
			for _, e := range all {
				if e.Item == it {
					want = append(want, string(e.ID))
				}
			}
		}
		limit := 1 + rng.Intn(5)
		var got []string
		cursor := ""
		for pages := 0; ; pages++ {
			page, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: limit, Filter: map[string]any{"item": given}})
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if page.Total != len(want) || len(page.Items) > limit {
				t.Fatalf("round %d: total %d of %d, %d items for limit %d", round, page.Total, len(want), len(page.Items), limit)
			}
			got = append(got, eventIDs(page.Items)...)
			if cursor = page.Next; cursor == "" {
				break
			}
			if pages > len(want) {
				t.Fatalf("round %d: the cursor never ends", round)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("round %d (limit %d): got %v, want %v", round, limit, got, want)
		}
	}
}

func TestEventKindCursorRejected(t *testing.T) {
	a, b := testID[ids.ItemID](1), testID[ids.ItemID](2)
	var asked [][]ids.ItemID
	k := eventKind{r: &ledgertest.Fake{EventsFunc: eventsOf([]ledger.EventRecord{sampleEvent(a, 1, ledger.EventCreated)}, &asked)}}
	ctx := tenantCtx(t)
	foreign := encodeCursor(eventKindName, string(b), "1")
	for name, cursor := range map[string]string{
		"garbage":           "!!",
		"another kind":      encodeCursor(planVersionKindName, string(a), "1"),
		"item not asked":    foreign,
		"sequence not text": encodeCursor(eventKindName, string(a), "x"),
		"one part":          encodeCursor(eventKindName, string(a)),
	} {
		_, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: 5, Filter: map[string]any{"item": string(a)}})
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	_, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 5, Filter: map[string]any{"item": string(a)}})
	if err == nil {
		t.Error("a call without a tenant succeeded")
	}
}
