package querykinds

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func sampleHold(n, item int) ledger.HoldRecord {
	return ledger.HoldRecord{
		ID: testID[ids.HoldID](n), Item: testID[ids.ItemID](item), Reason: "review-pending", Detail: "waiting",
		Awaiting: ledger.HoldAwaiting{Change: "merge"}, PlacedAt: t0.Add(time.Duration(n) * time.Minute),
		PlacedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

// holdsOf serves the holds like Reader.Holds for the items and the released
// ones asked, in ascending identifier, and records the filters.
func holdsOf(all []ledger.HoldRecord, asked *[]ledger.HoldFilter) func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) {
	return func(_ context.Context, _ *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error) {
		*asked = append(*asked, f)
		var out []ledger.HoldRecord
		for _, h := range all {
			if len(f.Items) > 0 && !slices.Contains(f.Items, h.Item) || h.Released != nil && !f.IncludeReleased {
				continue
			}
			out = append(out, h)
		}
		return out, nil
	}
}

func TestHoldKindListAndGet(t *testing.T) {
	h1, h2, h3 := sampleHold(1, 1), sampleHold(2, 2), sampleHold(3, 1)
	h3.Counterpart = testID[ids.ItemID](2)
	all := []ledger.HoldRecord{h1, h2, h3}
	var asked []ledger.HoldFilter
	k := holdKind{r: &ledgertest.Fake{HoldsFunc: holdsOf(all, &asked)}}
	ctx := tenantCtx(t)

	if _, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 5}); err == nil {
		t.Error("a list without a tenant succeeded")
	}
	first, err := k.List(ctx, nil, querykind.ListRequest{Limit: 2, Filter: map[string]any{"project": "p1"}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := string(h1.Item), string(h2.Item)
	if want := []string{a + "/" + string(h1.ID), b + "/" + string(h2.ID)}; !slices.Equal(summaryIDs(first.Items), want) || first.Total != 3 || first.Next == "" {
		t.Errorf("page 1: %+v", first)
	}
	if asked[len(asked)-1].Project != "p1" {
		t.Errorf("project not passed: %+v", asked)
	}
	if want := (querykind.Summary{ID: a + "/" + string(h1.ID), Title: "review-pending", Status: "placed", Time: h1.PlacedAt}); first.Items[0] != want {
		t.Errorf("summary: %+v", first.Items[0])
	}
	second, err := k.List(ctx, nil, querykind.ListRequest{Cursor: first.Next, Limit: 2})
	if err != nil || !slices.Equal(summaryIDs(second.Items), []string{a + "/" + string(h3.ID)}) || second.Next != "" || second.Total != 3 {
		t.Errorf("page 2: %+v %v", second, err)
	}
	if _, err = k.List(ctx, nil, querykind.ListRequest{Limit: 2, Cursor: encodeCursor(eventKindName, "x")}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("foreign cursor: %v", err)
	}

	rec, err := k.Get(ctx, nil, a+"/"+string(h3.ID))
	if err != nil {
		t.Fatal(err)
	}
	if rec["id"] != a+"/"+string(h3.ID) || rec["hold"] != string(h3.ID) || rec["item"] != a || rec["counterpart"] != string(h3.Counterpart) || rec["released"] != nil {
		t.Errorf("record: %v", rec)
	}
	if last := asked[len(asked)-1]; !last.IncludeReleased || !slices.Equal(last.Items, []ids.ItemID{h1.Item}) {
		t.Errorf("Get asked %+v", last)
	}
	if rec, _ = k.Get(ctx, nil, a+"/"+string(h1.ID)); rec["counterpart"] != nil {
		t.Errorf("an empty counterpart is null: %v", rec)
	}
	for _, bad := range []string{"", "x", a, a + "/", b + "/" + string(h1.ID), a + "/" + string(testID[ids.HoldID](9)), a + "/x/y"} {
		if _, err := k.Get(ctx, nil, bad); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", bad, err)
		}
	}
}

func TestHoldKindReleasedFilter(t *testing.T) {
	placed, released := sampleHold(1, 1), sampleHold(2, 1)
	released.Released = &ledger.Removal{At: t0.Add(time.Hour), Reason: "done"}
	var asked []ledger.HoldFilter
	k := holdKind{r: &ledgertest.Fake{HoldsFunc: holdsOf([]ledger.HoldRecord{placed, released}, &asked)}}
	ctx := tenantCtx(t)
	item := string(placed.Item)
	for _, tc := range []struct {
		filter  map[string]any
		want    []string
		include bool
	}{
		{nil, []string{"placed", "released"}, true},
		{map[string]any{"released": true}, []string{"released"}, true},
		{map[string]any{"released": false}, []string{"placed"}, false},
	} {
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 9, Filter: tc.filter})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range page.Items {
			got = append(got, s.Status)
		}
		if !slices.Equal(got, tc.want) || page.Total != len(tc.want) || asked[len(asked)-1].IncludeReleased != tc.include {
			t.Errorf("%v: %v total %d asked %+v", tc.filter, got, page.Total, asked[len(asked)-1])
		}
	}
	rec, err := k.Get(ctx, nil, item+"/"+string(released.ID))
	if err != nil || rec["released"] == nil {
		t.Errorf("a released hold is found with its release: %v %v", rec, err)
	}
	if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 9, Filter: map[string]any{"released": "no"}}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("wrong type: %v", err)
	}
}
