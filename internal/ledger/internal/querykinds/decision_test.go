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

func sampleDecision(n int) ledger.DecisionRecord {
	return ledger.DecisionRecord{
		ID: testID[ids.DecisionID](n), Project: "p1", Source: ledger.DecisionSource("user"),
		Question: "which way", Options: []string{"a", "b"}, Choice: "a", Rationale: "simpler",
		RegisteredAt: t0.Add(time.Duration(n) * time.Minute),
		By:           ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}},
		Corrections: []ledger.CorrectionRecord{{
			At: t0.Add(time.Hour), Reason: "typo", By: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		}},
	}
}

func recordKeys(rec querykind.Record) []string {
	keys := make([]string, 0, len(rec))
	for k := range rec {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func fieldNames(d querykind.Descriptor) []string {
	names := make([]string, len(d.Fields))
	for i, f := range d.Fields {
		names[i] = f.Name
	}
	slices.Sort(names)
	return names
}

func TestDecisionKindListAndGet(t *testing.T) {
	d1, d2 := sampleDecision(1), sampleDecision(2)
	d2.Item = testID[ids.ItemID](7)
	var listed, got ledger.DecisionFilter
	var listTx, getTx *gorm.DB
	fake := &ledgertest.Fake{DecisionsFunc: func(_ context.Context, tx *gorm.DB, f ledger.DecisionFilter) (ledger.DecisionPage, error) {
		if len(f.IDs) == 1 {
			got, getTx = f, tx
			if f.IDs[0] == d1.ID {
				return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{d1}, Total: 1}, nil
			}
			return ledger.DecisionPage{}, nil
		}
		listed, listTx = f, tx
		return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{d1, d2}, Total: 5, Next: "reader-cursor"}, nil
	}}
	k := decisionKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}

	page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 2, Cursor: "c0"})
	if err != nil {
		t.Fatal(err)
	}
	want := []querykind.Summary{
		{ID: string(d1.ID), Title: "which way", Status: "user", Time: d1.RegisteredAt},
		{ID: string(d2.ID), Title: "which way", Status: "user", Time: d2.RegisteredAt},
	}
	if !slices.Equal(page.Items, want) || page.Total != 5 || page.Next != "reader-cursor" {
		t.Errorf("page: %+v", page)
	}
	if listTx != tx || listed.Limit != 2 || listed.Cursor != "c0" {
		t.Errorf("filter %+v, tx passed on: %v", listed, listTx == tx)
	}

	rec, err := k.Get(ctx, tx, string(d1.ID))
	if err != nil {
		t.Fatal(err)
	}
	if getTx != tx || !slices.Equal(got.IDs, []ids.DecisionID{d1.ID}) {
		t.Errorf("get filter %+v", got)
	}
	if !slices.Equal(recordKeys(rec), fieldNames(k.Descriptor())) {
		t.Errorf("record keys %v, fields %v", recordKeys(rec), fieldNames(k.Descriptor()))
	}
	if rec["item"] != nil || rec["choice"] != "a" {
		t.Errorf("record: %v", rec)
	}
	if cs, _ := rec["corrections"].([]any); len(cs) != 1 {
		t.Errorf("corrections: %v", rec["corrections"])
	}

	for _, id := range []string{string(d2.ID), "not an identifier", ""} {
		if _, err := k.Get(ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", id, err)
		}
	}
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Error(err)
	}
}

func TestDecisionKindFilters(t *testing.T) {
	var got ledger.DecisionFilter
	fake := &ledgertest.Fake{DecisionsFunc: func(_ context.Context, _ *gorm.DB, f ledger.DecisionFilter) (ledger.DecisionPage, error) {
		got = f
		return ledger.DecisionPage{}, nil
	}}
	k := decisionKind{r: fake}
	ctx := tenantCtx(t)
	id1, id2, item := string(testID[ids.DecisionID](1)), string(testID[ids.DecisionID](2)), string(testID[ids.ItemID](3))
	_, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5000, Filter: map[string]any{
		"id": []any{id1, id2}, "item": item, "project": "p1", "source": "user",
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := ledger.DecisionFilter{
		IDs: []ids.DecisionID{ids.DecisionID(id1), ids.DecisionID(id2)}, Item: ids.ItemID(item),
		Project: "p1", Source: "user", Limit: 1000,
	}
	if !slices.Equal(got.IDs, want.IDs) || got.Item != want.Item || got.Project != want.Project ||
		got.Source != want.Source || got.Limit != want.Limit {
		t.Errorf("got %+v, want %+v", got, want)
	}

	for name, filter := range map[string]map[string]any{
		"unknown source": {"source": "nobody"},
		"source as list": {"source": []any{"user"}},
		"unknown key":    {"colour": "red"},
		"id as number":   {"id": 3.0},
	} {
		if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 1, Filter: filter}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	if _, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 1}); err == nil {
		t.Error("a call without a tenant succeeded")
	}
}
