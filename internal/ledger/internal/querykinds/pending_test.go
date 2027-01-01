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

func samplePending(n int) ledger.PendingRecord {
	return ledger.PendingRecord{
		ID: testID[ids.PendingID](n), Subject: ledger.PendingSubject{Project: "p1", Item: testID[ids.ItemID](1)},
		Question: "which branch", Options: []string{"main"}, RaisedAt: t0.Add(time.Duration(n) * time.Minute),
		Notes: []ledger.PendingNote{{At: t0, Text: "a note"}},
	}
}

func TestPendingKindStatuses(t *testing.T) {
	open, answered, withdrawn := samplePending(1), samplePending(2), samplePending(3)
	answered.Answer = &ledger.PendingAnswer{At: t0.Add(time.Hour)}
	withdrawn.Withdrawn = &ledger.Removal{At: t0.Add(time.Hour), Reason: "moot"}
	fake := &ledgertest.Fake{PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
		return ledger.PendingPage{Pendings: []ledger.PendingRecord{open, answered, withdrawn}, Total: 3}, nil
	}}
	page, err := pendingKind{r: fake}.List(tenantCtx(t), nil, querykind.ListRequest{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	var statuses []string
	for _, s := range page.Items {
		statuses = append(statuses, s.Status)
	}
	if !slices.Equal(statuses, []string{"open", "answered", "withdrawn"}) {
		t.Errorf("statuses %v", statuses)
	}
	if page.Items[1].Time != answered.RaisedAt || page.Items[0].Title != "which branch" {
		t.Errorf("items %+v", page.Items)
	}
}

func TestPendingKindListAndGet(t *testing.T) {
	p1, p2 := samplePending(1), samplePending(2)
	p1.Answer = &ledger.PendingAnswer{At: t0.Add(time.Hour)}
	var listed, got ledger.PendingFilter
	var listTx, getTx *gorm.DB
	fake := &ledgertest.Fake{PendingsFunc: func(_ context.Context, tx *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
		if len(f.IDs) == 1 {
			got, getTx = f, tx
			if f.IDs[0] == p1.ID {
				return ledger.PendingPage{Pendings: []ledger.PendingRecord{p1}, Total: 1}, nil
			}
			return ledger.PendingPage{}, nil
		}
		listed, listTx = f, tx
		return ledger.PendingPage{Pendings: []ledger.PendingRecord{p1}, Total: 4, Next: "reader-cursor"}, nil
	}}
	k := pendingKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}

	item := string(testID[ids.ItemID](1))
	page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 3, Cursor: "c0", Filter: map[string]any{
		"id": []any{string(p1.ID), string(p2.ID)}, "item": item, "project": "p1", "answered": true, "withdrawn": false,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 4 || page.Next != "reader-cursor" || len(page.Items) != 1 {
		t.Errorf("page %+v", page)
	}
	if listTx != tx || listed.Limit != 3 || listed.Cursor != "c0" || listed.Item != ids.ItemID(item) ||
		listed.Project != "p1" || !slices.Equal(listed.IDs, []ids.PendingID{p1.ID, p2.ID}) ||
		listed.Answered == nil || !*listed.Answered || listed.Withdrawn == nil || *listed.Withdrawn {
		t.Errorf("filter %+v", listed)
	}

	rec, err := k.Get(ctx, tx, string(p1.ID))
	if err != nil {
		t.Fatal(err)
	}
	if getTx != tx || !slices.Equal(got.IDs, []ids.PendingID{p1.ID}) {
		t.Errorf("get filter %+v", got)
	}
	if !slices.Equal(recordKeys(rec), fieldNames(k.Descriptor())) {
		t.Errorf("record keys %v, fields %v", recordKeys(rec), fieldNames(k.Descriptor()))
	}
	if rec["raiser"] != nil || rec["answer"] == nil || rec["withdrawn"] != nil {
		t.Errorf("record: %v", rec)
	}
	if ns, _ := rec["notes"].([]any); len(ns) != 1 {
		t.Errorf("notes: %v", rec["notes"])
	}

	for _, id := range []string{string(p2.ID), "not an identifier", ""} {
		if _, err := k.Get(ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", id, err)
		}
	}
	if _, err := k.List(ctx, tx, querykind.ListRequest{Limit: 1, Filter: map[string]any{"answered": "yes"}}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("answered as text: %v", err)
	}
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Error(err)
	}
}
