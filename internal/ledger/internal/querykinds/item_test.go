package querykinds

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func sampleTask() ledger.Item {
	id := testID[ids.ItemID](1)
	return ledger.Item{
		ItemRecord: ledger.ItemRecord{
			ID: id, Kind: ledger.ItemTask, Project: "p1", Title: "a task", CreatedAt: t0,
			CreatedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
			Task: &ledger.TaskFields{
				Origin: ledger.Origin{Requirement: "r1"}, Scope: "scope", DoneCriteria: "done", TargetBranch: "main",
			},
		},
		Task: id, Status: ledger.StatusStarted, StatusSince: t0.Add(time.Hour), Reopened: true,
		Issue: &ledger.IssueRef{Ref: "#7", Link: "https://example.test/7"},
	}
}

func sampleUnit() ledger.Item {
	return ledger.Item{
		ItemRecord: ledger.ItemRecord{
			ID: testID[ids.ItemID](2), Kind: ledger.ItemUnit, Project: "p1", Parent: testID[ids.ItemID](1),
			Title: "a unit", CreatedAt: t0,
			CreatedBy: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: testID[ids.RunID](9)},
			Unit: &ledger.UnitFields{
				Priority: ledger.PriorityNormal, Fix: true,
				IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{testID[ids.ItemID](5)}},
			},
		},
		Task: testID[ids.ItemID](1), Status: ledger.StatusRegistered, StatusSince: t0,
	}
}

func sampleWorkItem() ledger.Item {
	return ledger.Item{
		ItemRecord: ledger.ItemRecord{
			ID: testID[ids.ItemID](3), Kind: ledger.ItemWorkItem, Project: "p1", Parent: testID[ids.ItemID](2),
			Title: "a work item", CreatedAt: t0, WorkItem: &ledger.WorkItemFields{Number: "W1"},
		},
		Task: testID[ids.ItemID](1), Status: ledger.StatusCompleted, StatusSince: t0.Add(2 * time.Hour),
	}
}

func TestItemKindListAndGet(t *testing.T) {
	task, unit := sampleTask(), sampleUnit()
	var filter ledger.ItemFilter
	var listTx, getTx *gorm.DB
	fake := &ledgertest.Fake{
		ListItemsFunc: func(_ context.Context, tx *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
			filter, listTx = f, tx
			return ledger.ItemPage{Items: []ledger.Item{task, unit}, Total: 9, Next: "reader-cursor"}, nil
		},
		ItemsFunc: func(_ context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
			getTx = tx
			if len(in) == 1 && in[0] == task.ID {
				return []ledger.Item{task}, nil
			}
			return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(in[0])}
		},
	}
	k := itemKind{r: fake}
	ctx := tenantCtx(t)
	tx := &gorm.DB{}

	page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if listTx != tx {
		t.Error("List did not pass the caller's transaction on")
	}
	want := []querykind.Summary{
		{ID: string(task.ID), Title: "a task", Status: "started", Time: task.StatusSince},
		{ID: string(unit.ID), Title: "a unit", Status: "registered", Time: unit.StatusSince},
	}
	if !slices.Equal(page.Items, want) || page.Total != 9 || page.Next != "reader-cursor" {
		t.Errorf("page: %+v", page)
	}
	if filter.Limit != 2 || filter.Cursor != "" {
		t.Errorf("filter: %+v", filter)
	}

	rec, err := k.Get(ctx, tx, string(task.ID))
	if err != nil {
		t.Fatal(err)
	}
	if getTx != tx {
		t.Error("Get did not pass the caller's transaction on")
	}
	if rec["id"] != string(task.ID) || rec["status"] != "started" || rec["reopened"] != true || rec["task_id"] != string(task.ID) {
		t.Errorf("record: %v", rec)
	}

	for _, id := range []string{string(unit.ID), "not an identifier", "", "../x"} {
		if _, err := k.Get(ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", id, err)
		}
	}
}

func TestItemKindFilters(t *testing.T) {
	var got ledger.ItemFilter
	fake := &ledgertest.Fake{ListItemsFunc: func(_ context.Context, _ *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
		got = f
		return ledger.ItemPage{}, nil
	}}
	k := itemKind{r: fake}
	ctx := tenantCtx(t)
	parent := string(testID[ids.ItemID](4))
	req := querykind.ListRequest{
		Cursor: "c1",
		Limit:  5000,
		Filter: map[string]any{
			"project":     "p1",
			"kind":        []any{"unit", "work-item"},
			"parent":      parent,
			"requirement": "r1",
			"report":      "rep1",
			"status":      []any{"started", "landed"},
			"ended":       false,
			"ended_from":  "2027-01-01T08:00:00+08:00",
			"ended_to":    "2027-02-01T00:00:00Z",
		},
	}
	if _, err := k.List(ctx, nil, req); err != nil {
		t.Fatal(err)
	}
	ended := false
	want := ledger.ItemFilter{
		Project:     "p1",
		Kinds:       []ledger.ItemKind{ledger.ItemUnit, ledger.ItemWorkItem},
		Parent:      ids.ItemID(parent),
		Requirement: "r1",
		Report:      "rep1",
		Statuses:    []ledger.Status{ledger.StatusStarted, ledger.StatusLanded},
		Ended:       &ended,
		EndedFrom:   time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		EndedTo:     time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC),
		Cursor:      "c1",
		Limit:       1000,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("filter:\n got %+v\nwant %+v", got, want)
	}

	for name, filter := range map[string]map[string]any{
		"unknown key":    {"colour": "red"},
		"unknown status": {"status": "sleeping"},
		"unknown kind":   {"kind": "epic"},
		"bad time":       {"ended_from": "yesterday"},
		"ended as text":  {"ended": "yes"},
	} {
		_, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: filter})
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
}

func TestItemKindPaging(t *testing.T) {
	all := []ledger.Item{sampleTask(), sampleUnit(), sampleWorkItem()}
	calls := 0
	fake := &ledgertest.Fake{ListItemsFunc: func(_ context.Context, _ *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
		calls++
		start := 0
		switch f.Cursor {
		case "":
		case "after-1":
			start = 1
		case "after-2":
			start = 2
		default:
			return ledger.ItemPage{}, ledger.ErrInvalidQuery
		}
		end := min(start+f.Limit, len(all))
		next := ""
		if end < len(all) {
			next = "after-" + string(rune('0'+end))
		}
		return ledger.ItemPage{Items: all[start:end], Total: len(all), Next: next}, nil
	}}
	k := itemKind{r: fake}
	ctx := tenantCtx(t)
	var seen []string
	cursor := ""
	for range 5 {
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 1, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 3 || len(page.Items) != 1 {
			t.Fatalf("page: %+v", page)
		}
		seen = append(seen, page.Items[0].ID)
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if len(seen) != 3 || calls != 3 {
		t.Errorf("visited %v in %d calls", seen, calls)
	}
	_, err := k.List(ctx, nil, querykind.ListRequest{Limit: 1, Cursor: "forged"})
	if !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("refused cursor: got %v, want ErrInvalidFilter", err)
	}
	other := errors.New("database is closed")
	fake.ListItemsFunc = func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
		return ledger.ItemPage{}, other
	}
	if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 1}); !errors.Is(err, other) || errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("reader error: got %v", err)
	}
	if _, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 1}); err == nil {
		t.Error("a call without a tenant succeeded")
	}
}

func TestItemRecordKeys(t *testing.T) {
	d := itemKind{}.Descriptor()
	if err := querykind.Validate(d); err != nil {
		t.Fatal(err)
	}
	if d.Name != "ledger.item" || d.Module != ledger.ModuleName || d.OwnTransaction {
		t.Errorf("descriptor: %+v", d)
	}
	for _, f := range d.Filters {
		if f.Name == "status" && (!f.Multiple || !slices.Equal(f.Values, texts(ledger.Status("").Values()))) {
			t.Errorf("status filter: %+v", f)
		}
	}
	items := []ledger.Item{sampleTask(), sampleUnit(), sampleWorkItem()}
	fake := &ledgertest.Fake{ItemsFunc: func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
		for _, it := range items {
			if it.ID == in[0] {
				return []ledger.Item{it}, nil
			}
		}
		return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(in[0])}
	}}
	k := itemKind{r: fake}
	ctx := tenantCtx(t)
	var fields []string
	for _, f := range d.Fields {
		fields = append(fields, f.Name)
	}
	slices.Sort(fields)
	for _, it := range items {
		rec, err := k.Get(ctx, nil, string(it.ID))
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for key := range rec {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if !slices.Equal(keys, fields) {
			t.Errorf("%s: keys %v, fields %v", it.Kind, keys, fields)
		}
		for part, present := range map[string]bool{
			"task": it.Kind == ledger.ItemTask, "unit": it.Kind == ledger.ItemUnit, "work_item": it.Kind == ledger.ItemWorkItem,
		} {
			if (rec[part] != nil) != present {
				t.Errorf("%s: part %s = %v", it.Kind, part, rec[part])
			}
		}
	}
	rec, _ := k.Get(ctx, nil, string(items[1].ID))
	if rec["parent"] != string(items[1].Parent) || rec["issue"] != nil {
		t.Errorf("unit: parent %v issue %v", rec["parent"], rec["issue"])
	}
	taskRec, _ := k.Get(ctx, nil, string(items[0].ID))
	if taskRec["parent"] != nil {
		t.Errorf("task parent: %v", taskRec["parent"])
	}
}
