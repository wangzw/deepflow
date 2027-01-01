package querykinds

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// unit returns a waiting unit of item n of project p with the given ends.
func unit(p ids.ProjectID, n int, since int, ends ...reconcile.End) reconcile.WaitingUnit {
	return reconcile.WaitingUnit{
		Unit: item(p, n),
		Direct: []reconcile.WaitFact{{
			Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: item(p, n+100)},
			Since:  at(since),
			Detail: "waits",
		}},
		Ends: ends,
		Via:  []ids.ItemID{itemID(n + 100)},
	}
}

var (
	endAnswer   = reconcile.End{Class: reconcile.Indefinite, Kind: reconcile.EndUserAnswer, Pending: "pending-1", Since: at(1)}
	endRun      = reconcile.End{Class: reconcile.Progressing, Kind: reconcile.EndRun, Object: reconcile.Object{Project: projectID(1), Kind: reconcile.ObjectRun, ID: "run-1"}, Since: at(2)}
	endStall    = reconcile.End{Class: reconcile.AlreadyAnomaly, Kind: reconcile.EndStallRecord, Since: at(3)}
	endTimed    = reconcile.End{Class: reconcile.Indefinite, Kind: reconcile.EndTimedResume, Until: at(90), Since: at(4)}
	noEndsUnit  = 1
	answerUnit  = 2
	mixedUnit   = 3
	stalledUnit = 4
	otherUnit   = 5
)

// seedUnits stores, for the tenant in ctx, a check that saves five waiting
// units: one without ends, one with an indefinite end, one with two classes
// (project 2), one with an anomaly end and one with a timed resume (project 2).
func (f *fixture) seedUnits(t *testing.T, ctx context.Context) {
	t.Helper()
	p1, p2 := projectID(1), projectID(2)
	f.saveCheck(t, ctx, store.CheckResult{
		At: at(10),
		Waiting: []reconcile.WaitingUnit{
			unit(p1, noEndsUnit, 5),
			unit(p1, answerUnit, 6, endAnswer),
			unit(p2, mixedUnit, 7, endAnswer, endRun),
			unit(p1, stalledUnit, 8, endStall),
			unit(p2, otherUnit, 9, endTimed),
		},
	})
}

func (f *fixture) unitList(t *testing.T, ctx context.Context, filter map[string]any, cursor string, limit int) (querykind.Page, error) {
	t.Helper()
	var page querykind.Page
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		page, err = waitingUnitKind{}.List(ctx, tx, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
		return err
	})
	return page, err
}

func (f *fixture) unitGet(ctx context.Context, id string) (querykind.Record, error) {
	var rec querykind.Record
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		rec, err = waitingUnitKind{}.Get(ctx, tx, id)
		return err
	})
	return rec, err
}

func unitIDs(page querykind.Page) []string {
	out := make([]string, len(page.Items))
	for i, s := range page.Items {
		out[i] = s.ID
	}
	return out
}

func TestWaitingUnitKindListAndGet(t *testing.T) {
	f := newFixture(t)
	f.seedUnits(t, f.ctx)
	page, err := f.unitList(t, f.ctx, nil, "", 50)
	if err != nil || page.Total != 5 || page.Next != "" {
		t.Fatalf("List = %+v, %v; want 5 units and no next page", page, err)
	}
	want := []string{string(itemID(1)), string(itemID(2)), string(itemID(3)), string(itemID(4)), string(itemID(5))}
	if got := unitIDs(page); !slices.Equal(got, want) {
		t.Errorf("ids = %v, want ascending %v", got, want)
	}
	wantStatus := []string{"none", "indefinite", "mixed", "anomaly", "indefinite"}
	for i, it := range page.Items {
		if it.Status != wantStatus[i] || it.Title != it.ID {
			t.Errorf("summary %d = %+v, want status %s and the id as title", i, it, wantStatus[i])
		}
	}
	if !page.Items[1].Time.Equal(at(6)) || !page.Items[0].Time.Equal(at(5)) {
		t.Errorf("times = %v, %v; want the start of the direct wait", page.Items[0].Time, page.Items[1].Time)
	}

	rec, err := f.unitGet(f.ctx, string(itemID(3)))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec["checked_at"] != timeText(at(10)) || rec["direct_total"] != 1 || rec["ends_total"] != 2 || rec["via_total"] != 1 {
		t.Errorf("record = %#v", rec)
	}
	ends, ok := rec["ends"].([]endEntry)
	if !ok || len(ends) != 2 || ends[0].Kind != "user-answer" || ends[0].Pending == nil || *ends[0].Pending != "pending-1" || ends[1].Object == nil || ends[1].Object.ID != "run-1" {
		t.Errorf("ends = %#v", rec["ends"])
	}
	if unit, ok := rec["unit"].(*objectEntry); !ok || unit.ID != string(itemID(3)) || unit.Project != string(projectID(2)) {
		t.Errorf("unit = %#v", rec["unit"])
	}
	if _, err := json.Marshal(rec); err != nil {
		t.Errorf("record does not encode: %v", err)
	}
	for _, id := range []string{"unknown", "", string(itemID(99))} {
		if _, err := f.unitGet(f.ctx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q) = %v, want ErrNotFound", id, err)
		}
	}
}

func TestWaitingUnitKindFilters(t *testing.T) {
	f := newFixture(t)
	f.seedUnits(t, f.ctx)
	cases := []struct {
		name   string
		filter map[string]any
		want   []int
	}{
		{"project", map[string]any{"project": string(projectID(2))}, []int{3, 5}},
		{"two projects", map[string]any{"project": []any{string(projectID(1)), string(projectID(2))}}, []int{1, 2, 3, 4, 5}},
		{"class indefinite", map[string]any{"end_class": "indefinite"}, []int{2, 3, 5}},
		{"class progressing matches a unit with two classes", map[string]any{"end_class": "progressing"}, []int{3}},
		{"either class", map[string]any{"end_class": []any{"progressing", "anomaly"}}, []int{3, 4}},
		{"kind", map[string]any{"end_kind": "timed-resume"}, []int{5}},
		{"kinds", map[string]any{"end_kind": []any{"user-answer", "run"}}, []int{2, 3}},
		{"combined", map[string]any{"project": string(projectID(2)), "end_class": "indefinite"}, []int{3, 5}},
		{"combined to nothing", map[string]any{"project": string(projectID(1)), "end_kind": "run"}, nil},
	}
	for _, c := range cases {
		page, err := f.unitList(t, f.ctx, c.filter, "", 50)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		var want []string
		for _, n := range c.want {
			want = append(want, string(itemID(n)))
		}
		if got := unitIDs(page); !slices.Equal(got, want) || page.Total != len(want) {
			t.Errorf("%s: got %v (total %d), want %v", c.name, got, page.Total, want)
		}
	}
	if _, err := f.unitList(t, f.ctx, map[string]any{"end_class": "nope"}, "", 50); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("bad class = %v, want ErrInvalidFilter", err)
	}
}

func TestWaitingUnitKindPaging(t *testing.T) {
	f := newFixture(t)
	f.seedUnits(t, f.ctx)
	var seen []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("paging does not end")
		}
		page, err := f.unitList(t, f.ctx, nil, cursor, 2)
		if err != nil || page.Total != 5 {
			t.Fatalf("page %d = %+v, %v; want total 5", pages, page, err)
		}
		seen = append(seen, unitIDs(page)...)
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if len(seen) != 5 || !slices.IsSorted(seen) || len(slices.Compact(slices.Clone(seen))) != 5 {
		t.Errorf("paging saw %v, want every unit once in order", seen)
	}
	if _, err := f.unitList(t, f.ctx, nil, encodeCursor(anomalyKindName, "1"), 2); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("cursor of another kind = %v, want ErrInvalidFilter", err)
	}
}

func TestWaitingUnitRecordBoundsLongVia(t *testing.T) {
	f := newFixture(t)
	u := unit(projectID(1), 1, 5)
	for i := range 300 {
		u.Via = append(u.Via, itemID(1000+i))
		u.Direct = append(u.Direct, reconcile.WaitFact{
			Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: item(projectID(1), 2000+i)},
			Since:  at(i),
		})
		u.Ends = append(u.Ends, reconcile.End{Class: reconcile.Progressing, Kind: reconcile.EndRun, Object: reconcile.Object{Project: projectID(1), Kind: reconcile.ObjectRun, ID: string(itemID(3000 + i))}})
	}
	f.saveCheck(t, f.ctx, store.CheckResult{At: at(10), Waiting: []reconcile.WaitingUnit{u}})
	rec, err := f.unitGet(f.ctx, string(itemID(1)))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec["via_total"] != 301 || rec["direct_total"] != 301 || rec["ends_total"] != 300 {
		t.Errorf("totals = %v, %v, %v; want 301, 301, 300", rec["via_total"], rec["direct_total"], rec["ends_total"])
	}
	via := rec["via"].([]string)
	direct := rec["direct"].([]waitEntry)
	ends := rec["ends"].([]endEntry)
	if len(via) == 0 || len(via) >= 301 || len(direct) != directPerUnit || len(ends) == 0 || len(ends) >= 300 {
		t.Errorf("kept %d via, %d direct, %d ends", len(via), len(direct), len(ends))
	}
	for name, list := range map[string]any{"via": via, "direct": direct, "ends": ends} {
		b, merr := json.Marshal(list)
		if merr != nil || len(b) > listBudget {
			t.Errorf("%s encodes to %d bytes, %v; want at most %d", name, len(b), merr, listBudget)
		}
	}
	whole, err := json.Marshal(rec)
	if err != nil || len(whole) > 32<<10 {
		t.Errorf("record is %d bytes, %v; want at most 32 KiB", len(whole), err)
	}
	if via[0] != string(itemID(101)) {
		t.Errorf("via[0] = %s, entries must drop from the end", via[0])
	}
}

func TestWaitingUnitKindIgnoresFindingRows(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)(reconcile.CredentialKey("a"))
	f.saveCheck(t, f.ctx, store.CheckResult{
		At:      at(10),
		Found:   []reconcile.Anomaly{finding(key, projectID(1), 1, 1)},
		Waiting: []reconcile.WaitingUnit{unit(projectID(1), 7, 2, endAnswer)},
	})
	var rows int64
	if err := f.read(f.ctx, func(tx *gorm.DB) error {
		return tx.WithContext(f.ctx).Model(&store.CheckResultRow{}).Where("kind = ?", "anomaly").Count(&rows).Error
	}); err != nil || rows != 1 {
		t.Fatalf("anomaly rows = %d, %v; want the finding row to exist", rows, err)
	}
	page, err := f.unitList(t, f.ctx, nil, "", 50)
	if err != nil || page.Total != 1 || len(page.Items) != 1 || page.Items[0].ID != string(itemID(7)) {
		t.Errorf("List = %+v, %v; want only the waiting unit", page, err)
	}
	if _, gerr := f.unitGet(f.ctx, string(key)); !errors.Is(gerr, querykind.ErrNotFound) {
		t.Errorf("Get(cause key) = %v, want ErrNotFound", gerr)
	}
	byProject, err := f.unitList(t, f.ctx, map[string]any{"project": string(projectID(1))}, "", 50)
	if err != nil || byProject.Total != 1 {
		t.Errorf("List by project = %+v, %v; want 1", byProject, err)
	}
}

func TestWaitingUnitKindTenantScoped(t *testing.T) {
	f := newFixture(t)
	f.seedUnits(t, f.other)
	page, err := f.unitList(t, f.ctx, nil, "", 50)
	if err != nil || page.Total != 0 || len(page.Items) != 0 {
		t.Errorf("List in tenant-a = %+v, %v; want nothing", page, err)
	}
	if _, gerr := f.unitGet(f.ctx, string(itemID(1))); !errors.Is(gerr, querykind.ErrNotFound) {
		t.Errorf("Get in tenant-a = %v, want ErrNotFound", gerr)
	}
	theirs, err := f.unitList(t, f.other, nil, "", 50)
	if err != nil || theirs.Total != 5 {
		t.Fatalf("List in tenant-b = %+v, %v; want 5", theirs, err)
	}
	rec, err := f.unitGet(f.other, string(itemID(1)))
	if err != nil {
		t.Fatalf("Get in tenant-b: %v", err)
	}
	var declared, got []string
	for _, fd := range (waitingUnitKind{}).Descriptor().Fields {
		declared = append(declared, fd.Name)
	}
	for k := range rec {
		got = append(got, k)
	}
	slices.Sort(declared)
	slices.Sort(got)
	if !slices.Equal(got, declared) {
		t.Errorf("record keys = %v, want %v", got, declared)
	}
	if err := querykind.Validate((waitingUnitKind{}).Descriptor()); err != nil {
		t.Errorf("Validate: %v", err)
	}
}
