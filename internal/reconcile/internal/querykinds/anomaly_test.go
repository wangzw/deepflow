package querykinds

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// finding returns an anomaly that a check found, affecting item n of project
// p.
func finding(key reconcile.CauseKey, p ids.ProjectID, n int, since int) reconcile.Anomaly {
	return reconcile.Anomaly{
		Key:      key,
		Source:   reconcile.SourceReconcile,
		Affected: []reconcile.Affected{{Object: item(p, n), Since: at(since), LastError: "boom"}},
		Since:    at(since),
	}
}

// anomalyList lists the anomaly kind for the tenant in ctx.
func (f *fixture) anomalyList(t *testing.T, ctx context.Context, filter map[string]any, cursor string, limit int) (querykind.Page, error) {
	t.Helper()
	var page querykind.Page
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		page, err = anomalyKind{}.List(ctx, tx, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
		return err
	})
	return page, err
}

// anomalyGet gets one record of the anomaly kind for the tenant in ctx.
func (f *fixture) anomalyGet(ctx context.Context, id string) (querykind.Record, error) {
	var rec querykind.Record
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		rec, err = anomalyKind{}.Get(ctx, tx, id)
		return err
	})
	return rec, err
}

func titles(page querykind.Page) []string {
	out := make([]string, len(page.Items))
	for i, s := range page.Items {
		out[i] = s.Title
	}
	return out
}

// seeded holds the keys of seedAnomalies.
type seeded struct {
	credA, credB, silent, stall reconcile.CauseKey
}

// seedAnomalies stores, for the tenant in ctx, a check that finds credA (project
// 1) and credB (project 2) and sees a stalled run (project 1, stops dispatch)
// and a stall record (project 2); marks credA known; and stores a second check
// that finds only credA, which clears the other three.
func (f *fixture) seedAnomalies(t *testing.T, ctx context.Context) seeded {
	t.Helper()
	key := mustKey(t)
	s := seeded{
		credA:  key(reconcile.CredentialKey("a")),
		credB:  key(reconcile.CredentialKey("b")),
		silent: key(reconcile.RunSilentKey("run-1")),
		stall:  key(reconcile.StallKey("dispatch", "x")),
	}
	p1, p2 := projectID(1), projectID(2)
	f.saveCheck(t, ctx, store.CheckResult{
		At:    at(10),
		Found: []reconcile.Anomaly{finding(s.credA, p1, 1, 1), finding(s.credB, p2, 2, 2)},
		Stalls: []reconcile.StallFact{
			{Key: s.silent, Object: reconcile.Object{Project: p1, Kind: reconcile.ObjectRun, ID: "run-1"}, Since: at(3), StopsDispatch: true},
			{Key: s.stall, Object: reconcile.Object{Project: p2, Kind: reconcile.ObjectItem, ID: string(itemID(9))}, Since: at(4)},
		},
	})
	f.markKnown(t, ctx, at(15), s.credA, "rotation planned")
	f.saveCheck(t, ctx, store.CheckResult{At: at(20), Found: []reconcile.Anomaly{finding(s.credA, p1, 1, 1)}})
	return s
}

func TestAnomalyKindListAndGet(t *testing.T) {
	f := newFixture(t)
	s := f.seedAnomalies(t, f.ctx)

	page, err := f.anomalyList(t, f.ctx, nil, "", 50)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if page.Total != 4 || len(page.Items) != 4 || page.Next != "" {
		t.Fatalf("List = total %d, %d items, next %q; want 4, 4, none", page.Total, len(page.Items), page.Next)
	}
	for i := 1; i < len(page.Items); i++ {
		a, _ := strconv.Atoi(page.Items[i-1].ID)
		b, _ := strconv.Atoi(page.Items[i].ID)
		if a <= b {
			t.Errorf("items %d and %d have positions %d and %d; want newest first", i-1, i, a, b)
		}
	}
	status := map[string]string{}
	for _, it := range page.Items {
		status[it.Title] = it.Status
		if it.Time.IsZero() {
			t.Errorf("item %s has no time", it.Title)
		}
	}
	want := map[string]string{string(s.credA): "known", string(s.credB): "cleared", string(s.silent): "cleared", string(s.stall): "cleared"}
	for k, v := range want {
		if status[k] != v {
			t.Errorf("status of %s = %q, want %q", k, status[k], v)
		}
	}

	var idA string
	for _, it := range page.Items {
		if it.Title == string(s.credA) {
			idA = it.ID
		}
	}
	rec, err := f.anomalyGet(f.ctx, idA)
	if err != nil {
		t.Fatalf("Get(%s): %v", idA, err)
	}
	if rec["key"] != string(s.credA) || rec["known"] != true || rec["present"] != true ||
		rec["known_reason"] != "rotation planned" || rec["known_at"] != timeText(at(15)) ||
		rec["cleared_at"] != nil || rec["cleared_position"] != nil || rec["source"] != "reconcile" {
		t.Errorf("Get(%s) = %#v", idA, rec)
	}
	if rec["affected_total"] != 1 {
		t.Errorf("affected_total = %v, want 1", rec["affected_total"])
	}

	for _, it := range page.Items {
		if it.Status != "cleared" {
			continue
		}
		rec, err := f.anomalyGet(f.ctx, it.ID)
		if err != nil {
			t.Fatalf("Get(%s): %v", it.ID, err)
		}
		if rec["present"] != false || rec["cleared_at"] != timeText(at(20)) || rec["cleared_position"] == nil || rec["known"] != false || rec["known_reason"] != nil {
			t.Errorf("cleared record %s = %#v", it.Title, rec)
		}
	}

	for _, id := range []string{"999999", "0", "abc", "", "-1", "1.5"} {
		if _, err := f.anomalyGet(f.ctx, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q) error = %v, want ErrNotFound", id, err)
		}
	}
}

func TestAnomalyKindFilters(t *testing.T) {
	f := newFixture(t)
	s := f.seedAnomalies(t, f.ctx)
	keys := func(ks ...reconcile.CauseKey) []string {
		out := make([]string, len(ks))
		for i, k := range ks {
			out[i] = string(k)
		}
		slices.Sort(out)
		return out
	}
	p1, p2 := string(projectID(1)), string(projectID(2))
	cases := []struct {
		name   string
		filter string
		want   []string
	}{
		{"none", `{}`, keys(s.credA, s.credB, s.silent, s.stall)},
		{"project 1", fmt.Sprintf(`{"project":%q}`, p1), keys(s.credA, s.silent)},
		{"project 2", fmt.Sprintf(`{"project":%q}`, p2), keys(s.credB, s.stall)},
		{"both projects", fmt.Sprintf(`{"project":[%q,%q]}`, p1, p2), keys(s.credA, s.credB, s.silent, s.stall)},
		{"key", fmt.Sprintf(`{"key":%q}`, s.credB), keys(s.credB)},
		{"present", `{"present":true}`, keys(s.credA)},
		{"cleared", `{"present":false}`, keys(s.credB, s.silent, s.stall)},
		{"known", `{"known":true}`, keys(s.credA)},
		{"not known", `{"known":false}`, keys(s.credB, s.silent, s.stall)},
		{"source stalled-run", `{"source":"stalled-run"}`, keys(s.silent)},
		{"source several", `{"source":["stalled-run","stall-record"]}`, keys(s.silent, s.stall)},
		{"stops dispatch", `{"stops_dispatch":true}`, keys(s.silent)},
		{"does not stop dispatch", `{"stops_dispatch":false}`, keys(s.credA, s.credB, s.stall)},
		{"combined", fmt.Sprintf(`{"project":%q,"present":false}`, p1), keys(s.silent)},
		{"combined to nothing", fmt.Sprintf(`{"project":%q,"known":true,"source":"stalled-run"}`, p1), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			page, err := f.anomalyList(t, f.ctx, decodeFilter(t, c.filter), "", 50)
			if err != nil {
				t.Fatalf("List(%s): %v", c.filter, err)
			}
			got := titles(page)
			slices.Sort(got)
			if !slices.Equal(got, c.want) || page.Total != len(c.want) {
				t.Errorf("List(%s) = %v (total %d), want %v", c.filter, got, page.Total, c.want)
			}
		})
	}
	for _, bad := range []string{`{"nope":1}`, `{"source":"martian"}`, `{"project":"not-an-id"}`, `{"present":"yes"}`} {
		if _, err := f.anomalyList(t, f.ctx, decodeFilter(t, bad), "", 50); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List(%s) error = %v, want ErrInvalidFilter", bad, err)
		}
	}
	if _, err := f.anomalyList(t, f.ctx, nil, encodeCursor("reconcile.period", "5"), 50); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("List with another kind's cursor error = %v, want ErrInvalidFilter", err)
	}
	if _, err := f.anomalyList(t, f.ctx, nil, encodeCursor(anomalyKindName, "x"), 50); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("List with a cursor whose key is not a position: error = %v, want ErrInvalidFilter", err)
	}
}

func TestAnomalyKindPagesNewestFirst(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	var found []reconcile.Anomaly
	for i := range 7 {
		found = append(found, finding(key(reconcile.CredentialKey(fmt.Sprintf("c%d", i))), projectID(1), i, i))
	}
	f.saveCheck(t, f.ctx, store.CheckResult{At: at(10), Found: found})

	var visited []string
	var cursor string
	for page := 0; ; page++ {
		got, err := f.anomalyList(t, f.ctx, nil, cursor, 3)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if page == 0 {
			if got.Total != 7 {
				t.Errorf("first page total = %d, want 7", got.Total)
			}
			extra := append(slices.Clone(found), finding(key(reconcile.CredentialKey("late")), projectID(1), 8, 11))
			f.saveCheck(t, f.ctx, store.CheckResult{At: at(12), Found: extra})
		} else if got.Total != 8 {
			t.Errorf("page %d total = %d, want 8 (the matches now)", page, got.Total)
		}
		visited = append(visited, titles(got)...)
		if got.Next == "" {
			break
		}
		if len(got.Items) != 3 {
			t.Errorf("page %d has %d items, want 3", page, len(got.Items))
		}
		cursor = got.Next
	}
	if len(visited) != 7 {
		t.Fatalf("visited %v, want the 7 first matches once each", visited)
	}
	seen := map[string]bool{}
	for _, k := range visited {
		if seen[k] {
			t.Errorf("%s visited twice", k)
		}
		seen[k] = true
	}
	for _, a := range found {
		if !seen[string(a.Key)] {
			t.Errorf("%s never visited", a.Key)
		}
	}
	all, err := f.anomalyList(t, f.ctx, nil, "", 50)
	if err != nil || len(all.Items) != 8 || all.Items[0].Title != string(mustKey(t)(reconcile.CredentialKey("late"))) {
		t.Errorf("full list = %v, %v; want 8 with the late one first", titles(all), err)
	}
}

func TestAnomalyRecordBoundsLargeAffected(t *testing.T) {
	f := newFixture(t)
	items := make([]ids.ItemID, 200)
	affected := make([]reconcile.Affected, len(items))
	for i := range items {
		items[i] = itemID(i)
		affected[i] = reconcile.Affected{
			Object: item(projectID(1), i),
			Since:  at(i),
			Waiting: []reconcile.WaitFact{{
				Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: item(projectID(1), (i+1)%len(items))},
				Since:  at(i),
			}},
		}
	}
	cycleKey, err := reconcile.WaitCycleKey(items)
	if err != nil {
		t.Fatalf("WaitCycleKey: %v", err)
	}
	f.saveCheck(t, f.ctx, store.CheckResult{
		At:    at(10),
		Found: []reconcile.Anomaly{{Key: cycleKey, Source: reconcile.SourceReconcile, Affected: affected, Since: at(0)}},
	})
	page, err := f.anomalyList(t, f.ctx, nil, "", 50)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("List = %v, %v; want one record", page, err)
	}
	rec, err := f.anomalyGet(f.ctx, page.Items[0].ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec["affected_total"] != 200 {
		t.Errorf("affected_total = %v, want 200", rec["affected_total"])
	}
	kept, ok := rec["affected"].([]affectedEntry)
	if !ok || len(kept) == 0 || len(kept) >= 200 {
		t.Fatalf("affected has %d entries (%T), want some but fewer than 200", len(kept), rec["affected"])
	}
	listJSON, err := json.Marshal(kept)
	if err != nil || len(listJSON) > listBudget {
		t.Errorf("affected encodes to %d bytes, %v; want at most %d", len(listJSON), err, listBudget)
	}
	whole, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("encoding the record: %v", err)
	}
	// Intake cuts a text field at 8 KiB; the rest is bounded by the kind.
	if size := len(whole) - len(rec["affected_json"].(string)) + 8<<10; size > 32<<10 {
		t.Errorf("record is %d bytes after intake's cut, want at most 32 KiB", size)
	}
	var every []affectedEntry
	if err := json.Unmarshal([]byte(rec["affected_json"].(string)), &every); err != nil || len(every) != 200 {
		t.Errorf("affected_json holds %d entries, %v; want 200", len(every), err)
	}
	for i, e := range every {
		if e.ID != string(itemID(i)) {
			t.Fatalf("affected_json entry %d is %s, want %s", i, e.ID, itemID(i))
		}
	}
}

func TestAnomalyRecordCutsLongTexts(t *testing.T) {
	long := strings.Repeat("é", 400)
	a := reconcile.Affected{
		Object:    item(projectID(1), 1),
		LastError: long,
		Waiting:   make([]reconcile.WaitFact, 25),
	}
	a.Waiting[0].Detail = long
	cut := newAffectedEntry(a, true)
	if len(cut.LastError) > entryTextLimit || len(cut.Waiting[0].Detail) > entryTextLimit || len(cut.Waiting) != waitingPerObject || cut.WaitingTotal != 25 {
		t.Errorf("cut entry: error %d bytes, detail %d bytes, %d waits of %d", len(cut.LastError), len(cut.Waiting[0].Detail), len(cut.Waiting), cut.WaitingTotal)
	}
	whole := newAffectedEntry(a, false)
	if whole.LastError != long || len(whole.Waiting) != 25 {
		t.Errorf("uncut entry lost text or waits")
	}
}

func TestAnomalyKindTenantScoped(t *testing.T) {
	f := newFixture(t)
	s := f.seedAnomalies(t, f.other)
	f.saveCheck(t, f.ctx, store.CheckResult{At: at(10)})

	page, err := f.anomalyList(t, f.ctx, nil, "", 50)
	if err != nil || page.Total != 0 || len(page.Items) != 0 {
		t.Errorf("List in tenant-a = %v, %v; want nothing", page, err)
	}
	theirs, err := f.anomalyList(t, f.other, nil, "", 50)
	if err != nil || theirs.Total != 4 {
		t.Fatalf("List in tenant-b = %v, %v; want 4", theirs, err)
	}
	for _, it := range theirs.Items {
		if _, err2 := f.anomalyGet(f.ctx, it.ID); !errors.Is(err2, querykind.ErrNotFound) {
			t.Errorf("Get(%s) of tenant-b's record in tenant-a: %v, want ErrNotFound", it.ID, err2)
		}
		if _, err2 := f.anomalyGet(f.other, it.ID); err2 != nil {
			t.Errorf("Get(%s) in tenant-b: %v", it.ID, err2)
		}
	}
	byKey, err := f.anomalyList(t, f.ctx, map[string]any{"key": string(s.credA)}, "", 50)
	if err != nil || byKey.Total != 0 {
		t.Errorf("List by key in tenant-a = %v, %v; want nothing", byKey, err)
	}
}

func TestAnomalyRecordKeysMatchDescriptor(t *testing.T) {
	f := newFixture(t)
	f.seedAnomalies(t, f.ctx)
	var declared []string
	for _, fd := range (anomalyKind{}).Descriptor().Fields {
		declared = append(declared, fd.Name)
	}
	slices.Sort(declared)
	page, err := f.anomalyList(t, f.ctx, nil, "", 50)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, it := range page.Items {
		rec, err := f.anomalyGet(f.ctx, it.ID)
		if err != nil {
			t.Fatalf("Get(%s): %v", it.ID, err)
		}
		var got []string
		for k := range rec {
			got = append(got, k)
		}
		slices.Sort(got)
		if !slices.Equal(got, declared) {
			t.Errorf("record %s has keys %v, want exactly %v", it.Title, got, declared)
		}
	}
	if err := querykind.Validate((anomalyKind{}).Descriptor()); err != nil {
		t.Errorf("Validate: %v", err)
	}
}
