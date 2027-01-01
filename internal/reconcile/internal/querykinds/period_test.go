package querykinds

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// seededBranch is the target branch of the branch period of seedPeriods.
const seededBranch = "release/1.0:rc"

// projectScope is the scope of project p, or of its target branch when
// branch is not empty.
func projectScope(p ids.ProjectID, branch string) reconcile.Object {
	return reconcile.Object{Project: p, Kind: reconcile.ObjectProject, ID: branch}
}

// seedPeriods stores, for the tenant in ctx, through a check at minute 40 and
// an alive record: open periods platform-unreadable of project 2 from minute
// 5 and target-branch-fault of seededBranch of project 2 from minute 30, and
// closed periods hold of item 1 of project 1 over [0, 10), dispatch-stopped
// of project 1 over [10, 20) and service-not-running over [20, 30).
func (f *fixture) seedPeriods(t *testing.T, ctx context.Context) {
	t.Helper()
	p1, p2 := projectID(1), projectID(2)
	f.saveCheck(t, ctx, store.CheckResult{
		At: at(40),
		Opened: []reconcile.Period{
			{Kind: reconcile.PeriodPlatformUnreadable, Scope: projectScope(p2, ""), Start: at(5)},
			{Kind: reconcile.PeriodTargetBranchFault, Scope: projectScope(p2, seededBranch), Start: at(30)},
		},
		Closed: []reconcile.Period{
			{Kind: reconcile.PeriodHold, Scope: item(p1, 1), Start: at(0), End: ptr(at(10))},
			{Kind: reconcile.PeriodDispatchStopped, Scope: projectScope(p1, ""), Start: at(10), End: ptr(at(20))},
		},
	})
	f.recordAlive(t, ctx, at(41), &reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(20), End: ptr(at(30))})
}

// kindsOf returns the period kind at the head of each title of page.
func kindsOf(page querykind.Page) []string {
	out := make([]string, len(page.Items))
	for i, s := range page.Items {
		out[i], _, _ = strings.Cut(s.Title, " ")
	}
	return out
}

// TestPeriodKindListAndGet checks the summaries, order, ids and records of
// the excluded periods, and that stored texts the service does not know read
// as unknown.
func TestPeriodKindListAndGet(t *testing.T) {
	f := newFixture(t)
	k := excludedPeriodKind{}
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	f.seedPeriods(t, f.ctx)
	p1, p2, item1 := string(projectID(1)), string(projectID(2)), string(itemID(1))

	page, err := f.kindList(f.ctx, k, nil, "", 50)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if page.Total != 5 || page.Next != "" || len(page.Items) != 5 {
		t.Fatalf("List = %+v, want 5 items on one page", page)
	}
	want := []struct {
		summary querykind.Summary
		record  querykind.Record
	}{
		{
			querykind.Summary{Title: "target-branch-fault " + p2 + "/project/" + seededBranch, Status: "open", Time: at(30)},
			querykind.Record{"kind": "target-branch-fault", "scope": objectEntry{Project: p2, Kind: "project", ID: seededBranch}, "start": timeText(at(30)), "end": nil, "open": true},
		},
		{
			querykind.Summary{Title: "service-not-running service", Status: "closed", Time: at(20)},
			querykind.Record{"kind": "service-not-running", "scope": nil, "start": timeText(at(20)), "end": timeText(at(30)), "open": false},
		},
		{
			querykind.Summary{Title: "dispatch-stopped " + p1 + "/project/", Status: "closed", Time: at(10)},
			querykind.Record{"kind": "dispatch-stopped", "scope": objectEntry{Project: p1, Kind: "project"}, "start": timeText(at(10)), "end": timeText(at(20)), "open": false},
		},
		{
			querykind.Summary{Title: "platform-unreadable " + p2 + "/project/", Status: "open", Time: at(5)},
			querykind.Record{"kind": "platform-unreadable", "scope": objectEntry{Project: p2, Kind: "project"}, "start": timeText(at(5)), "end": nil, "open": true},
		},
		{
			querykind.Summary{Title: "hold " + p1 + "/item/" + item1, Status: "closed", Time: at(0)},
			querykind.Record{"kind": "hold", "scope": objectEntry{Project: p1, Kind: "item", ID: item1}, "start": timeText(at(0)), "end": timeText(at(10)), "open": false},
		},
	}
	for i, w := range want {
		got := page.Items[i]
		w.summary.ID = got.ID
		if got != w.summary {
			t.Errorf("item %d = %+v, want %+v", i, got, w.summary)
		}
		rec, err := f.kindGet(f.ctx, k, got.ID)
		if err != nil {
			t.Errorf("Get(%s): %v", got.ID, err)
			continue
		}
		wantDeclaredKeys(t, k, rec)
		wantJSON(t, "Get("+got.ID+")", rec, w.record)
	}
	if got, wantID := page.Items[4].ID, "hold:2027-01-01T05%3A17%3A15.123456789Z:"+p1+":item:"+item1; got != wantID {
		t.Errorf("id of the hold = %q, want %q", got, wantID)
	}
	if got, wantID := page.Items[1].ID, "service-not-running:2027-01-01T05%3A37%3A15.123456789Z:::"; got != wantID {
		t.Errorf("id of the whole-service period = %q, want %q", got, wantID)
	}

	t.Run("unknown texts", func(t *testing.T) {
		// The store writes only texts the service knows, so a row of a later
		// version is inserted directly.
		row := store.ExcludedPeriodRow{Kind: "eclipse", ScopeProject: p1, ScopeKind: "moon", ScopeID: "x", StartAt: at(50)}
		if err := f.db.WithContext(f.ctx).Create(&row).Error; err != nil {
			t.Fatalf("inserting a period of an unknown kind: %v", err)
		}
		page, err := f.kindList(f.ctx, k, nil, "", 1)
		if err != nil || page.Total != 6 || len(page.Items) != 1 {
			t.Fatalf("List = %+v, %v; want the new period first of 6", page, err)
		}
		if got, want := page.Items[0], (querykind.Summary{ID: page.Items[0].ID, Title: "unknown " + p1 + "/unknown/x", Status: "open", Time: at(50)}); got != want {
			t.Errorf("item = %+v, want %+v", got, want)
		}
		rec, err := f.kindGet(f.ctx, k, page.Items[0].ID)
		if err != nil {
			t.Fatalf("Get(%s): %v", page.Items[0].ID, err)
		}
		wantJSON(t, "Get", rec, querykind.Record{"kind": "unknown", "scope": objectEntry{Project: p1, Kind: "unknown", ID: "x"}, "start": timeText(at(50)), "end": nil, "open": true})
		if _, err := f.kindList(f.ctx, k, map[string]any{"kind": "eclipse"}, "", 50); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List by an unknown kind: %v, want ErrInvalidFilter", err)
		}
	})
}

// TestPeriodKindFilters checks each period filter alone and combined,
// including the edges of the half-open range [from, to), and the refusal of
// bad values.
func TestPeriodKindFilters(t *testing.T) {
	f := newFixture(t)
	k := excludedPeriodKind{}
	f.seedPeriods(t, f.ctx)
	f.saveCheck(t, f.other, store.CheckResult{At: at(40), Opened: []reconcile.Period{
		{Kind: reconcile.PeriodProjectPaused, Scope: projectScope(projectID(1), ""), Start: at(0)},
	}})
	p1, p2 := string(projectID(1)), string(projectID(2))
	const (
		branch     = "target-branch-fault"
		down       = "service-not-running"
		stopped    = "dispatch-stopped"
		unreadable = "platform-unreadable"
		hold       = "hold"
	)
	plus8 := `"` + at(10).In(time.FixedZone("", 8*3600)).Format(time.RFC3339Nano) + `"`
	cases := []struct {
		filter string
		want   []string
	}{
		{`{}`, []string{branch, down, stopped, unreadable, hold}},
		{`{"kind": "hold"}`, []string{hold}},
		{`{"kind": ["hold", "service-not-running"]}`, []string{down, hold}},
		{`{"kind": []}`, nil},
		{`{"project": "` + p1 + `"}`, []string{stopped, hold}},
		{`{"project": ["` + p1 + `", "` + p2 + `"]}`, []string{branch, stopped, unreadable, hold}},
		{`{"open": true}`, []string{branch, unreadable}},
		{`{"open": false}`, []string{down, stopped, hold}},
		// The hold ends at from, so it does not overlap.
		{`{"from": ` + stamp(at(10)) + `}`, []string{branch, down, stopped, unreadable}},
		{`{"from": ` + plus8 + `}`, []string{branch, down, stopped, unreadable}},
		// The dispatch stop starts at to, so it does not overlap.
		{`{"to": ` + stamp(at(10)) + `}`, []string{unreadable, hold}},
		{`{"from": ` + stamp(at(10)) + `, "to": ` + stamp(at(20)) + `}`, []string{stopped, unreadable}},
		// The open branch fault starts at to; the service period ends after from.
		{`{"from": ` + stamp(at(25)) + `, "to": ` + stamp(at(30)) + `}`, []string{down, unreadable}},
		// The service period ends at from; the open ones started before to.
		{`{"from": ` + stamp(at(30)) + `, "to": ` + stamp(at(31)) + `}`, []string{branch, unreadable}},
		// The hold starts at from.
		{`{"project": "` + p1 + `", "from": ` + stamp(at(0)) + `, "to": ` + stamp(at(1)) + `}`, []string{hold}},
		{`{"open": true, "project": "` + p2 + `", "kind": "target-branch-fault"}`, []string{branch}},
		{`{"kind": ["hold", "dispatch-stopped"], "open": false, "to": ` + stamp(at(5)) + `}`, []string{hold}},
	}
	for _, c := range cases {
		page, err := f.kindList(f.ctx, k, decodeFilter(t, c.filter), "", 50)
		if err != nil {
			t.Errorf("List(%s): %v", c.filter, err)
			continue
		}
		if got := kindsOf(page); !slices.Equal(got, c.want) || page.Total != len(c.want) {
			t.Errorf("List(%s) = %v (total %d), want %v", c.filter, got, page.Total, c.want)
		}
	}

	for _, bad := range []string{
		`{"project": "p-1"}`,
		`{"kind": "eclipse"}`,
		`{"kind": "unknown"}`,
		`{"from": "yesterday"}`,
		`{"to": 5}`,
		`{"open": "yes"}`,
		`{"open": [true]}`,
		`{"shape": "x"}`,
	} {
		if page, err := f.kindList(f.ctx, k, decodeFilter(t, bad), "", 50); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List(%s) = %+v, %v; want ErrInvalidFilter", bad, page, err)
		}
	}
}

// TestPeriodKindPagingEqualStarts checks that paging visits every period once
// in order when many periods share a start, with a stable total, and that a
// cursor the kind did not give is refused.
func TestPeriodKindPagingEqualStarts(t *testing.T) {
	f := newFixture(t)
	k := excludedPeriodKind{}
	p1, p2, p3 := projectID(1), projectID(2), projectID(3)
	open := func(kind reconcile.PeriodKind, scope reconcile.Object) reconcile.Period {
		return reconcile.Period{Kind: kind, Scope: scope, Start: at(7)}
	}
	f.saveCheck(t, f.ctx, store.CheckResult{
		At: at(40),
		Opened: []reconcile.Period{
			open(reconcile.PeriodPlatformUnreadable, projectScope(p3, "")),
			open(reconcile.PeriodTargetBranchFault, projectScope(p1, "b")),
			open(reconcile.PeriodHold, item(p1, 2)),
			open(reconcile.PeriodDispatchStopped, projectScope(p2, "")),
			open(reconcile.PeriodPlatformUnreadable, projectScope(p1, "")),
			open(reconcile.PeriodHold, item(p1, 1)),
			open(reconcile.PeriodTargetBranchFault, projectScope(p1, "a")),
			open(reconcile.PeriodDispatchStopped, projectScope(p1, "")),
			open(reconcile.PeriodPlatformUnreadable, projectScope(p2, "")),
		},
		Closed: []reconcile.Period{{Kind: reconcile.PeriodProjectPaused, Scope: projectScope(p1, ""), Start: at(9), End: ptr(at(12))}},
	})
	f.recordAlive(t, f.ctx, at(41), &reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(3), End: ptr(at(5))})
	s1, s2, s3 := string(p1), string(p2), string(p3)
	want := []string{
		"project-paused " + s1 + "/project/",
		"dispatch-stopped " + s1 + "/project/",
		"dispatch-stopped " + s2 + "/project/",
		"hold " + s1 + "/item/" + string(itemID(1)),
		"hold " + s1 + "/item/" + string(itemID(2)),
		"platform-unreadable " + s1 + "/project/",
		"platform-unreadable " + s2 + "/project/",
		"platform-unreadable " + s3 + "/project/",
		"target-branch-fault " + s1 + "/project/a",
		"target-branch-fault " + s1 + "/project/b",
		"service-not-running service",
	}

	walk := func(t *testing.T, filter map[string]any, limit, total int) []string {
		t.Helper()
		var got []string
		cursor := ""
		for range total + 1 {
			page, err := f.kindList(f.ctx, k, filter, cursor, limit)
			if err != nil {
				t.Fatalf("List(limit %d) after %d items: %v", limit, len(got), err)
			}
			if page.Total != total || len(page.Items) > limit {
				t.Fatalf("List(limit %d) after %d items = %+v, want total %d", limit, len(got), page, total)
			}
			got = append(got, titles(page)...)
			if page.Next == "" {
				return got
			}
			cursor = page.Next
		}
		t.Fatalf("List(limit %d) did not end after %d pages", limit, total+1)
		return nil
	}
	for _, limit := range []int{1, 2, 3, 4, 100} {
		if got := walk(t, nil, limit, len(want)); !slices.Equal(got, want) {
			t.Errorf("walk with limit %d = %q, want %q", limit, got, want)
		}
	}
	if got := walk(t, map[string]any{"kind": "platform-unreadable"}, 1, 3); !slices.Equal(got, want[5:8]) {
		t.Errorf("walk of platform-unreadable = %q, want %q", got, want[5:8])
	}

	for _, cursor := range []string{
		"garbage",
		encodeCursor(anomalyKindName, "1"),
		encodeCursor(waitingUnitKindName, string(itemID(1))),
		encodeCursor(periodKindName, "hold", timeText(at(7))),
		encodeCursor(periodKindName, "hold", "not-a-time", "", "", ""),
	} {
		if page, err := f.kindList(f.ctx, k, nil, cursor, 2); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List with cursor %q = %+v, %v; want ErrInvalidFilter", cursor, page, err)
		}
	}
}

// TestPeriodIDWithSlashScope checks that ids of target-branch periods whose
// names hold "/", ":" or escape sequences are distinct and round-trip through
// Get, and that ids not given by the kind are not found.
func TestPeriodIDWithSlashScope(t *testing.T) {
	f := newFixture(t)
	k := excludedPeriodKind{}
	p1 := projectID(1)
	branches := []string{"feature/a:b", "feature", "feature/a", "feature%2Fa", "feature/a:b:c", "a b+c"}
	var opened []reconcile.Period
	for _, b := range branches {
		opened = append(opened, reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: projectScope(p1, b), Start: at(1)})
	}
	f.saveCheck(t, f.ctx, store.CheckResult{At: at(2), Opened: opened})

	page, err := f.kindList(f.ctx, k, nil, "", 50)
	if err != nil || page.Total != len(branches) {
		t.Fatalf("List = %+v, %v; want %d periods", page, err, len(branches))
	}
	idOf := map[string]string{}
	for _, it := range page.Items {
		rec, err := f.kindGet(f.ctx, k, it.ID)
		if err != nil {
			t.Errorf("Get(%s): %v", it.ID, err)
			continue
		}
		scope, ok := rec["scope"].(*objectEntry)
		if !ok {
			t.Errorf("Get(%s) scope = %#v, want an object", it.ID, rec["scope"])
			continue
		}
		if strings.Contains(it.ID, "/") || strings.Count(it.ID, ":") != 4 {
			t.Errorf("id %q holds a / or more than four separators", it.ID)
		}
		if want := "target-branch-fault " + string(p1) + "/project/" + scope.ID; it.Title != want {
			t.Errorf("title = %q, want %q", it.Title, want)
		}
		idOf[scope.ID] = it.ID
	}
	for _, b := range branches {
		if _, ok := idOf[b]; !ok {
			t.Errorf("no id reads back branch %q; got %v", b, idOf)
		}
	}
	wantID := "target-branch-fault:2027-01-01T05%3A18%3A15.123456789Z:" + string(p1) + ":project:feature%2Fa%3Ab"
	if got := idOf["feature/a:b"]; got != wantID {
		t.Errorf("id of feature/a:b = %q, want %q", got, wantID)
	}

	for _, id := range []string{
		"",
		"target-branch-fault",
		wantID + ":x",
		strings.Replace(wantID, "feature%2Fa%3Ab", "feature%2Fa%3Ac", 1),
		strings.Replace(wantID, "feature%2Fa%3Ab", "feature%zz", 1),
		strings.Replace(wantID, "05%3A18%3A", "05%3A19%3A", 1),
		strings.Replace(wantID, "2027-01-01T05%3A18%3A15.123456789Z", "yesterday", 1),
		"target-branch-fault:2027-01-01T05:18:15.123456789Z:" + string(p1) + ":project:feature/a:b",
	} {
		if rec, err := f.kindGet(f.ctx, k, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q) = %v, %v; want ErrNotFound", id, rec, err)
		}
	}
}

// TestCheckPeriodKindsTenantScoped checks that the check state and the
// periods of one tenant are never listed or got in another.
func TestCheckPeriodKindsTenantScoped(t *testing.T) {
	f := newFixture(t)
	pk, ck := excludedPeriodKind{}, checkKind{}
	f.seedPeriods(t, f.other)
	wantCheck := func(t *testing.T, ctx context.Context, want querykind.Record) {
		t.Helper()
		rec, err := f.kindGet(ctx, ck, "check")
		if err != nil {
			t.Fatalf("Get(check): %v", err)
		}
		wantJSON(t, "Get(check)", rec, want)
	}

	page, err := f.kindList(f.ctx, pk, nil, "", 50)
	if err != nil || page.Total != 0 || len(page.Items) != 0 {
		t.Errorf("periods in tenant-a = %+v, %v; want none", page, err)
	}
	wantCheck(t, f.ctx, querykind.Record{"checked_at": nil, "alive_at": nil, "last_position": 0})
	if page, err2 := f.kindList(f.ctx, ck, nil, "", 50); err2 != nil || len(page.Items) != 1 || page.Items[0].Status != "never_checked" {
		t.Errorf("check list in tenant-a = %+v, %v; want never_checked", page, err2)
	}
	theirs, err := f.kindList(f.other, pk, nil, "", 50)
	if err != nil || theirs.Total != 5 {
		t.Fatalf("periods in tenant-b = %+v, %v; want 5", theirs, err)
	}
	for _, it := range theirs.Items {
		if _, err2 := f.kindGet(f.ctx, pk, it.ID); !errors.Is(err2, querykind.ErrNotFound) {
			t.Errorf("Get(%s) of tenant-b's period in tenant-a: %v, want ErrNotFound", it.ID, err2)
		}
		if _, err2 := f.kindGet(f.other, pk, it.ID); err2 != nil {
			t.Errorf("Get(%s) in tenant-b: %v", it.ID, err2)
		}
	}

	f.saveCheck(t, f.ctx, store.CheckResult{At: at(50), Opened: []reconcile.Period{
		{Kind: reconcile.PeriodProjectPaused, Scope: projectScope(projectID(1), ""), Start: at(45)},
	}})
	ours, err := f.kindList(f.ctx, pk, map[string]any{"project": string(projectID(1))}, "", 50)
	if want := []string{"project-paused " + string(projectID(1)) + "/project/"}; err != nil || !slices.Equal(titles(ours), want) || ours.Total != 1 {
		t.Errorf("periods of project 1 in tenant-a = %+v, %v; want %q", ours, err, want)
	}
	wantCheck(t, f.ctx, querykind.Record{"checked_at": timeText(at(50)), "alive_at": nil, "last_position": 0})
	wantCheck(t, f.other, querykind.Record{"checked_at": timeText(at(40)), "alive_at": timeText(at(41)), "last_position": 0})
}
