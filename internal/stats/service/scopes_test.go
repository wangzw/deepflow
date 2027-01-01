package service_test

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/port/porttest"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

func sorted(runs []ids.RunID) []ids.RunID {
	out := slices.Clone(runs)
	slices.Sort(out)
	return out
}

func categoryAmounts(cs []stats.CategoryUsage) []tally.Amount {
	out := make([]tally.Amount, len(cs))
	for i, c := range cs {
		out[i] = of(c.Usage)
	}
	return out
}

func checkUsage(t *testing.T, what string, got stats.Usage, n, runs int64) {
	t.Helper()
	if of(got) != amt(n) || got.Runs != runs {
		t.Errorf("%s = %+v, want amount %d over %d runs", what, got, n, runs)
	}
}

func checkInProgress(t *testing.T, what string, got *stats.InProgress, runs int, n int64) {
	t.Helper()
	if got == nil || got.Runs != runs || of(got.Provisional) != amt(n) {
		t.Errorf("%s in progress = %+v, want %d runs with provisional amount %d", what, got, runs, n)
	}
}

// TestRangeInstants checks that a date range selects runs from the local
// midnight of its first day to the local midnight after its last, across
// daylight-saving changes, and that runs at both edges land on those days.
func TestRangeInstants(t *testing.T) {
	t.Parallel()
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	db := sqlitetest.Open(t).DB()
	ctx := tenantCtx(t)
	utc := func(s string) time.Time {
		v, perr := time.Parse(time.RFC3339, s)
		if perr != nil {
			t.Fatal(perr)
		}
		return v
	}
	cases := []struct {
		name     string
		from, to stats.Date
		wantFrom string
		wantTo   string
	}{
		{"one day", date(2026, 1, 15), date(2026, 1, 15), "2026-01-14T23:00:00Z", "2026-01-15T23:00:00Z"},
		{"several days", date(2026, 1, 15), date(2026, 1, 18), "2026-01-14T23:00:00Z", "2026-01-18T23:00:00Z"},
		{"spring forward day", date(2026, 3, 29), date(2026, 3, 29), "2026-03-28T23:00:00Z", "2026-03-29T22:00:00Z"},
		{"fall back day", date(2026, 10, 25), date(2026, 10, 25), "2026-10-24T22:00:00Z", "2026-10-25T23:00:00Z"},
		{"across spring forward", date(2026, 3, 28), date(2026, 3, 30), "2026-03-27T23:00:00Z", "2026-03-30T22:00:00Z"},
	}
	for _, c := range cases {
		from, to := utc(c.wantFrom), utc(c.wantTo)
		r := newRigOn(t, time.Date(2026, 12, 1, 12, 0, 0, 0, berlin), db)
		r.AddRun(finished("before", tally.KindAssistant, "", "", from.Add(-time.Nanosecond), 1))
		r.AddRun(finished("first", tally.KindAssistant, "", "", from, 2))
		r.AddRun(finished("last", tally.KindAssistant, "", "", to.Add(-time.Nanosecond), 4))
		r.AddRun(finished("after", tally.KindAssistant, "", "", to, 8))
		res, err := r.svc.Usage(ctx, nil, stats.ServiceScope(), &stats.DateRange{From: c.from, To: c.to})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(r.selects) != 1 {
			t.Fatalf("%s: %d Runs calls, want 1", c.name, len(r.selects))
		}
		sel := r.selects[0]
		if !sel.EndedFrom.Equal(from) || !sel.EndedTo.Equal(to) || sel.Running {
			t.Errorf("%s: select [%v, %v) running %v, want [%v, %v) and no running runs", c.name, sel.EndedFrom, sel.EndedTo, sel.Running, from, to)
		}
		checkUsage(t, c.name+": total", res.Summary.Total, 6, 2)
		days := res.Summary.Days
		if len(days) == 0 || days[0].Date != c.from || days[len(days)-1].Date != c.to {
			t.Errorf("%s: days %v, want the first on %v and the last on %v", c.name, days, c.from, c.to)
		}
	}
}

// TestRunningOnlyWhenRangeIncludesToday checks that running runs and their
// details are read only for no range or a range that includes today.
func TestRunningOnlyWhenRangeIncludesToday(t *testing.T) {
	t.Parallel()
	db := sqlitetest.Open(t).DB()
	ctx := tenantCtx(t)
	todayDate := date(2026, 3, 12)
	cases := []struct {
		name    string
		dates   *stats.DateRange
		running bool
	}{
		{"no range", nil, true},
		{"range ending today", &stats.DateRange{From: date(2026, 3, 11), To: todayDate}, true},
		{"today only", &stats.DateRange{From: todayDate, To: todayDate}, true},
		{"past range", &stats.DateRange{From: date(2026, 3, 10), To: date(2026, 3, 11)}, false},
		{"future range", &stats.DateRange{From: date(2026, 3, 13), To: date(2026, 3, 14)}, false},
	}
	for _, c := range cases {
		r := newRigOn(t, today, db)
		addSmall(r.Fake)
		res, err := r.svc.Usage(ctx, nil, stats.ServiceScope(), c.dates)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(r.selects) != 1 || r.selects[0].Running != c.running {
			t.Errorf("%s: selects %+v, want one with Running %v", c.name, r.selects, c.running)
		}
		if c.running {
			if !reflect.DeepEqual(r.asked, [][]ids.RunID{{"r2"}}) {
				t.Errorf("%s: telemetry asked %v, want once about r2", c.name, r.asked)
			}
			checkInProgress(t, c.name, res.Summary.Excluded.InProgress, 1, 2)
			continue
		}
		if len(r.asked) != 0 {
			t.Errorf("%s: telemetry asked %v, want no call", c.name, r.asked)
		}
		if res.Summary.Excluded.InProgress != nil {
			t.Errorf("%s: in progress %+v, want nil", c.name, res.Summary.Excluded.InProgress)
		}
	}

	r := newRigOn(t, today, db)
	addSmall(r.Fake)
	if _, err := r.svc.Usage(ctx, nil, stats.UnitScope("u1"), &stats.DateRange{From: date(2026, 3, 10), To: date(2026, 3, 11)}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.asked, [][]ids.RunID{{"r1"}}) {
		t.Errorf("unit scope over a past range: telemetry asked %v, want once about the finished r1 only", r.asked)
	}
}

// TestDetailsOnlyWhereNeeded checks that telemetry is asked once about the
// running runs in the service, project and task scopes and about every run in
// the unit scope, never with nobody to ask about, and that only a complete
// detail gives a run its subagent usage.
func TestDetailsOnlyWhereNeeded(t *testing.T) {
	t.Parallel()
	db := sqlitetest.Open(t).DB()
	ctx := tenantCtx(t)
	script := func(f *porttest.Fake) {
		f.AddProject(tally.ProjectFact{ID: "p1", Name: "one"})
		f.AddItem(tally.ItemFact{ID: "t1", Kind: tally.ItemTask, Project: "p1"})
		for _, u := range []ids.ItemID{"u1", "u2", "u3"} {
			f.AddItem(tally.ItemFact{ID: u, Kind: tally.ItemUnit, Project: "p1", Task: "t1"})
		}
		f.AddRun(finished("f1", tally.KindEngineer, "p1", "u1", d1, 10))
		f.AddRun(finished("f2", tally.KindReviewer, "p1", "u1", d1, 20))
		f.AddRun(finished("a1", tally.KindArchitect, "p1", "t1", d1, 40))
		f.AddRun(finished("c1", tally.KindDispatcher, "p1", "", d1, 80))
		f.AddRun(finished("g1", tally.KindAssistant, "", "", d1, 160))
		f.AddRun(live("l1", tally.KindEngineer, "p1", "u1", today.Add(-time.Hour)))
		f.AddRun(live("l2", tally.KindEngineer, "p1", "u2", today.Add(-time.Hour)))
		f.SetDetail("f1", port.RunDetail{Total: amt(10), Subagents: amt(3), Complete: true})
		f.SetDetail("f2", port.RunDetail{Total: amt(20), Subagents: amt(5)})
		f.SetDetail("a1", port.RunDetail{Total: amt(40), Complete: true})
		f.SetDetail("l1", port.RunDetail{Total: amt(7)})
	}
	cases := []struct {
		scope stats.Scope
		asked []ids.RunID
	}{
		{stats.ServiceScope(), []ids.RunID{"l1", "l2"}},
		{stats.ProjectScope("p1"), []ids.RunID{"l1", "l2"}},
		{stats.TaskScope("t1"), []ids.RunID{"l1", "l2"}},
		{stats.UnitScope("u1"), []ids.RunID{"f1", "f2", "l1"}},
		{stats.UnitScope("u2"), []ids.RunID{"l2"}},
		{stats.UnitScope("u3"), nil},
	}
	for _, c := range cases {
		r := newRigOn(t, today, db)
		script(r.Fake)
		res, err := r.svc.Usage(ctx, nil, c.scope, nil)
		if err != nil {
			t.Fatalf("Usage(%v): %v", c.scope, err)
		}
		switch {
		case c.asked == nil && len(r.asked) != 0:
			t.Errorf("%v: telemetry asked %v, want no call", c.scope, r.asked)
		case c.asked != nil && (len(r.asked) != 1 || !slices.Equal(sorted(r.asked[0]), c.asked)):
			t.Errorf("%v: telemetry asked %v, want once about %v", c.scope, r.asked, c.asked)
		}
		if c.scope != stats.UnitScope("u1") {
			continue
		}
		checkInProgress(t, "unit u1", res.Summary.Excluded.InProgress, 1, 7)
		if split := res.Unit.Split; split == nil || split.Complete || of(split.Subagents) != amt(3) || of(split.Main) != amt(27) {
			t.Errorf("unit u1 split = %+v, want subagents 3 from f1 only, main 27, incomplete", split)
		}
	}
}

// TestUnitScope checks the unit-scope result over engineer and reviewer runs,
// with the split complete and incomplete and a run without a detail.
func TestUnitScope(t *testing.T) {
	t.Parallel()
	db := sqlitetest.Open(t).DB()
	ctx := tenantCtx(t)
	base := func(f *porttest.Fake) {
		f.AddProject(tally.ProjectFact{ID: "p1", Name: "one"})
		f.AddItem(tally.ItemFact{ID: "t1", Kind: tally.ItemTask, Project: "p1"})
		f.AddItem(tally.ItemFact{ID: "u1", Kind: tally.ItemUnit, Project: "p1", Task: "t1", Title: "unit", Status: "in review", Rejections: 2})
		e2 := finished("e2", tally.KindEngineer, "p1", "u1", d1, 20)
		e2.WithoutValidResult = true
		f.AddRun(finished("e1", tally.KindEngineer, "p1", "u1", d1, 10))
		f.AddRun(e2)
		f.AddRun(finished("v1", tally.KindReviewer, "p1", "u1", today.Add(-2*time.Hour), 40))
		f.AddRun(live("e4", tally.KindEngineer, "p1", "u1", today.Add(-time.Hour)))
		f.SetDetail("e1", port.RunDetail{Total: amt(10), Subagents: amt(3), Complete: true})
		f.SetDetail("e2", port.RunDetail{Total: amt(20), Subagents: amt(5), Complete: true})
		f.SetDetail("v1", port.RunDetail{Total: amt(40), Subagents: amt(7), Complete: true})
		f.SetDetail("e4", port.RunDetail{Total: amt(2), Subagents: amt(1), Complete: true})
	}
	cases := []struct {
		name         string
		extra        func(f *porttest.Fake)
		total, runs  int64
		impl, review int64
		engineer     int
		main, sub    int64
		complete     bool
	}{
		{"complete", func(*porttest.Fake) {}, 70, 3, 30, 40, 2, 55, 15, true},
		{"incomplete and missing", func(f *porttest.Fake) {
			f.AddRun(finished("e3", tally.KindEngineer, "p1", "u1", d1, 80))
			f.AddRun(finished("v2", tally.KindReviewer, "p1", "u1", d1, 160))
			f.SetDetail("e3", port.RunDetail{Total: amt(80), Subagents: amt(1)})
		}, 310, 5, 110, 200, 3, 295, 15, false},
	}
	for _, c := range cases {
		r := newRigOn(t, today, db)
		base(r.Fake)
		c.extra(r.Fake)
		res, err := r.svc.Usage(ctx, nil, stats.UnitScope("u1"), nil)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		d := res.Unit
		if d == nil || d.ID != "u1" || d.Title != "unit" || d.Status != "in review" || d.Rejections != 2 {
			t.Fatalf("%s: unit detail %+v", c.name, d)
		}
		checkUsage(t, c.name+": total", res.Summary.Total, c.total, c.runs)
		cats := categoryAmounts(res.Summary.Categories)
		if want := []tally.Amount{amt(c.impl), amt(c.review), amt(0), amt(0)}; !slices.Equal(cats, want) {
			t.Errorf("%s: categories %v, want %v", c.name, cats, want)
		}
		if d.EngineerRuns != c.engineer || d.EngineerRunsWithoutResult != 1 {
			t.Errorf("%s: engineer runs %d, without result %d; want %d and 1", c.name, d.EngineerRuns, d.EngineerRunsWithoutResult, c.engineer)
		}
		if s := d.Split; s == nil || of(s.Main) != amt(c.main) || of(s.Subagents) != amt(c.sub) || s.Complete != c.complete {
			t.Errorf("%s: split %+v, want main %d, subagents %d, complete %v", c.name, s, c.main, c.sub, c.complete)
		}
		checkInProgress(t, c.name, res.Summary.Excluded.InProgress, 1, 2)
	}
}

// TestServiceProjectTaskScopes checks the walkthrough of design-stats as facts:
// every row of its table of the current statistics, the global assistant at
// the service level only, today's running run and a range of the first day.
func TestServiceProjectTaskScopes(t *testing.T) {
	t.Parallel()
	r := newRig(t, today)
	at := func(day, hour int) time.Time { return time.Date(2026, 3, day, hour, 0, 0, 0, time.UTC) }
	run := func(id ids.RunID, kind tally.SessionKind, project ids.ProjectID, item ids.ItemID, start, end time.Time, n int64) tally.RunFact {
		f := finished(id, kind, project, item, end, n)
		f.StartedAt = start
		return f
	}
	r.AddProject(tally.ProjectFact{ID: "P", Name: "project"})
	r.AddItem(tally.ItemFact{ID: "T", Kind: tally.ItemTask, Project: "P", Title: "task", Origin: stats.Origin{Kind: stats.OriginRequirement, Requirement: "R"}})
	r.AddItem(tally.ItemFact{ID: "U", Kind: tally.ItemUnit, Project: "P", Task: "T", Title: "unit", Rejections: 1})
	e1 := run("E1", tally.KindEngineer, "P", "U", at(11, 12), at(11, 13), 4)
	e1.WithoutValidResult, e1.Backfilled = true, true
	r.AddRun(run("A1", tally.KindArchitect, "P", "T", at(11, 9), at(11, 10), 1))
	r.AddRun(run("C1", tally.KindDispatcher, "P", "", at(11, 11), at(11, 12), 2))
	r.AddRun(e1)
	r.AddRun(run("E2", tally.KindEngineer, "P", "U", at(11, 22), at(12, 2), 8))
	r.AddRun(run("V1", tally.KindReviewer, "P", "U", at(12, 9), at(12, 10), 16))
	r.AddRun(run("S1", tally.KindAssistant, "P", "", at(12, 11), at(12, 12), 32))
	r.AddRun(run("G1", tally.KindAssistant, "", "", at(12, 12), at(12, 13), 64))
	r.AddRun(live("E3", tally.KindEngineer, "P", "U", at(12, 14)))
	r.SetDetail("E3", port.RunDetail{Total: amt(128)})
	ctx := tenantCtx(t)
	usageOf := func(scope stats.Scope, dates *stats.DateRange) stats.Result {
		t.Helper()
		res, err := r.svc.Usage(ctx, nil, scope, dates)
		if err != nil {
			t.Fatalf("Usage(%v): %v", scope, err)
		}
		return res
	}

	u := usageOf(stats.UnitScope("U"), nil)
	checkUsage(t, "unit U", u.Summary.Total, 4+8+16, 3)
	if u.Unit.EngineerRuns != 2 || u.Unit.EngineerRunsWithoutResult != 1 || u.Unit.Rejections != 1 {
		t.Errorf("unit U detail %+v, want 2 engineer runs, 1 without a result, 1 rejection", u.Unit)
	}
	if ex := u.Summary.Excluded; ex.BackFilled != 1 || ex.WithoutUsage != 0 {
		t.Errorf("unit U excluded %+v, want 1 backfilled and none without usage", ex)
	}

	task := usageOf(stats.TaskScope("T"), nil)
	checkUsage(t, "task T", task.Summary.Total, 1+28, 4)
	if len(task.Task.Units) != 1 || of(task.Task.Units[0].Total) != amt(28) || task.Task.Origin.Requirement != "R" {
		t.Errorf("task T detail %+v, want one unit row of amount 28 and requirement R", task.Task)
	}

	p := usageOf(stats.ProjectScope("P"), nil)
	checkUsage(t, "project P", p.Summary.Total, 29+2+32, 6)
	if got, want := categoryAmounts(p.Summary.Categories), []tally.Amount{amt(4 + 8), amt(16), amt(1), amt(2 + 32)}; !slices.Equal(got, want) {
		t.Errorf("project P categories %v, want %v", got, want)
	}
	wantDays := []struct {
		date stats.Date
		cats []tally.Amount
	}{
		{date(2026, 3, 11), []tally.Amount{amt(4), amt(0), amt(1), amt(2)}},
		{date(2026, 3, 12), []tally.Amount{amt(8), amt(16), amt(0), amt(32)}},
	}
	if len(p.Summary.Days) != len(wantDays) {
		t.Fatalf("project P days %+v, want %d", p.Summary.Days, len(wantDays))
	}
	for i, w := range wantDays {
		if got := p.Summary.Days[i]; got.Date != w.date || !slices.Equal(categoryAmounts(got.Categories), w.cats) {
			t.Errorf("project P day %d = %v %v, want %v %v", i, got.Date, categoryAmounts(got.Categories), w.date, w.cats)
		}
	}
	for _, part := range p.Project.Parts {
		if want := map[stats.Part]int64{stats.PartTasks: 29, stats.PartJudgement: 2, stats.PartAssistant: 32}[part.Part]; of(part.Usage) != amt(want) {
			t.Errorf("project P part %s = %v, want amount %d", part.Part, of(part.Usage), want)
		}
	}

	svc := usageOf(stats.ServiceScope(), nil)
	checkUsage(t, "service", svc.Summary.Total, 63+64, 7)
	if d := svc.Service; len(d.Projects) != 1 || of(d.Projects[0].Total) != amt(63) || of(d.GlobalAssistant) != amt(64) {
		t.Errorf("service detail %+v, want project P at 63 and the global assistant at 64", d)
	}

	for name, res := range map[string]stats.Result{"unit": u, "task": task, "project": p, "service": svc} {
		checkInProgress(t, name, res.Summary.Excluded.InProgress, 1, 128)
	}

	asked := len(r.asked)
	day1 := usageOf(stats.ProjectScope("P"), &stats.DateRange{From: date(2026, 3, 11), To: date(2026, 3, 11)})
	checkUsage(t, "project P on D1", day1.Summary.Total, 1+2+4, 3)
	if day1.Summary.Excluded.InProgress != nil || len(day1.Summary.Days) != 1 {
		t.Errorf("project P on D1: in progress %+v and %d days, want nil and 1", day1.Summary.Excluded.InProgress, len(day1.Summary.Days))
	}
	if len(r.asked) != asked {
		t.Errorf("project P on D1 asked telemetry %v", r.asked[asked:])
	}
}

// batchFixture scripts one project and task with n units, one finished
// engineer run per unit, and n finished reviewer runs and n running engineer
// runs of the first unit.
func batchFixture(f *porttest.Fake, n int) {
	f.AddProject(tally.ProjectFact{ID: "p1", Name: "one"})
	f.AddItem(tally.ItemFact{ID: "t1", Kind: tally.ItemTask, Project: "p1"})
	for i := range n {
		u := ids.ItemID(fmt.Sprintf("u%d", i))
		f.AddItem(tally.ItemFact{ID: u, Kind: tally.ItemUnit, Project: "p1", Task: "t1"})
		f.AddRun(finished(ids.RunID(fmt.Sprintf("e%d", i)), tally.KindEngineer, "p1", u, d1, 1))
		f.AddRun(finished(ids.RunID(fmt.Sprintf("v%d", i)), tally.KindReviewer, "p1", "u0", d1, 1))
		f.AddRun(live(ids.RunID(fmt.Sprintf("l%d", i)), tally.KindEngineer, "p1", "u0", today.Add(-time.Hour)))
	}
}

// TestReadsAreBatched checks that the number of calls per port in every scope
// does not grow with the number of units and runs.
func TestReadsAreBatched(t *testing.T) {
	t.Parallel()
	db := sqlitetest.Open(t).DB()
	ctx := tenantCtx(t)
	counts := func(scope stats.Scope, n int) map[string]int {
		r := newRigOn(t, today, db)
		batchFixture(r.Fake, n)
		if _, err := r.svc.Usage(ctx, nil, scope, nil); err != nil {
			t.Fatalf("Usage(%v) over %d: %v", scope, n, err)
		}
		out := map[string]int{}
		for _, c := range r.Calls() {
			out[c.Method]++
		}
		return out
	}
	for _, scope := range []stats.Scope{stats.ServiceScope(), stats.ProjectScope("p1"), stats.TaskScope("t1"), stats.UnitScope("u0")} {
		small, large := counts(scope, 5), counts(scope, 50)
		if !maps.Equal(small, large) {
			t.Errorf("%s scope: calls %v for 5, %v for 50", scope.Kind, small, large)
		}
	}
}
