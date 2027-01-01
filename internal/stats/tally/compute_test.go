package tally

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
)

func march(d int) stats.Date { return stats.Date{Year: 2026, Month: time.March, Day: d} }

func rng(from, to int) *stats.DateRange { return &stats.DateRange{From: march(from), To: march(to)} }

func at(d, h int) time.Time { return localTime(time.March, d, h) }

func use(n, runs int64, hours int) stats.Usage {
	return stats.Usage{Tokens: amt(n).Tokens, Cost: amt(n).Cost, Runs: runs, Duration: time.Duration(hours) * time.Hour}
}

func fact(id ids.RunID, kind SessionKind, item ids.ItemID, start, end time.Time, a *Amount) RunFact {
	return RunFact{ID: id, Kind: kind, Project: "P", Item: item, StartedAt: start, EndedAt: end, Usage: a}
}

// walkthroughFacts holds design-stats' walkthrough after its last row. D1 is
// March 1, D2 is March 2 and today; a1..x3 are amt(1), amt(2), amt(5), amt(6),
// amt(7), amt(8), amt(9) and amt(3).
func walkthroughFacts(scope stats.Scope, dates *stats.DateRange) Input {
	e1 := fact("E1", KindEngineer, "U", at(1, 10), at(1, 11), amt(5))
	e1.WithoutValidResult, e1.Backfilled = true, true
	g1 := fact("G1", KindAssistant, "", at(2, 10), at(2, 11), amt(9))
	g1.Project = ""
	e3 := fact("E3", KindEngineer, "U", at(2, 11), time.Time{}, nil)
	e3.Provisional = amt(3)
	return Input{
		Scope: scope, Dates: dates, Now: at(2, 12), Location: testLoc,
		Projects: []ProjectFact{{ID: "P", Name: "project P"}},
		Items: []ItemFact{
			{
				ID: "T", Kind: ItemTask, Project: "P", Title: "task T", Status: "open",
				Origin: stats.Origin{Kind: stats.OriginRequirement, Requirement: "REQ-1"},
			},
			{ID: "U", Kind: ItemUnit, Project: "P", Task: "T", Title: "unit U", Status: "in review", Rejections: 1},
		},
		Runs: []RunFact{
			fact("A1", KindArchitect, "T", at(1, 8), at(1, 9), amt(1)),
			fact("C1", KindDispatcher, "", at(1, 9), at(1, 10), amt(2)),
			e1,
			fact("E2", KindEngineer, "U", at(1, 23), at(2, 1), amt(6)),
			fact("V1", KindReviewer, "U", at(2, 8), at(2, 9), amt(7)),
			fact("S1", KindAssistant, "", at(2, 9), at(2, 10), amt(8)),
			g1,
			e3,
		},
	}
}

func runByID(in *Input, id ids.RunID) *RunFact {
	for i := range in.Runs {
		if in.Runs[i].ID == id {
			return &in.Runs[i]
		}
	}
	panic("no run " + string(id))
}

func itemByID(in *Input, id ids.ItemID) *ItemFact {
	for i := range in.Items {
		if in.Items[i].ID == id {
			return &in.Items[i]
		}
	}
	panic("no item " + string(id))
}

func mustCompute(t *testing.T, in Input) stats.Result {
	t.Helper()
	res, err := Compute(in)
	if err != nil {
		t.Fatalf("Compute(%+v): %v", in.Scope, err)
	}
	return res
}

func usages(cs []stats.CategoryUsage) [numCategories]stats.Usage {
	var out [numCategories]stats.Usage
	for i, c := range cs {
		out[i] = c.Usage
	}
	return out
}

// TestAggregateScopes checks each row of design-stats' walkthrough table at
// the four scopes, the same facts with a range of D1 only, and that Compute
// leaves its input as it was.
func TestAggregateScopes(t *testing.T) {
	scopes := []stats.Scope{stats.UnitScope("U"), stats.TaskScope("T"), stats.ProjectScope("P"), stats.ServiceScope()}
	t.Run("walkthrough", func(t *testing.T) {
		inProgress := &stats.InProgress{Runs: 1, Provisional: stats.Usage{Tokens: amt(3).Tokens, Cost: amt(3).Cost}}
		totals := []stats.Usage{use(5+6+7, 3, 4), use(1+5+6+7, 4, 5), use(1+2+5+6+7+8, 6, 7), use(1+2+5+6+7+8+9, 7, 8)}
		res := make([]stats.Result, len(scopes))
		for i, s := range scopes {
			res[i] = mustCompute(t, walkthroughFacts(s, nil))
			if res[i].Summary.Total != totals[i] {
				t.Errorf("%s total = %+v, want %+v", s.Kind, res[i].Summary.Total, totals[i])
			}
			if want := (stats.Excluded{InProgress: inProgress, BackFilled: 1}); !reflect.DeepEqual(res[i].Summary.Excluded, want) {
				t.Errorf("%s excluded = %+v, want %+v", s.Kind, res[i].Summary.Excluded, want)
			}
			if res[i].Scope != s || res[i].Dates != nil {
				t.Errorf("%s echoes %+v %v", s.Kind, res[i].Scope, res[i].Dates)
			}
		}
		if u := res[0].Unit; u == nil || u.EngineerRuns != 2 || u.EngineerRunsWithoutResult != 1 || u.Rejections != 1 {
			t.Errorf("unit detail = %+v", u)
		}
		if task := res[1].Task; task == nil || len(task.Units) != 1 || task.Units[0].Total != totals[0] {
			t.Errorf("task detail = %+v", task)
		}
		project := res[2].Summary
		if got, want := usages(project.Categories), [4]stats.Usage{use(5+6, 2, 3), use(7, 1, 1), use(1, 1, 1), use(2+8, 2, 2)}; got != want {
			t.Errorf("project categories = %+v, want %+v", got, want)
		}
		wantDays := []stats.Date{march(1), march(2)}
		wantByDay := [][4]stats.Usage{
			{use(5, 1, 1), {}, use(1, 1, 1), use(2, 1, 1)},
			{use(6, 1, 2), use(7, 1, 1), {}, use(8, 1, 1)},
		}
		if len(project.Days) != len(wantDays) {
			t.Fatalf("project days = %+v", project.Days)
		}
		for i, d := range project.Days {
			if d.Date != wantDays[i] || usages(d.Categories) != wantByDay[i] {
				t.Errorf("project day %d = %+v, want %v %+v", i, d, wantDays[i], wantByDay[i])
			}
		}
		service := res[3].Service
		wantLines := []stats.ProjectLine{{Project: "P", Name: "project P", Total: totals[2]}}
		if service == nil || !reflect.DeepEqual(service.Projects, wantLines) || service.GlobalAssistant != use(9, 1, 1) {
			t.Errorf("service detail = %+v", service)
		}
	})
	t.Run("first_day_only", func(t *testing.T) {
		totals := []stats.Usage{use(5, 1, 1), use(1+5, 2, 2), use(1+2+5, 3, 3), use(1+2+5, 3, 3)}
		for i, s := range scopes {
			res := mustCompute(t, walkthroughFacts(s, rng(1, 1)))
			if res.Summary.Total != totals[i] {
				t.Errorf("%s total = %+v, want %+v", s.Kind, res.Summary.Total, totals[i])
			}
			if want := (stats.Excluded{BackFilled: 1}); !reflect.DeepEqual(res.Summary.Excluded, want) {
				t.Errorf("%s excluded = %+v, want %+v", s.Kind, res.Summary.Excluded, want)
			}
			if res.Dates == nil || *res.Dates != *rng(1, 1) {
				t.Errorf("%s dates = %v", s.Kind, res.Dates)
			}
			if u := res.Unit; u != nil && (u.EngineerRuns != 1 || u.EngineerRunsWithoutResult != 1) {
				t.Errorf("unit detail = %+v", u)
			}
		}
	})
	t.Run("input_unchanged", func(t *testing.T) {
		in := walkthroughFacts(stats.ServiceScope(), nil)
		in.Projects = append(in.Projects, ProjectFact{ID: "A", Name: "project A"})
		in.Items = append(in.Items, ItemFact{ID: "U0", Kind: ItemUnit, Project: "P", Task: "T"})
		slices.Reverse(in.Items)
		slices.Reverse(in.Runs)
		want := Input{Projects: slices.Clone(in.Projects), Items: slices.Clone(in.Items), Runs: slices.Clone(in.Runs)}
		for _, s := range scopes {
			in.Scope = s
			mustCompute(t, in)
			if !reflect.DeepEqual(in.Projects, want.Projects) || !reflect.DeepEqual(in.Items, want.Items) || !reflect.DeepEqual(in.Runs, want.Runs) {
				t.Fatalf("%s changed the input", s.Kind)
			}
		}
	})
}

// projectFacts adds to the walkthrough task T2 ended on D1 with unit U2 ended
// on D1, task T3 not ended with unit U5 ended on D2, and task T4 not ended
// with a running architect run.
func projectFacts(dates *stats.DateRange) Input {
	in := walkthroughFacts(stats.ProjectScope("P"), dates)
	a4 := fact("A4", KindArchitect, "T4", at(2, 11), time.Time{}, nil)
	a4.Provisional = amt(4)
	in.Runs = append(in.Runs, a4)
	in.Items = append(in.Items,
		ItemFact{ID: "T4", Kind: ItemTask, Project: "P", Title: "task T4"},
		ItemFact{ID: "U5", Kind: ItemUnit, Project: "P", Task: "T3", EndedAt: at(2, 13)},
		ItemFact{ID: "T3", Kind: ItemTask, Project: "P", Title: "task T3"},
		ItemFact{ID: "U2", Kind: ItemUnit, Project: "P", Task: "T2", EndedAt: at(1, 14)},
		ItemFact{ID: "T2", Kind: ItemTask, Project: "P", Title: "task T2", EndedAt: at(1, 15)},
	)
	return in
}

// TestProjectDetail checks a project's parts, ended counts, average per ended
// unit, which tasks it lists with and without a range, and that each listed
// task equals its task-scope result.
func TestProjectDetail(t *testing.T) {
	t.Run("parts", func(t *testing.T) {
		res := mustCompute(t, projectFacts(nil))
		total := res.Summary.Total
		want := []stats.PartUsage{
			{Part: stats.PartTasks, Usage: use(1+5+6+7, 4, 5), Categories: catUsage([4]stats.Usage{use(11, 2, 3), use(7, 1, 1), use(1, 1, 1), {}}, total)},
			{Part: stats.PartJudgement, Usage: use(2, 1, 1), Categories: catUsage([4]stats.Usage{3: use(2, 1, 1)}, total)},
			{Part: stats.PartAssistant, Usage: use(8, 1, 1), Categories: catUsage([4]stats.Usage{3: use(8, 1, 1)}, total)},
		}
		if !reflect.DeepEqual(res.Project.Parts, want) {
			t.Errorf("parts:\n got %+v\nwant %+v", res.Project.Parts, want)
		}
		if got := res.Project.Parts[0].Categories[0].Share.Tokens; math.Abs(got-22.0/58.0) > 1e-12 {
			t.Errorf("share of the project total = %v", got)
		}
	})
	t.Run("ended_and_average", func(t *testing.T) {
		for _, c := range []struct {
			name         string
			dates        *stats.DateRange
			tasks, units int
			average      *stats.Average
		}{
			{"no_range", nil, 1, 2, &stats.Average{Tokens: 58.0 / 2, Cost: 290.0 / 2}},
			{"first_day", rng(1, 1), 1, 1, &stats.Average{Tokens: 16, Cost: 80}},
			{"second_day", rng(2, 2), 0, 1, &stats.Average{Tokens: 2 * (6 + 7 + 8), Cost: 10 * (6 + 7 + 8)}},
			{"no_unit_ended", rng(3, 3), 0, 0, nil},
		} {
			t.Run(c.name, func(t *testing.T) {
				d := mustCompute(t, projectFacts(c.dates)).Project
				if d.TasksEnded != c.tasks || d.UnitsEnded != c.units || !reflect.DeepEqual(d.AveragePerEndedUnit, c.average) {
					t.Errorf("got %d %d %+v, want %d %d %+v", d.TasksEnded, d.UnitsEnded, d.AveragePerEndedUnit, c.tasks, c.units, c.average)
				}
			})
		}
	})
	t.Run("tasks_listed", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			dates *stats.DateRange
			want  []ids.ItemID
		}{
			{"no_range", nil, []ids.ItemID{"T", "T2", "T3", "T4"}},
			{"first_day", rng(1, 1), []ids.ItemID{"T", "T2"}},
			{"second_day", rng(2, 2), []ids.ItemID{"T", "T4"}},
			{"nothing_in_range", rng(3, 3), nil},
		} {
			t.Run(c.name, func(t *testing.T) {
				res := mustCompute(t, projectFacts(c.dates))
				var got []ids.ItemID
				for _, td := range res.Project.Tasks {
					got = append(got, td.ID)
					in := projectFacts(c.dates)
					in.Scope = stats.TaskScope(td.ID)
					if want := mustCompute(t, in).Task; !reflect.DeepEqual(td, *want) {
						t.Errorf("task %s:\n got %+v\nwant %+v", td.ID, td, *want)
					}
				}
				if !slices.Equal(got, c.want) {
					t.Errorf("tasks = %v, want %v", got, c.want)
				}
			})
		}
	})
	t.Run("order_of_facts", func(t *testing.T) {
		in := projectFacts(nil)
		want := mustCompute(t, in)
		slices.Reverse(in.Items)
		slices.Reverse(in.Runs)
		if got := mustCompute(t, in); !reflect.DeepEqual(got, want) {
			t.Errorf("reversed facts:\n got %+v\nwant %+v", got, want)
		}
	})
}

// TestTaskDetail checks a task's unit rows, its unit counts, which ignore the
// range, and its origin from a requirement and from a report.
func TestTaskDetail(t *testing.T) {
	facts := func(dates *stats.DateRange) Input {
		in := walkthroughFacts(stats.TaskScope("T"), dates)
		in.Items = append(in.Items,
			ItemFact{ID: "U3", Kind: ItemUnit, Project: "P", Task: "T", Title: "unit U3", Status: "done", EndedAt: localTime(time.February, 20, 9)},
			ItemFact{ID: "U2", Kind: ItemUnit, Project: "P", Task: "T", Title: "unit U2", Status: "new", Rejections: 2},
			ItemFact{ID: "T9", Kind: ItemTask, Project: "P", Title: "task T9", Origin: stats.Origin{Kind: stats.OriginReport, Report: "RPT-1"}},
		)
		return in
	}
	for _, c := range []struct {
		name  string
		dates *stats.DateRange
		u     stats.Usage
	}{
		{"no_range", nil, use(5+6+7, 3, 4)},
		{"first_day", rng(1, 1), use(5, 1, 1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := mustCompute(t, facts(c.dates)).Task
			want := []stats.UnitLine{
				{ID: "U", Title: "unit U", Status: "in review", Total: c.u, Rejections: 1},
				{ID: "U2", Title: "unit U2", Status: "new", Rejections: 2},
				{ID: "U3", Title: "unit U3", Status: "done"},
			}
			if !reflect.DeepEqual(d.Units, want) || d.UnitsTotal != 3 || d.UnitsEnded != 1 {
				t.Errorf("units = %+v, total %d, ended %d", d.Units, d.UnitsTotal, d.UnitsEnded)
			}
			wantOrigin := stats.Origin{Kind: stats.OriginRequirement, Requirement: "REQ-1"}
			if d.ID != "T" || d.Title != "task T" || d.Status != "open" || d.Origin != wantOrigin {
				t.Errorf("task = %+v", d)
			}
		})
	}
	t.Run("report_origin", func(t *testing.T) {
		in := facts(nil)
		in.Scope = stats.TaskScope("T9")
		d := mustCompute(t, in).Task
		if d.Origin != (stats.Origin{Kind: stats.OriginReport, Report: "RPT-1"}) || d.Units != nil || d.UnitsTotal != 0 || !d.Summary.Total.IsZero() {
			t.Errorf("task = %+v", d)
		}
	})
}

// TestUnitDetail checks a unit's engineer run counts and how the main-session
// and subagent split treats complete, missing and excessive detail, runs
// without usage and reviewer runs.
func TestUnitDetail(t *testing.T) {
	subs := func(n int64) stats.Usage { return stats.Usage{Tokens: amt(n).Tokens, Cost: amt(n).Cost} }
	facts := func(edit func(in *Input)) Input {
		in := walkthroughFacts(stats.UnitScope("U"), nil)
		runByID(&in, "E1").Subagents = amt(2)
		runByID(&in, "E2").Subagents = amt(3)
		runByID(&in, "V1").Subagents = amt(1)
		if edit != nil {
			edit(&in)
		}
		return in
	}
	t.Run("engineer_runs", func(t *testing.T) {
		in := facts(func(in *Input) {
			e5 := fact("E5", KindEngineer, "U", at(2, 3), at(2, 4), nil)
			e5.NotStarted = true
			in.Runs = append(in.Runs, e5)
		})
		d := mustCompute(t, in).Unit
		if d.ID != "U" || d.Title != "unit U" || d.Status != "in review" || d.Rejections != 1 || d.EngineerRuns != 2 || d.EngineerRunsWithoutResult != 1 {
			t.Errorf("unit = %+v", d)
		}
		in.Dates = rng(2, 2)
		if d := mustCompute(t, in).Unit; d.EngineerRuns != 1 || d.EngineerRunsWithoutResult != 0 || d.Rejections != 1 {
			t.Errorf("second day unit = %+v", d)
		}
	})
	for _, c := range []struct {
		name string
		edit func(in *Input)
		want *stats.Split
	}{
		{"complete", nil, &stats.Split{Main: use(18-6, 3, 4), Subagents: subs(6), Complete: true}},
		{
			"run_without_detail",
			func(in *Input) { runByID(in, "E2").Subagents = nil },
			&stats.Split{Main: use(18-3, 3, 4), Subagents: subs(3)},
		},
		{
			"reviewer_without_detail",
			func(in *Input) { runByID(in, "V1").Subagents = nil },
			&stats.Split{Main: use(18-5, 3, 4), Subagents: subs(5)},
		},
		{
			"subagents_above_tokens",
			func(in *Input) { a := *amt(3); a.Tokens.CacheRead = 1; runByID(in, "E2").Subagents = &a },
			&stats.Split{Main: use(18-3, 3, 4), Subagents: subs(3)},
		},
		{
			"subagents_above_cost",
			func(in *Input) { a := *amt(3); a.Cost = amt(6).Cost + 1; runByID(in, "E2").Subagents = &a },
			&stats.Split{Main: use(18-3, 3, 4), Subagents: subs(3)},
		},
		{
			"engineer_run_without_usage",
			func(in *Input) { in.Runs = append(in.Runs, fact("E4", KindEngineer, "U", at(1, 12), at(1, 13), nil)) },
			&stats.Split{Main: use(18-6, 4, 5), Subagents: subs(6), Complete: true},
		},
		{
			"reviewer_only",
			func(in *Input) { in.Runs = []RunFact{*runByID(in, "V1")} },
			&stats.Split{Main: use(7-1, 1, 1), Subagents: subs(1), Complete: true},
		},
		{"running_only", func(in *Input) { in.Runs = []RunFact{*runByID(in, "E3")} }, nil},
		{"no_runs", func(in *Input) { in.Runs = nil }, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := mustCompute(t, facts(c.edit))
			d := res.Unit
			if !reflect.DeepEqual(d.Split, c.want) {
				t.Fatalf("split = %+v, want %+v", d.Split, c.want)
			}
			if d.Split == nil {
				if !res.Summary.Total.IsZero() {
					t.Errorf("no split with total %+v", res.Summary.Total)
				}
				return
			}
			sum, err := d.Split.Main.Add(d.Split.Subagents)
			if err != nil {
				t.Fatal(err)
			}
			cats := usages(res.Summary.Categories)
			work, err := cats[0].Add(cats[1])
			if err != nil {
				t.Fatal(err)
			}
			if sum != work || sum != res.Summary.Total {
				t.Errorf("main + subagents = %+v, implementation + review = %+v, total = %+v", sum, work, res.Summary.Total)
			}
		})
	}
}

// TestComputeErrors checks that invalid arguments, missing scope objects,
// contradicting facts and cost overflow give their errors and no result, and
// that a unit without runs gives an all-zero result.
func TestComputeErrors(t *testing.T) {
	check := func(t *testing.T, in Input, target error) {
		t.Helper()
		res, err := Compute(in)
		if !errors.Is(err, target) {
			t.Errorf("err = %v, want %v", err, target)
		}
		if !reflect.DeepEqual(res, stats.Result{}) {
			t.Errorf("result with error: %+v", res)
		}
	}
	t.Run("invalid", func(t *testing.T) {
		for name, edit := range map[string]func(*Input){
			"unknown_scope_kind": func(in *Input) { in.Scope = stats.Scope{Kind: "bogus"} },
			"project_without_id": func(in *Input) { in.Scope = stats.ProjectScope("") },
			"task_with_project":  func(in *Input) { in.Scope = stats.Scope{Kind: stats.ScopeTask, Item: "T", Project: "P"} },
			"range_reversed":     func(in *Input) { in.Dates = rng(2, 1) },
			"range_not_a_date": func(in *Input) {
				in.Dates = &stats.DateRange{From: march(1), To: stats.Date{Year: 2026, Month: time.February, Day: 30}}
			},
			"location_nil": func(in *Input) { in.Location = nil },
		} {
			t.Run(name, func(t *testing.T) {
				in := walkthroughFacts(stats.UnitScope("U"), nil)
				edit(&in)
				check(t, in, stats.ErrInvalid)
			})
		}
	})
	t.Run("not_found", func(t *testing.T) {
		for name, scope := range map[string]stats.Scope{
			"project":        stats.ProjectScope("Q"),
			"task":           stats.TaskScope("TX"),
			"unit":           stats.UnitScope("UX"),
			"task_is_a_unit": stats.TaskScope("U"),
			"unit_is_a_task": stats.UnitScope("T"),
		} {
			t.Run(name, func(t *testing.T) {
				check(t, walkthroughFacts(scope, nil), stats.ErrNotFound)
			})
		}
	})
	t.Run("inconsistent", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			scope stats.Scope
			edit  func(in *Input)
		}{
			{"run_project_missing", stats.ServiceScope(), func(in *Input) { runByID(in, "C1").Project = "Q" }},
			{"run_project_empty", stats.ServiceScope(), func(in *Input) { runByID(in, "C1").Project = "" }},
			{"run_item_missing", stats.ProjectScope("P"), func(in *Input) { runByID(in, "E2").Item = "UX" }},
			{"run_item_empty", stats.ProjectScope("P"), func(in *Input) { runByID(in, "A1").Item = "" }},
			{"run_item_other_project", stats.UnitScope("U"), func(in *Input) { runByID(in, "E2").Project = "Q" }},
			{"engineer_names_task_in_task", stats.TaskScope("T"), func(in *Input) { runByID(in, "E2").Item = "T" }},
			{"engineer_names_task_in_project", stats.ProjectScope("P"), func(in *Input) { runByID(in, "E2").Item = "T" }},
			{"reviewer_names_task", stats.TaskScope("T"), func(in *Input) { runByID(in, "V1").Item = "T" }},
			{"architect_names_unit", stats.UnitScope("U"), func(in *Input) { runByID(in, "A1").Item = "U" }},
			{"dispatcher_names_task", stats.TaskScope("T"), func(in *Input) { runByID(in, "C1").Item = "T" }},
			{"unit_task_missing", stats.ProjectScope("P"), func(in *Input) { itemByID(in, "U").Task = "TX" }},
			{"unit_in_other_project", stats.TaskScope("T"), func(in *Input) { itemByID(in, "U").Project = "Q" }},
			{"unknown_kind", stats.ProjectScope("P"), func(in *Input) { runByID(in, "C1").Kind = "bogus" }},
			{"unknown_kind_with_item", stats.TaskScope("T"), func(in *Input) { runByID(in, "A1").Kind = "bogus" }},
		} {
			t.Run(c.name, func(t *testing.T) {
				in := walkthroughFacts(c.scope, nil)
				c.edit(&in)
				check(t, in, ErrInconsistent)
			})
		}
	})
	t.Run("overflow", func(t *testing.T) {
		in := walkthroughFacts(stats.UnitScope("U"), nil)
		runByID(&in, "E2").Usage = &Amount{Cost: math.MaxInt64 - 1}
		runByID(&in, "V1").Usage = &Amount{Cost: math.MaxInt64 - 1}
		check(t, in, money.ErrOverflow)
	})
	t.Run("unit_without_runs", func(t *testing.T) {
		in := walkthroughFacts(stats.UnitScope("U7"), nil)
		in.Items = append(in.Items, ItemFact{ID: "U7", Kind: ItemUnit, Project: "P", Task: "T", Title: "unit U7", Status: "new"})
		zero := stats.Summary{Categories: catUsage([4]stats.Usage{}, stats.Usage{}), Excluded: stats.Excluded{InProgress: &stats.InProgress{}}}
		want := stats.Result{
			Scope:   stats.UnitScope("U7"),
			Summary: zero,
			Unit:    &stats.UnitDetail{ID: "U7", Title: "unit U7", Status: "new", Summary: zero},
		}
		if got := mustCompute(t, in); !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v\nwant %+v", got, want)
		}
	})
}
