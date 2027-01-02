package assembly

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/statstest"
)

func statsUsage(n int64) stats.Usage {
	return stats.Usage{
		Tokens: stats.TokenCounts{Input: n, Output: 2 * n, CacheRead: 3 * n, CacheWrite: 4 * n},
		Cost:   money.MicroUSD(n * 100), Runs: n, Duration: time.Duration(n) * 1500 * time.Millisecond,
	}
}

func statsCategories(n int64) []stats.CategoryUsage {
	var out []stats.CategoryUsage
	for i, c := range stats.Categories() {
		out = append(out, stats.CategoryUsage{Category: c, Usage: statsUsage(n + int64(i)), Share: stats.Share{Tokens: 0.25, Cost: 0.5}})
	}
	return out
}

func statsSummary() stats.Summary {
	return stats.Summary{
		Total:      statsUsage(10),
		Categories: statsCategories(1),
		Days: []stats.DayUsage{
			{Date: stats.Date{Year: 2026, Month: 3, Day: 4}, Categories: statsCategories(2)},
		},
		Excluded: stats.Excluded{
			InProgress:   &stats.InProgress{Runs: 2, Provisional: statsUsage(3)},
			WithoutUsage: 4, BackFilled: 5, NoCost: 6,
		},
	}
}

func wantCategories(n int64) []dashboard.CategoryUsage {
	var out []dashboard.CategoryUsage
	for i, c := range []dashboard.UsageCategory{
		dashboard.CategoryImplementation, dashboard.CategoryReview, dashboard.CategoryArchitect, dashboard.CategoryCoordination,
	} {
		out = append(out, dashboard.CategoryUsage{Category: c, Usage: wantUsage(n + int64(i)), Share: dashboard.Share{Tokens: 0.25, Cost: 0.5}})
	}
	return out
}

func wantUsage(n int64) dashboard.Usage {
	return dashboard.Usage{
		Tokens:       dashboard.TokenCounts{Input: n, Output: 2 * n, CacheRead: 3 * n, CacheWrite: 4 * n},
		CostMicroUSD: money.MicroUSD(n * 100), Runs: n,
		DurationMS: n * 1500,
	}
}

func wantSummary() dashboard.UsageSummary {
	return dashboard.UsageSummary{
		Total:        wantUsage(10),
		Categories:   wantCategories(1),
		PerDay:       []dashboard.DayUsage{{Date: "2026-03-04", Categories: wantCategories(2)}},
		InProgress:   &dashboard.InProgressUsage{Runs: 2, Provisional: wantUsage(3)},
		WithoutUsage: 4, BackFilled: 5,
	}
}

func usageRange() *stats.DateRange {
	return &stats.DateRange{From: stats.Date{Year: 2026, Month: 3, Day: 1}, To: stats.Date{Year: 2026, Month: 3, Day: 7}}
}

func TestStatsUsageService(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	st := &statstest.Fake{}
	st.Set(stats.ServiceScope(), usageRange(), stats.Result{
		Summary: statsSummary(),
		Service: &stats.ServiceDetail{
			Projects:        []stats.ProjectLine{{Project: "pr-1", Name: "alpha", Total: statsUsage(7)}},
			GlobalAssistant: statsUsage(2),
		},
	})

	got, err := newUsageStats(st).Usage(ctx, tx, dashboard.UsageQuery{From: "2026-03-01", To: "2026-03-07"})
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	want := dashboard.UsageFact{
		Summary: wantSummary(),
		Service: &dashboard.ServiceUsage{
			Projects:        []dashboard.ProjectUsageLine{{Project: "pr-1", Name: "alpha", Total: wantUsage(7)}},
			GlobalAssistant: wantUsage(2),
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Usage = %+v, want %+v", got, want)
	}
	if calls := st.Calls(); len(calls) != 1 || calls[0].Tx != tx || calls[0].Scope != stats.ServiceScope() {
		t.Errorf("stats calls = %+v", calls)
	}
}

func TestStatsUsageProject(t *testing.T) {
	ctx := ledgerCtx(t)
	st := &statstest.Fake{}
	st.Set(stats.ProjectScope("pr-1"), usageRange(), stats.Result{
		Summary: stats.Summary{Total: statsUsage(1), Categories: statsCategories(1)},
		Project: &stats.ProjectDetail{
			Parts: []stats.PartUsage{
				{Part: stats.PartTasks, Usage: statsUsage(5), Categories: statsCategories(1)},
				{Part: stats.PartJudgement, Usage: statsUsage(3)},
				{Part: stats.PartAssistant, Usage: statsUsage(1)},
			},
			TasksEnded: 2, UnitsEnded: 3,
			AveragePerEndedUnit: &stats.Average{Tokens: 12.5, Cost: 2499.6},
			Tasks: []stats.TaskDetail{{
				ID: "task-1", Title: "The task", Summary: stats.Summary{Total: statsUsage(9)},
				UnitsTotal: 4, UnitsEnded: 3,
				Units: []stats.UnitLine{{ID: "unit-1", Title: "A unit", Total: statsUsage(6)}},
			}},
		},
	})

	got, err := newUsageStats(st).Usage(ctx, nil, dashboard.UsageQuery{Project: "pr-1", From: "2026-03-01", To: "2026-03-07"})
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if got.Service != nil || got.Project == nil {
		t.Fatalf("Usage = %+v, want the project form", got)
	}
	want := &dashboard.UsageProjectFact{
		Parts: []dashboard.PartUsage{
			{Part: dashboard.PartTasks, Usage: wantUsage(5), Categories: wantCategories(1)},
			{Part: dashboard.PartJudgement, Usage: wantUsage(3), Categories: []dashboard.CategoryUsage{}},
			{Part: dashboard.PartAssistant, Usage: wantUsage(1), Categories: []dashboard.CategoryUsage{}},
		},
		TasksEnded: 2, UnitsEnded: 3,
		AveragePerEndedUnit: &dashboard.AverageUsage{Tokens: 12.5, CostMicroUSD: 2500},
		Tasks: []dashboard.UsageTaskFact{{
			ID: "task-1", Title: "The task", Total: wantUsage(9), UnitsTotal: 4, UnitsEnded: 3,
			Units: []dashboard.UsageUnitFact{{ID: "unit-1", Title: "A unit", Total: wantUsage(6)}},
		}},
	}
	if !reflect.DeepEqual(got.Project, want) {
		t.Errorf("Project = %+v, want %+v", got.Project, want)
	}
	if got.Summary.InProgress != nil || len(got.Summary.PerDay) != 0 {
		t.Errorf("Summary = %+v, want no in-progress and no days", got.Summary)
	}
}

func TestStatsUsageFailures(t *testing.T) {
	ctx := ledgerCtx(t)
	raw := errors.New(rawLedgerFailure)
	svc := stats.Result{Summary: stats.Summary{Categories: statsCategories(1)}, Service: &stats.ServiceDetail{}}
	withCategory := func(c stats.Category) stats.Result {
		return stats.Result{Summary: stats.Summary{Categories: []stats.CategoryUsage{{Category: c}}}, Service: &stats.ServiceDetail{}}
	}
	project := func(d stats.ProjectDetail) stats.Result {
		return stats.Result{Summary: stats.Summary{Categories: statsCategories(1)}, Project: &d}
	}
	for _, tc := range []struct {
		name    string
		project ids.ProjectID
		from    dashboard.Date
		result  stats.Result
		fail    error
		text    string
	}{
		{"lower failure", "", "2026-03-01", svc, raw, "dashboard: stats: read usage"},
		{"bad date", "", "yesterday", svc, nil, "dashboard: stats: read usage"},
		{"unknown category", "", "2026-03-01", withCategory("planning"), nil, "dashboard: stats: map usage category"},
		{"unknown part", "pr-1", "2026-03-01", project(stats.ProjectDetail{Parts: []stats.PartUsage{{Part: "other"}}}), nil, "dashboard: stats: map usage part"},
		{"bad average", "pr-1", "2026-03-01", project(stats.ProjectDetail{AveragePerEndedUnit: &stats.Average{Cost: math.NaN()}}), nil, "dashboard: stats: map average cost"},
		{"detail of the other scope", "pr-1", "2026-03-01", svc, nil, "dashboard: stats: map usage scope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &statstest.Fake{}
			st.Set(stats.ServiceScope(), usageRange(), tc.result)
			if tc.project != "" {
				st.Set(stats.ProjectScope("pr-1"), usageRange(), tc.result)
			}
			st.Fail(tc.fail)
			_, err := newUsageStats(st).Usage(ctx, nil, dashboard.UsageQuery{Project: tc.project, From: tc.from, To: "2026-03-07"})
			wantFailure(t, err, tc.text)
			if tc.fail != nil && !errors.Is(err, tc.fail) {
				t.Errorf("%q does not reach its cause", err)
			}
		})
	}
}

func TestStatsUsageNotFound(t *testing.T) {
	ctx := ledgerCtx(t)
	zeroCategories := func() []dashboard.CategoryUsage {
		out := []dashboard.CategoryUsage{}
		for _, c := range stats.Categories() {
			out = append(out, dashboard.CategoryUsage{Category: usageCategories[c]})
		}
		return out
	}
	summary := dashboard.UsageSummary{Categories: zeroCategories(), PerDay: []dashboard.DayUsage{}}
	parts := []dashboard.PartUsage{}
	for _, p := range []dashboard.UsagePart{dashboard.PartTasks, dashboard.PartJudgement, dashboard.PartAssistant} {
		parts = append(parts, dashboard.PartUsage{Part: p, Categories: zeroCategories()})
	}
	for _, c := range []struct {
		project ids.ProjectID
		want    dashboard.UsageFact
	}{
		{"pr-2", dashboard.UsageFact{Summary: summary, Project: &dashboard.UsageProjectFact{Parts: parts, Tasks: []dashboard.UsageTaskFact{}}}},
		{"", dashboard.UsageFact{Summary: summary, Service: &dashboard.ServiceUsage{Projects: []dashboard.ProjectUsageLine{}}}},
	} {
		got, err := newUsageStats(&statstest.Fake{}).Usage(ctx, nil, dashboard.UsageQuery{Project: c.project, From: "2026-03-01", To: "2026-03-07"})
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("Usage(%q) of what stats does not find = %+v, %v; want the usage at zero %+v", c.project, got, err, c.want)
		}
	}
}

func TestStatsEnumsMapped(t *testing.T) {
	for _, c := range stats.Categories() {
		if _, ok := usageCategories[c]; !ok {
			t.Errorf("stats category %q has no entry", c)
		}
	}
	if len(usageCategories) != len(stats.Categories()) {
		t.Errorf("%d category entries for %d categories", len(usageCategories), len(stats.Categories()))
	}
	for _, p := range []stats.Part{stats.PartTasks, stats.PartJudgement, stats.PartAssistant} {
		if _, ok := usageParts[p]; !ok {
			t.Errorf("stats part %q has no entry", p)
		}
	}
	if len(usageParts) != 3 {
		t.Errorf("%d part entries, want 3", len(usageParts))
	}
}
