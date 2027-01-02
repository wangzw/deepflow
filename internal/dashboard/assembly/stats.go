package assembly

import (
	"context"
	"errors"
	"math"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/stats"
)

var (
	usageCategories = map[stats.Category]dashboard.UsageCategory{
		stats.CategoryImplementation: dashboard.CategoryImplementation,
		stats.CategoryReview:         dashboard.CategoryReview,
		stats.CategoryArchitect:      dashboard.CategoryArchitect,
		stats.CategoryCoordination:   dashboard.CategoryCoordination,
	}
	usageParts = map[stats.Part]dashboard.UsagePart{
		stats.PartTasks:     dashboard.PartTasks,
		stats.PartJudgement: dashboard.PartJudgement,
		stats.PartAssistant: dashboard.PartAssistant,
	}
)

func statsUnmapped(field string) error { return failure("stats", "map "+field, errUnknownValue) }

func tokensOf(t stats.TokenCounts) dashboard.TokenCounts {
	return dashboard.TokenCounts{Input: t.Input, Output: t.Output, CacheRead: t.CacheRead, CacheWrite: t.CacheWrite}
}

func usageOf(u stats.Usage) dashboard.Usage {
	return dashboard.Usage{Tokens: tokensOf(u.Tokens), CostMicroUSD: u.Cost, Runs: u.Runs, DurationMS: u.Duration.Milliseconds()}
}

func categoriesOf(in []stats.CategoryUsage) ([]dashboard.CategoryUsage, error) {
	out := make([]dashboard.CategoryUsage, 0, len(in))
	for _, c := range in {
		category, ok := usageCategories[c.Category]
		if !ok {
			return nil, statsUnmapped("usage category")
		}
		out = append(out, dashboard.CategoryUsage{
			Category: category, Usage: usageOf(c.Usage), Share: dashboard.Share{Tokens: c.Share.Tokens, Cost: c.Share.Cost},
		})
	}
	return out, nil
}

func zeroCategories() []stats.CategoryUsage {
	out := make([]stats.CategoryUsage, 0, len(usageCategories))
	for _, c := range stats.Categories() {
		out = append(out, stats.CategoryUsage{Category: c})
	}
	return out
}

func summaryOf(s stats.Summary) (dashboard.UsageSummary, error) {
	categories, err := categoriesOf(s.Categories)
	if err != nil {
		return dashboard.UsageSummary{}, err
	}
	out := dashboard.UsageSummary{
		Total: usageOf(s.Total), Categories: categories, PerDay: make([]dashboard.DayUsage, 0, len(s.Days)),
		WithoutUsage: s.Excluded.WithoutUsage, BackFilled: s.Excluded.BackFilled,
	}
	for _, d := range s.Days {
		dayCategories, err := categoriesOf(d.Categories)
		if err != nil {
			return dashboard.UsageSummary{}, err
		}
		out.PerDay = append(out.PerDay, dashboard.DayUsage{Date: dashboard.Date(d.Date.String()), Categories: dayCategories})
	}
	if p := s.Excluded.InProgress; p != nil {
		out.InProgress = &dashboard.InProgressUsage{Runs: p.Runs, Provisional: usageOf(p.Provisional)}
	}
	return out, nil
}

func projectOf(p stats.ProjectDetail) (*dashboard.UsageProjectFact, error) {
	out := &dashboard.UsageProjectFact{
		Parts: make([]dashboard.PartUsage, 0, len(p.Parts)), TasksEnded: p.TasksEnded, UnitsEnded: p.UnitsEnded,
		Tasks: make([]dashboard.UsageTaskFact, 0, len(p.Tasks)),
	}
	for _, part := range p.Parts {
		name, ok := usageParts[part.Part]
		if !ok {
			return nil, statsUnmapped("usage part")
		}
		categories, err := categoriesOf(part.Categories)
		if err != nil {
			return nil, err
		}
		out.Parts = append(out.Parts, dashboard.PartUsage{Part: name, Usage: usageOf(part.Usage), Categories: categories})
	}
	if a := p.AveragePerEndedUnit; a != nil {
		if math.IsNaN(a.Cost) || math.IsInf(a.Cost, 0) || math.Abs(a.Cost) >= math.MaxInt64 {
			return nil, statsUnmapped("average cost")
		}
		out.AveragePerEndedUnit = &dashboard.AverageUsage{Tokens: a.Tokens, CostMicroUSD: money.MicroUSD(math.Round(a.Cost))}
	}
	for _, t := range p.Tasks {
		task := dashboard.UsageTaskFact{
			ID: t.ID, Title: t.Title, Total: usageOf(t.Summary.Total), UnitsTotal: t.UnitsTotal, UnitsEnded: t.UnitsEnded,
			Units: make([]dashboard.UsageUnitFact, 0, len(t.Units)),
		}
		for _, u := range t.Units {
			task.Units = append(task.Units, dashboard.UsageUnitFact{ID: u.ID, Title: u.Title, Total: usageOf(u.Total)})
		}
		out.Tasks = append(out.Tasks, task)
	}
	return out, nil
}

type usageStats struct{ stats stats.Service }

func newUsageStats(s stats.Service) dashboard.UsageStats { return usageStats{stats: s} }

// Usage asks stats for the service or, with a project, the project, over the
// days of q, and gives back what stats answers. A scope stats does not find
// has no usage, as UnitsAgent takes it: the four categories, and for a project
// the three parts, at zero.
func (a usageStats) Usage(ctx context.Context, tx *gorm.DB, q dashboard.UsageQuery) (dashboard.UsageFact, error) {
	from, err := stats.ParseDate(string(q.From))
	if err != nil {
		return dashboard.UsageFact{}, failure("stats", "read usage", err)
	}
	to, err := stats.ParseDate(string(q.To))
	if err != nil {
		return dashboard.UsageFact{}, failure("stats", "read usage", err)
	}
	scope := stats.ServiceScope()
	if q.Project != "" {
		scope = stats.ProjectScope(q.Project)
	}
	res, err := a.stats.Usage(ctx, tx, scope, &stats.DateRange{From: from, To: to})
	switch {
	case errors.Is(err, stats.ErrNotFound) && q.Project == "":
		res = stats.Result{Summary: stats.Summary{Categories: zeroCategories()}, Service: &stats.ServiceDetail{}}
	case errors.Is(err, stats.ErrNotFound):
		parts := make([]stats.PartUsage, 0, len(usageParts))
		for _, p := range []stats.Part{stats.PartTasks, stats.PartJudgement, stats.PartAssistant} {
			parts = append(parts, stats.PartUsage{Part: p, Categories: zeroCategories()})
		}
		res = stats.Result{Summary: stats.Summary{Categories: zeroCategories()}, Project: &stats.ProjectDetail{Parts: parts}}
	case err != nil:
		return dashboard.UsageFact{}, failure("stats", "read usage", err)
	}
	summary, err := summaryOf(res.Summary)
	if err != nil {
		return dashboard.UsageFact{}, err
	}
	fact := dashboard.UsageFact{Summary: summary}
	switch {
	case q.Project == "" && res.Service != nil:
		service := &dashboard.ServiceUsage{
			Projects:        make([]dashboard.ProjectUsageLine, 0, len(res.Service.Projects)),
			GlobalAssistant: usageOf(res.Service.GlobalAssistant),
		}
		for _, p := range res.Service.Projects {
			service.Projects = append(service.Projects, dashboard.ProjectUsageLine{Project: p.Project, Name: p.Name, Total: usageOf(p.Total)})
		}
		fact.Service = service
	case q.Project != "" && res.Project != nil:
		fact.Project, err = projectOf(*res.Project)
		if err != nil {
			return dashboard.UsageFact{}, err
		}
	default:
		return dashboard.UsageFact{}, statsUnmapped("usage scope")
	}
	return fact, nil
}
