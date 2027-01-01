package usagekind

import (
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/stats"
)

type obj = map[string]any

func record(id string, res stats.Result) querykind.Record {
	rec := querykind.Record{
		"scope":      string(res.Scope.Kind),
		"id":         id,
		"from":       nil,
		"to":         nil,
		"total":      usage(res.Summary.Total),
		"categories": categories(res.Summary.Categories),
		"days":       days(res.Summary.Days),
		"excluded":   excluded(res.Summary.Excluded),
		"detail":     detail(res),
	}
	if res.Dates != nil {
		rec["from"] = res.Dates.From.String()
		rec["to"] = res.Dates.To.String()
	}
	return rec
}

func usage(u stats.Usage) obj {
	return obj{
		"input":          u.Tokens.Input,
		"output":         u.Tokens.Output,
		"cache_read":     u.Tokens.CacheRead,
		"cache_write":    u.Tokens.CacheWrite,
		"cost_micro_usd": int64(u.Cost),
		"runs":           u.Runs,
		"duration_ns":    int64(u.Duration),
	}
}

func categories(cs []stats.CategoryUsage) []any {
	out := make([]any, 0, len(cs))
	for _, c := range cs {
		out = append(out, obj{
			"category":    string(c.Category),
			"usage":       usage(c.Usage),
			"share_token": c.Share.Tokens,
			"share_cost":  c.Share.Cost,
		})
	}
	return out
}

func days(ds []stats.DayUsage) []any {
	out := make([]any, 0, len(ds))
	for _, d := range ds {
		out = append(out, obj{"date": d.Date.String(), "categories": categories(d.Categories)})
	}
	return out
}

func excluded(e stats.Excluded) obj {
	var running any
	if e.InProgress != nil {
		running = obj{"runs": e.InProgress.Runs, "provisional": usage(e.InProgress.Provisional)}
	}
	return obj{
		"in_progress":   running,
		"without_usage": e.WithoutUsage,
		"back_filled":   e.BackFilled,
		"no_cost":       e.NoCost,
	}
}

func detail(res stats.Result) obj {
	switch {
	case res.Service != nil:
		return serviceDetail(res.Service)
	case res.Project != nil:
		return projectDetail(res.Project)
	case res.Task != nil:
		return taskDetail(*res.Task, false)
	case res.Unit != nil:
		return unitDetail(res.Unit)
	}
	return obj{}
}

func serviceDetail(d *stats.ServiceDetail) obj {
	lines := make([]any, 0, len(d.Projects))
	for _, p := range d.Projects {
		lines = append(lines, obj{"project": string(p.Project), "name": p.Name, "total": usage(p.Total)})
	}
	return obj{"projects": lines, "global_assistant": usage(d.GlobalAssistant)}
}

func projectDetail(d *stats.ProjectDetail) obj {
	parts := make([]any, 0, len(d.Parts))
	for _, p := range d.Parts {
		parts = append(parts, obj{"part": string(p.Part), "usage": usage(p.Usage), "categories": categories(p.Categories)})
	}
	tasks := make([]any, 0, len(d.Tasks))
	for _, t := range d.Tasks {
		tasks = append(tasks, taskDetail(t, true))
	}
	var avg any
	if d.AveragePerEndedUnit != nil {
		avg = obj{"tokens": d.AveragePerEndedUnit.Tokens, "cost_micro_usd": d.AveragePerEndedUnit.Cost}
	}
	return obj{
		"parts":                  parts,
		"tasks_ended":            d.TasksEnded,
		"units_ended":            d.UnitsEnded,
		"average_per_ended_unit": avg,
		"tasks":                  tasks,
	}
}

// taskDetail leaves out the summary of a task-scope result, which repeats the
// top-level fields, and the days of a task row inside a project.
func taskDetail(t stats.TaskDetail, row bool) obj {
	units := make([]any, 0, len(t.Units))
	for _, u := range t.Units {
		units = append(units, obj{
			"id": string(u.ID), "title": u.Title, "status": u.Status,
			"total": usage(u.Total), "rejections": u.Rejections,
		})
	}
	o := obj{
		"id":     string(t.ID),
		"title":  t.Title,
		"status": t.Status,
		"origin": obj{
			"kind":        string(t.Origin.Kind),
			"requirement": string(t.Origin.Requirement),
			"report":      string(t.Origin.Report),
		},
		"units":       units,
		"units_total": t.UnitsTotal,
		"units_ended": t.UnitsEnded,
	}
	if row {
		o["summary"] = obj{
			"total":      usage(t.Summary.Total),
			"categories": categories(t.Summary.Categories),
			"excluded":   excluded(t.Summary.Excluded),
		}
	}
	return o
}

func unitDetail(u *stats.UnitDetail) obj {
	var split any
	if u.Split != nil {
		split = obj{
			"main":      usage(u.Split.Main),
			"subagents": usage(u.Split.Subagents),
			"complete":  u.Split.Complete,
		}
	}
	return obj{
		"id":                           string(u.ID),
		"title":                        u.Title,
		"status":                       u.Status,
		"rejections":                   u.Rejections,
		"engineer_runs":                u.EngineerRuns,
		"engineer_runs_without_result": u.EngineerRunsWithoutResult,
		"split":                        split,
	}
}
