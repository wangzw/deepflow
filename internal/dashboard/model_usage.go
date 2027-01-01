package dashboard

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// UsageCategory is a category of sessions the usage view sums by.
type UsageCategory string

const (
	CategoryImplementation UsageCategory = "implementation"
	CategoryReview         UsageCategory = "review"
	CategoryArchitect      UsageCategory = "architect"
	CategoryCoordination   UsageCategory = "coordination"
)

// UsagePart is a part of one project's usage.
type UsagePart string

const (
	PartTasks     UsagePart = "tasks"
	PartJudgement UsagePart = "judgement"
	PartAssistant UsagePart = "assistant"
)

// UsageBlock holds the usage of the last 1, 7 and 30 host-local days, in that
// order, for the usage view. Without a stream project each range covers all
// projects; with one, that project.
type UsageBlock struct {
	Ranges []UsageRange `json:"ranges"`
}

// Block returns BlockUsage.
func (UsageBlock) Block() BlockName { return BlockUsage }

// UsageRange is the usage of the days From to To, both included. Exactly one
// of Service (all projects) and Project (one project) is set.
type UsageRange struct {
	Days    int           `json:"days"`
	From    Date          `json:"from"`
	To      Date          `json:"to"`
	Summary UsageSummary  `json:"summary"`
	Service *ServiceUsage `json:"service"`
	Project *ProjectUsage `json:"project"`
}

// UsageSummary is the total of a range and its split. Categories always holds
// all four categories in the order of the constants; PerDay holds the days
// with usage, ascending. InProgress is the provisional usage of runs still
// going, kept apart from Total; WithoutUsage counts finished runs without
// usage and BackFilled runs whose usage may be too small.
type UsageSummary struct {
	Total        Usage            `json:"total"`
	Categories   []CategoryUsage  `json:"categories"`
	PerDay       []DayUsage       `json:"per_day"`
	InProgress   *InProgressUsage `json:"in_progress"`
	WithoutUsage int              `json:"without_usage"`
	BackFilled   int              `json:"back_filled"`
}

// CategoryUsage is the usage of one category and its share of the enclosing
// total.
type CategoryUsage struct {
	Category UsageCategory `json:"category"`
	Usage    Usage         `json:"usage"`
	Share    Share         `json:"share"`
}

// DayUsage is the usage of one day by category.
type DayUsage struct {
	Date       Date            `json:"date"`
	Categories []CategoryUsage `json:"categories"`
}

// InProgressUsage is what the runs still going have used so far.
type InProgressUsage struct {
	Runs        int   `json:"runs"`
	Provisional Usage `json:"provisional"`
}

// ServiceUsage is the usage of every project, and of the global assistant
// session on a line of its own.
type ServiceUsage struct {
	Projects        []ProjectUsageLine `json:"projects"`
	GlobalAssistant Usage              `json:"global_assistant"`
}

// ProjectUsageLine is the total of one project.
type ProjectUsageLine struct {
	Project ids.ProjectID `json:"project"`
	Name    string        `json:"name"`
	Total   Usage         `json:"total"`
}

// ProjectUsage is the usage of one project by part, with the tasks and units
// that ended in the range. Parts always holds all three parts in the order of
// the constants. AveragePerEndedUnit is null when no unit ended; Tasks are
// ordered by usage, largest first.
type ProjectUsage struct {
	Parts               []PartUsage   `json:"parts"`
	TasksEnded          int           `json:"tasks_ended"`
	UnitsEnded          int           `json:"units_ended"`
	AveragePerEndedUnit *AverageUsage `json:"average_per_ended_unit"`
	Tasks               []TaskUsage   `json:"tasks"`
}

// PartUsage is the usage of one part of a project.
type PartUsage struct {
	Part       UsagePart       `json:"part"`
	Usage      Usage           `json:"usage"`
	Categories []CategoryUsage `json:"categories"`
}

// AverageUsage is the usage per ended unit: total tokens and cost.
type AverageUsage struct {
	Tokens       float64        `json:"tokens"`
	CostMicroUSD money.MicroUSD `json:"cost_micro_usd"`
}

// TaskUsage is the usage of one task of a project and of its units.
type TaskUsage struct {
	Task       ItemLabel   `json:"task"`
	Status     string      `json:"status"`
	Total      Usage       `json:"total"`
	UnitsTotal int         `json:"units_total"`
	UnitsEnded int         `json:"units_ended"`
	Units      []UnitUsage `json:"units"`
}

// UnitUsage is the usage of one unit.
type UnitUsage struct {
	Unit   ItemLabel  `json:"unit"`
	Status UnitStatus `json:"status"`
	Total  Usage      `json:"total"`
}
