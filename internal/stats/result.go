package stats

import "github.com/wangzw/deepflow/internal/base/ids"

// Excluded describes runs left out of the totals (design-stats, "没有算进合计的运行").
// WithoutUsage counts finished runs with no usage. BackFilled counts runs whose
// usage came from telemetry back-fill and may be too small. NoCost counts
// finished runs that are in the totals and whose record has no cost figure; their
// cost counts as zero.
type Excluded struct {
	InProgress   *InProgress
	WithoutUsage int
	BackFilled   int
	NoCost       int
}

// InProgress lists the runs still going. Excluded.InProgress is nil when the
// date range does not include today, which differs from listed and zero.
type InProgress struct {
	Runs        int
	Provisional Usage
}

// Summary is the usage of a scope. Categories holds all four in Categories()
// order. Days holds only days with at least one finished run in range, in
// ascending order, and each day holds all four categories. Total equals the sum
// of Categories and the sum of Days.
type Summary struct {
	Total      Usage
	Categories []CategoryUsage
	Days       []DayUsage
	Excluded   Excluded
}

// DayUsage is the usage of one local day by category.
type DayUsage struct {
	Date       Date
	Categories []CategoryUsage
}

// Result is the answer of Service.Usage. Exactly one detail pointer is non-nil:
// the one that matches Scope.Kind.
type Result struct {
	Scope   Scope
	Dates   *DateRange
	Summary Summary
	Service *ServiceDetail
	Project *ProjectDetail
	Task    *TaskDetail
	Unit    *UnitDetail
}

// ServiceDetail is the service-scope part of a result.
type ServiceDetail struct {
	Projects        []ProjectLine
	GlobalAssistant Usage
}

// ProjectLine is one project's total in a service-scope result.
type ProjectLine struct {
	Project ids.ProjectID
	Name    string
	Total   Usage
}

// Part is a component of a project's usage.
type Part string

// The parts of a project. PartJudgement holds dispatcher and intake sessions
// that belong to no task.
const (
	PartTasks     Part = "tasks"
	PartJudgement Part = "judgement"
	PartAssistant Part = "assistant"
)

// PartUsage is the usage of one part with its split by category.
type PartUsage struct {
	Part       Part
	Usage      Usage
	Categories []CategoryUsage
}

// Average is per ended unit, derived for display and never summed. Cost is in
// micro-USD.
type Average struct {
	Tokens float64
	Cost   float64
}

// ProjectDetail is the project-scope part of a result. AveragePerEndedUnit is
// nil when no unit ended in the period. Each element of Tasks has the content of
// a task-scope result.
type ProjectDetail struct {
	Parts               []PartUsage
	TasksEnded          int
	UnitsEnded          int
	AveragePerEndedUnit *Average
	Tasks               []TaskDetail
}

// OriginKind tells what a task came from.
type OriginKind string

// The origins of a task.
const (
	OriginRequirement OriginKind = "requirement"
	OriginReport      OriginKind = "report"
)

// Origin names the requirement or report a task came from.
type Origin struct {
	Kind        OriginKind
	Requirement ids.RequirementID
	Report      ids.ReportID
}

// TaskDetail is the task-scope part of a result. Status is the ledger's derived
// status text, opaque to stats.
type TaskDetail struct {
	ID         ids.ItemID
	Title      string
	Status     string
	Origin     Origin
	Summary    Summary
	Units      []UnitLine
	UnitsTotal int
	UnitsEnded int
}

// UnitLine is one row of a task's unit list.
type UnitLine struct {
	ID         ids.ItemID
	Title      string
	Status     string
	Total      Usage
	Rejections int
}

// UnitDetail is the unit-scope part of a result.
type UnitDetail struct {
	ID                        ids.ItemID
	Title                     string
	Status                    string
	Summary                   Summary
	Rejections                int
	EngineerRuns              int
	EngineerRunsWithoutResult int
	Split                     *Split
}

// Split divides the usage of a unit's runs, engineer's and reviewer's, into the
// main sessions and their subagents. Complete is false when telemetry lacks some
// detail; when detail and run totals disagree the run totals win.
type Split struct {
	Main      Usage
	Subagents Usage
	Complete  bool
}
