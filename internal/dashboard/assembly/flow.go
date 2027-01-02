package assembly

import (
	"context"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
)

// flowPage is the page size of flow's paged reads.
const flowPage = 1000

// flowTitleRunes is the most characters a demand title keeps, as intake's
// conversation titles.
const flowTitleRunes = 80

// flowTable maps one of flow's enumerations; field names it in the error of
// a value the table does not know.
type flowTable[K ~string, V any] struct {
	field  string
	values map[K]V
}

func (t flowTable[K, V]) of(k K) (V, error) {
	v, ok := t.values[k]
	if !ok {
		return v, flowUnmapped(t.field)
	}
	return v, nil
}

var (
	flowUnitStatuses = flowTable[flow.UnitState, dashboard.UnitStatus]{field: "unit state", values: map[flow.UnitState]dashboard.UnitStatus{
		flow.UnitAwaitingPlan:        dashboard.StatusPlanning,
		flow.UnitPlanPending:         dashboard.StatusPlanPending,
		flow.UnitAwaitingStart:       dashboard.StatusToStart,
		flow.UnitImplementing:        dashboard.StatusImplementing,
		flow.UnitInReview:            dashboard.StatusInReview,
		flow.UnitApproved:            dashboard.StatusApproved,
		flow.UnitOnTrain:             dashboard.StatusOnTrain,
		flow.UnitHandlingTrainReport: dashboard.StatusBoardingProblem,
		flow.UnitEnded:               dashboard.StatusEnded,
	}}
	flowStopReasons = flowTable[flow.DispatchStopReason, dashboard.DispatchStopReason]{field: "dispatch stop reason", values: map[flow.DispatchStopReason]dashboard.DispatchStopReason{
		flow.DispatchStopLoginExpired:   dashboard.DispatchStopLoginExpired,
		flow.DispatchStopUsageLimit:     dashboard.DispatchStopUsageLimit,
		flow.DispatchStopPlatformToken:  dashboard.DispatchStopPlatformToken,
		flow.DispatchStopSandboxBackend: dashboard.DispatchStopSandboxBackend,
	}}
	flowRequirementStates = flowTable[flow.RequirementProgress, dashboard.DemandState]{field: "requirement progress", values: map[flow.RequirementProgress]dashboard.DemandState{
		flow.RequirementInProgress: dashboard.DemandOpen,
		flow.RequirementDone:       dashboard.DemandDone,
		flow.RequirementWithdrawn:  dashboard.DemandWithdrawn,
	}}
	// flowReportStates gives the empty state for a report that is not a demand.
	flowReportStates = flowTable[flow.ReportProgress, dashboard.DemandState]{field: "report progress", values: map[flow.ReportProgress]dashboard.DemandState{
		flow.ReportAccepted:     dashboard.DemandOpen,
		flow.ReportCompleted:    dashboard.DemandDone,
		flow.ReportTriaging:     "",
		flow.ReportAwaitingUser: "",
		flow.ReportExistingItem: "",
		flow.ReportDeclined:     "",
		flow.ReportWithdrawn:    "",
	}}
	flowTaskTexts = flowTable[flow.TaskState, string]{field: "task state", values: map[flow.TaskState]string{
		flow.TaskEnded:         "ended",
		flow.TaskWithdrawing:   "open",
		flow.TaskDecomposing:   "open",
		flow.TaskAwaitingUnits: "open",
		flow.TaskVerifying:     "open",
	}}
)

// flowUnmapped is the failure of a flow value that a table does not know; its
// text names the field, never the value.
func flowUnmapped(field string) error { return failure("flow", "map "+field, errUnknownValue) }

// flowReadAll reads every page read gives, starting with the empty cursor and
// following each page's next cursor until it is empty. A failed read is
// failure("flow", op, err).
func flowReadAll[T any](op string, read func(cursor string) ([]T, string, error)) ([]T, error) {
	var out []T
	cursor := ""
	for {
		page, next, err := read(cursor)
		if err != nil {
			return nil, failure("flow", op, err)
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		cursor = next
	}
}

// flowRequirements returns every requirement of project, of every project when
// it is empty, in flow's order.
func flowRequirements(ctx context.Context, tx *gorm.DB, r flow.RecordQueries, project ids.ProjectID) ([]flow.RequirementView, error) {
	return flowReadAll("read requirements", func(cursor string) ([]flow.RequirementView, string, error) {
		page, err := r.Requirements(ctx, tx, flow.RequirementQuery{Project: project, Cursor: cursor, Limit: flowPage})
		return page.Requirements, page.Next, err
	})
}

// flowReports returns every report that project, or any project when it is
// empty, received or sent, in flow's order.
func flowReports(ctx context.Context, tx *gorm.DB, r flow.RecordQueries, project ids.ProjectID) ([]flow.ReportView, error) {
	return flowReadAll("read reports", func(cursor string) ([]flow.ReportView, string, error) {
		page, err := r.Reports(ctx, tx, flow.ReportQuery{Project: project, Cursor: cursor, Limit: flowPage})
		return page.Reports, page.Next, err
	})
}

func flowRequirementLabel(v flow.RequirementView) dashboard.DemandLabel {
	return dashboard.DemandLabel{Kind: dashboard.DemandRequirement, ID: string(v.ID), Project: v.Project, Title: flowDemandTitle(v.Statement)}
}

// flowReportLabel labels a report in the project that received it.
func flowReportLabel(v flow.ReportView) dashboard.DemandLabel {
	return dashboard.DemandLabel{Kind: dashboard.DemandReport, ID: string(v.ID), Project: v.Project, Title: flowDemandTitle(v.Content)}
}

// flowDemandTitle returns the first line of text that is not blank, with each
// run of white space folded into one space, cut to flowTitleRunes characters
// followed by "…" when longer; it is empty for a blank text.
func flowDemandTitle(text string) string {
	for line := range strings.Lines(text) {
		title := strings.Join(strings.Fields(line), " ")
		if title == "" {
			continue
		}
		if runes := []rune(title); len(runes) > flowTitleRunes {
			return string(runes[:flowTitleRunes]) + "…"
		}
		return title
	}
	return ""
}

// flowTaskDemands returns the label of the requirement or report each of
// their tasks originates in.
func flowTaskDemands(requirements []flow.RequirementView, reports []flow.ReportView) map[ids.ItemID]dashboard.DemandLabel {
	out := make(map[ids.ItemID]dashboard.DemandLabel)
	for _, v := range requirements {
		label := flowRequirementLabel(v)
		for _, task := range v.Tasks {
			out[task] = label
		}
	}
	for _, v := range reports {
		label := flowReportLabel(v)
		for _, task := range v.Tasks {
			out[task] = label
		}
	}
	return out
}
