package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type branchFaultRow struct {
	tenant.Model
	Project      string `gorm:"column:project_id"`
	TargetBranch string
	Step         string
	Evidence     any `gorm:"serializer:json"`
	Cause        any `gorm:"serializer:json"`
	CauseAt      *time.Time
	TaskID       string
	RepairUnits  any `gorm:"serializer:json"`
	PendingID    string
	OpenedAt     time.Time
	UpdatedAt    time.Time
}

func branchFaultKind() querykind.Kind {
	return table[branchFaultRow]{
		name:        "flow.branch_fault",
		description: "The current fault of each target branch.",
		tables:      []string{"flow_branch_faults"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "target_branch", Type: querykind.FieldString, Description: "the faulty target branch"},
			{Name: "step", Type: querykind.FieldString, Description: "step the handling of the fault has reached"},
			{Name: "evidence", Type: querykind.FieldObject, Description: "evidence of the fault"},
			{Name: "cause", Type: querykind.FieldObject, Description: "cause found for the fault"},
			{Name: "cause_at", Type: querykind.FieldTime, Description: "time the cause was found"},
			{Name: "task", Type: querykind.FieldID, Description: "the task that repairs the fault"},
			{Name: "repair_units", Type: querykind.FieldList, Description: "units that repair the fault"},
			{Name: "pending", Type: querykind.FieldID, Description: "the pending item about the fault"},
			{Name: "opened_at", Type: querykind.FieldTime, Description: "time the fault was opened"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			textFilter("target_branch", "target_branch", "the faulty target branch", nil),
			textFilter("step", "step", "step the handling of the fault has reached", nil),
			idFilter("task", "task_id", "the task that repairs the fault"),
		},
		key:   []keyColumn{textKey("project_id"), textKey("target_branch")},
		keyOf: func(r branchFaultRow) []string { return []string{r.Project, r.TargetBranch} },
		summary: func(r branchFaultRow) (string, string, time.Time) {
			return r.TargetBranch, r.Step, r.UpdatedAt
		},
		record: func(r branchFaultRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "target_branch": r.TargetBranch, "step": r.Step, "evidence": r.Evidence,
				"cause": r.Cause, "cause_at": optionalTimeText(r.CauseAt), "task": r.TaskID,
				"repair_units": r.RepairUnits, "pending": r.PendingID, "opened_at": timeText(r.OpenedAt),
				"updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}
