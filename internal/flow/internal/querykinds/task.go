package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type taskRecordRow struct {
	tenant.Model
	TaskID             string
	Project            string `gorm:"column:project_id"`
	ArchitectReturned  bool
	UnconcludedRuns    any `gorm:"serializer:json"`
	UnconcludedMissing string
	UpdatedAt          time.Time
}

func taskRecordKind() querykind.Kind {
	return table[taskRecordRow]{
		name:        "flow.task_record",
		description: "The engine's record of each unfinished task.",
		tables:      []string{"flow_task_records"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "task", Type: querykind.FieldID, Description: "the task"},
			{Name: "architect_returned", Type: querykind.FieldBoolean, Description: "whether the architect has returned a result since the task was registered or last reopened"},
			{
				Name: "unconcluded_runs", Type: querykind.FieldList,
				Description: "runs of the architect that returned a valid result without concluding their matter, oldest first",
			},
			{
				Name: "unconcluded_missing", Type: querykind.FieldText,
				Description: "what the conclusion of the last unconcluded run lacked, empty when no text was written",
			},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("task", "task_id", "the task"),
			boolFilter("architect_returned", "architect_returned", "whether the architect has returned a result"),
		},
		key:   []keyColumn{textKey("task_id")},
		keyOf: func(r taskRecordRow) []string { return []string{r.TaskID} },
		summary: func(r taskRecordRow) (string, string, time.Time) {
			status := ""
			if r.ArchitectReturned {
				status = "architect returned"
			}
			return r.TaskID, status, r.UpdatedAt
		},
		record: func(r taskRecordRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "task": r.TaskID, "architect_returned": r.ArchitectReturned,
				"unconcluded_runs": r.UnconcludedRuns, "unconcluded_missing": r.UnconcludedMissing, "updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}
