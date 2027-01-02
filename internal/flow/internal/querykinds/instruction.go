package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type directiveRow struct {
	tenant.Model
	ID            string
	Project       string `gorm:"column:project_id"`
	No            int64
	Words         string
	Control       string
	AddedAt       time.Time
	DeletedAt     *time.Time
	DeleteControl string
}

func instructionKind() querykind.Kind {
	return table[directiveRow]{
		name:        "flow.instruction",
		description: "Instructions of projects, deleted ones included with their deletion time.",
		tables:      []string{"flow_directives"},
		fields: []querykind.Field{
			{Name: "instruction", Type: querykind.FieldID, Description: "the instruction's own identifier, empty on a row stored before instructions had one"},
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "place in the project's display order"},
			{Name: "words", Type: querykind.FieldText, Description: "the instruction"},
			{Name: "control", Type: querykind.FieldString, Description: "control that added it"},
			{Name: "added_at", Type: querykind.FieldTime, Description: "time it was added"},
			{Name: "deleted_at", Type: querykind.FieldTime, Description: "deletion time, null while not deleted"},
			{Name: "delete_control", Type: querykind.FieldString, Description: "control that deleted it"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			setFilter("deleted", "deleted_at", "whether the instruction was deleted"),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		ownID: "id",
		keyOf: func(r directiveRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r directiveRow) (string, string, time.Time) {
			status := "added"
			if r.DeletedAt != nil {
				status = "deleted"
			}
			return brief(r.Words), status, r.AddedAt
		},
		record: func(r directiveRow) querykind.Record {
			return querykind.Record{
				"instruction": r.ID, "project": r.Project, "no": r.No, "words": r.Words, "control": r.Control,
				"added_at": timeText(r.AddedAt), "deleted_at": optionalTimeText(r.DeletedAt),
				"delete_control": r.DeleteControl,
			}
		},
	}
}
