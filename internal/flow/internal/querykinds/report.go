package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type reportRow struct {
	tenant.Model
	ID          string
	Project     string `gorm:"column:project_id"`
	FromProject string `gorm:"column:from_project_id"`
	FromTask    string `gorm:"column:from_task_id"`
	Follows     string `gorm:"column:follows_id"`
	Content     string
	KnownItems  any `gorm:"serializer:json"`
	Basis       any `gorm:"serializer:json"`
	Progress    string
	Conclusion  any `gorm:"serializer:json"`
	UserAnswer  any `gorm:"serializer:json"`
	Completions int64
	ReceivedAt  time.Time
	UpdatedAt   time.Time
	WithdrawnAt *time.Time
}

func reportKind() querykind.Kind {
	return table[reportRow]{
		name:        "flow.report",
		description: "Cross-project reports as the receiving project keeps them.",
		tables:      []string{"flow_reports"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "receiving project"},
			{Name: "from_project", Type: querykind.FieldID, Description: "project that sent the report"},
			{Name: "from_task", Type: querykind.FieldID, Description: "task of the sending project"},
			{Name: "follows", Type: querykind.FieldID, Description: "earlier unaccepted report this one continues"},
			{Name: "content", Type: querykind.FieldText, Description: "content of the report"},
			{Name: "known_items", Type: querykind.FieldList, Description: "items the sender knows of"},
			{Name: "basis", Type: querykind.FieldList, Description: "decisions the report rests on"},
			{Name: "progress", Type: querykind.FieldString, Description: "the engine's working state of the report"},
			{Name: "conclusion", Type: querykind.FieldObject, Description: "conclusion of the triage"},
			{Name: "answer", Type: querykind.FieldObject, Description: "the user's answer"},
			{Name: "completions", Type: querykind.FieldInteger, Description: "completion notes delivered"},
			{Name: "received_at", Type: querykind.FieldTime, Description: "time it was received"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "update time"},
			{Name: "withdrawn_at", Type: querykind.FieldTime, Description: "withdrawal time, null while not withdrawn"},
		},
		filters: []filter{
			idFilter("project", "project_id", "receiving project"),
			idFilter("from_project", "from_project_id", "sending project"),
			textFilter("progress", "progress", "working state of the report", []string{
				string(flow.ReportTriaging), string(flow.ReportAwaitingUser), string(flow.ReportAccepted),
				string(flow.ReportExistingItem), string(flow.ReportDeclined), string(flow.ReportWithdrawn),
				string(flow.ReportCompleted),
			}),
		},
		key:   []keyColumn{textKey("id")},
		keyOf: func(r reportRow) []string { return []string{r.ID} },
		summary: func(r reportRow) (string, string, time.Time) {
			return brief(r.Content), r.Progress, r.UpdatedAt
		},
		record: func(r reportRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "from_project": r.FromProject, "from_task": r.FromTask,
				"follows": r.Follows, "content": r.Content, "known_items": r.KnownItems, "basis": r.Basis,
				"progress": r.Progress, "conclusion": r.Conclusion, "answer": r.UserAnswer,
				"completions": r.Completions, "received_at": timeText(r.ReceivedAt),
				"updated_at": timeText(r.UpdatedAt), "withdrawn_at": optionalTimeText(r.WithdrawnAt),
			}
		},
	}
}
