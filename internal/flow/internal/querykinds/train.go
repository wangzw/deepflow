package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type trainUnitRow struct {
	tenant.Model
	UnitID             string
	Project            string `gorm:"column:project_id"`
	ApprovalID         string
	HandedAt           time.Time
	HandedPriority     string
	HandedUrgent       bool
	HandedDependencies any `gorm:"serializer:json"`
	Hold               string
	Unboard            string
	UnboardFor         string
	UnboardBy          any `gorm:"serializer:json"`
	Rework             bool
	ReworkReport       int64
	WorktreeOwner      string
	UpdatedAt          time.Time
}

type trainReportRow struct {
	tenant.Model
	No           int64
	Kind         string
	Reason       string
	Segment      string
	Step         string
	Related      bool
	Payload      any `gorm:"serializer:json"`
	Answer       any `gorm:"serializer:json"`
	AnsweredAt   *time.Time
	Inapplicable any `gorm:"serializer:json"`
	Counted      bool
	ReceivedAt   time.Time
}

func trainUnitKind() querykind.Kind {
	return table[trainUnitRow]{
		name:        "flow.train_unit",
		description: "Each unit's side of the merge train: what was handed over, its hold and unboarding, with the train's reports about it.",
		tables:      []string{"flow_train_units", "flow_train_reports"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "unit", Type: querykind.FieldID, Description: "the unit"},
			{Name: "approval", Type: querykind.FieldID, Description: "the approval the unit was handed over with"},
			{Name: "handed_at", Type: querykind.FieldTime, Description: "time of the last hand-over"},
			{Name: "handed_priority", Type: querykind.FieldString, Description: "priority the last hand-over sent"},
			{Name: "handed_urgent", Type: querykind.FieldBoolean, Description: "whether the last hand-over was urgent"},
			{Name: "handed_dependencies", Type: querykind.FieldList, Description: "dependencies the last hand-over sent"},
			{Name: "hold", Type: querykind.FieldString, Description: "the hold the engine asked for, empty for none"},
			{Name: "unboard", Type: querykind.FieldString, Description: "the unboarding the engine asked for, empty for none"},
			{Name: "unboard_for", Type: querykind.FieldString, Description: "what the unboarding is for"},
			{Name: "unboard_by", Type: querykind.FieldList, Description: "who asked for the unboarding"},
			{Name: "rework", Type: querykind.FieldBoolean, Description: "whether the unit is being reworked"},
			{Name: "rework_report", Type: querykind.FieldInteger, Description: "number of the report that started the rework"},
			{Name: "worktree_owner", Type: querykind.FieldString, Description: "who owns the unit's worktree"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
			{Name: "reports", Type: querykind.FieldList, Description: "reports of the train about the unit in number order; Get only"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("unit", "unit_id", "the unit"),
			idFilter("approval", "approval_id", "the approval the unit was handed over with"),
			nonEmptyFilter("held", "hold", "whether the engine asked for a hold"),
			nonEmptyFilter("unboarding", "unboard", "whether the engine asked for an unboarding"),
			boolFilter("rework", "rework", "whether the unit is being reworked"),
			boolFilter("urgent", "handed_urgent", "whether the last hand-over was urgent"),
		},
		key:   []keyColumn{textKey("unit_id")},
		keyOf: func(r trainUnitRow) []string { return []string{r.UnitID} },
		summary: func(r trainUnitRow) (string, string, time.Time) {
			return r.UnitID, r.Unboard, r.UpdatedAt
		},
		record: func(r trainUnitRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "unit": r.UnitID, "approval": r.ApprovalID, "handed_at": timeText(r.HandedAt),
				"handed_priority": r.HandedPriority, "handed_urgent": r.HandedUrgent,
				"handed_dependencies": r.HandedDependencies, "hold": r.Hold, "unboard": r.Unboard,
				"unboard_for": r.UnboardFor, "unboard_by": r.UnboardBy, "rework": r.Rework,
				"rework_report": r.ReworkReport, "worktree_owner": r.WorktreeOwner,
				"updated_at": timeText(r.UpdatedAt), "reports": []querykind.Record{},
			}
		},
		children: func(db *gorm.DB, r trainUnitRow, rec querykind.Record) error {
			rows, err := childRows[trainReportRow](db, "flow_train_reports", "no",
				"project_id = ? AND unit_id = ?", r.Project, r.UnitID)
			if err != nil {
				return err
			}
			reports := make([]querykind.Record, len(rows))
			for i, c := range rows {
				reports[i] = querykind.Record{
					"no": c.No, "kind": c.Kind, "reason": c.Reason, "segment": c.Segment, "step": c.Step,
					"related": c.Related, "payload": c.Payload, "answer": c.Answer,
					"answered_at": optionalTimeText(c.AnsweredAt), "inapplicable": c.Inapplicable,
					"counted": c.Counted, "received_at": timeText(c.ReceivedAt),
				}
			}
			rec["reports"] = reports
			return nil
		},
	}
}

// nonEmptyFilter selects the rows whose text column is not empty for true, and
// those where it is empty for false.
func nonEmptyFilter(name, column, description string) filter {
	return filter{
		Filter: querykind.Filter{Name: name, Type: querykind.FieldBoolean, Description: description},
		where: func(q *gorm.DB, value any) (*gorm.DB, error) {
			b, ok := value.(bool)
			if !ok {
				return nil, invalidValue(name)
			}
			if b {
				return q.Where(column + " <> ''"), nil
			}
			return q.Where(column + " = ''"), nil
		},
	}
}
