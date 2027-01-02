package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type worktreeRow struct {
	tenant.Model
	UnitID      string
	Project     string `gorm:"column:project_id"`
	Needed      bool
	ChangesCode bool
	RequestedBy string
	Ready       bool
	Rebuild     bool
	Path        string
	Branch      string
	StartCommit string
	StartSource string
	StartUnitID string
	PreparedAt  *time.Time
	UpdatedAt   time.Time
}

func worktreeKind() querykind.Kind {
	return table[worktreeRow]{
		name:        "flow.worktree",
		description: "Each unit's worktree: whether it is needed and ready, its branch and where the branch starts.",
		tables:      []string{"flow_worktrees"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "unit", Type: querykind.FieldID, Description: "the unit"},
			{Name: "needed", Type: querykind.FieldBoolean, Description: "whether the unit needs a worktree"},
			{Name: "changes_code", Type: querykind.FieldBoolean, Description: "whether the unit changes code"},
			{Name: "requested_by", Type: querykind.FieldString, Description: "who asked for the worktree"},
			{Name: "ready", Type: querykind.FieldBoolean, Description: "whether the worktree is ready"},
			{Name: "rebuild", Type: querykind.FieldBoolean, Description: "whether the worktree is to be rebuilt"},
			{Name: "path", Type: querykind.FieldString, Description: "path of the worktree"},
			{Name: "branch", Type: querykind.FieldString, Description: "the unit's work branch"},
			{Name: "start_commit", Type: querykind.FieldString, Description: "commit the branch starts from"},
			{Name: "start_source", Type: querykind.FieldString, Description: "whether the branch starts from the target branch or another unit's branch"},
			{Name: "start_unit", Type: querykind.FieldID, Description: "the unit whose branch the branch starts from"},
			{Name: "prepared_at", Type: querykind.FieldTime, Description: "time the worktree was prepared"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("unit", "unit_id", "the unit"),
			boolFilter("needed", "needed", "whether the unit needs a worktree"),
			boolFilter("ready", "ready", "whether the worktree is ready"),
			boolFilter("rebuild", "rebuild", "whether the worktree is to be rebuilt"),
			boolFilter("changes_code", "changes_code", "whether the unit changes code"),
			textFilter("start_source", "start_source", "where the branch starts", nil),
		},
		key:   []keyColumn{textKey("unit_id")},
		keyOf: func(r worktreeRow) []string { return []string{r.UnitID} },
		summary: func(r worktreeRow) (string, string, time.Time) {
			status := "not needed"
			switch {
			case r.Ready:
				status = "ready"
			case r.Needed:
				status = "needed"
			}
			return r.UnitID, status, r.UpdatedAt
		},
		record: func(r worktreeRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "unit": r.UnitID, "needed": r.Needed, "changes_code": r.ChangesCode,
				"requested_by": r.RequestedBy, "ready": r.Ready, "rebuild": r.Rebuild, "path": r.Path,
				"branch": r.Branch, "start_commit": r.StartCommit, "start_source": r.StartSource,
				"start_unit": r.StartUnitID, "prepared_at": optionalTimeText(r.PreparedAt),
				"updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}

type unitRecordRow struct {
	tenant.Model
	UnitID              string
	Project             string `gorm:"column:project_id"`
	HandedPlanVersion   int64
	PendingReturn       any `gorm:"serializer:json"`
	EngineCheck         any `gorm:"serializer:json"`
	CheckFailures       any `gorm:"serializer:json"`
	UrgentBranch        string
	WithheldCredentials any `gorm:"serializer:json"`
	Revisit             any `gorm:"serializer:json"`
	Concluded           string
	UpdatedAt           time.Time
}

type holdMarkRow struct {
	tenant.Model
	HoldID      string
	Report      int64
	ReReview    bool
	Loop        string
	Credentials any `gorm:"serializer:json"`
}

func unitRecordKind() querykind.Kind {
	return table[unitRecordRow]{
		name:        "flow.unit_record",
		description: "The engine's record of each unit, with the marks of the holds placed on it.",
		tables:      []string{"flow_unit_records", "flow_hold_marks"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "unit", Type: querykind.FieldID, Description: "the unit"},
			{Name: "handed_plan_version", Type: querykind.FieldInteger, Description: "plan version the engineer received"},
			{Name: "pending_return", Type: querykind.FieldObject, Description: "the return waiting for its check"},
			{Name: "engine_check", Type: querykind.FieldObject, Description: "the check the engine started"},
			{Name: "check_failures", Type: querykind.FieldList, Description: "failed checks of the submission"},
			{Name: "urgent_branch", Type: querykind.FieldString, Description: "target branch the unit boards urgently on, empty for none"},
			{
				Name: "withheld_credentials", Type: querykind.FieldObject,
				Description: "credential names of a plan version the architect's mailbox holds and the engineer did not receive",
			},
			{
				Name: "revisit", Type: querykind.FieldObject,
				Description: "the engineer's last look and the count of scheduled resumes",
			},
			{Name: "concluded", Type: querykind.FieldID, Description: "review session whose conclusion the engine processed last"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
			{
				Name: "hold_marks", Type: querykind.FieldList,
				Description: "marks of the holds on the unit in hold order, with the credentials a hold waits for; Get only",
			},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("unit", "unit_id", "the unit"),
			nonEmptyFilter("urgent", "urgent_branch", "whether the unit boards urgently"),
		},
		key:   []keyColumn{textKey("unit_id")},
		keyOf: func(r unitRecordRow) []string { return []string{r.UnitID} },
		summary: func(r unitRecordRow) (string, string, time.Time) {
			return r.UnitID, "", r.UpdatedAt
		},
		record: func(r unitRecordRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "unit": r.UnitID, "handed_plan_version": r.HandedPlanVersion,
				"pending_return": r.PendingReturn, "engine_check": r.EngineCheck,
				"check_failures": r.CheckFailures, "urgent_branch": r.UrgentBranch,
				"withheld_credentials": r.WithheldCredentials, "revisit": r.Revisit, "concluded": r.Concluded,
				"updated_at": timeText(r.UpdatedAt), "hold_marks": []querykind.Record{},
			}
		},
		children: func(db *gorm.DB, r unitRecordRow, rec querykind.Record) error {
			rows, err := childRows[holdMarkRow](db, "flow_hold_marks", "hold_id",
				"project_id = ? AND unit_id = ?", r.Project, r.UnitID)
			if err != nil {
				return err
			}
			marks := make([]querykind.Record, len(rows))
			for i, m := range rows {
				marks[i] = querykind.Record{
					"hold": m.HoldID, "report": m.Report, "re_review": m.ReReview, "loop": m.Loop,
					"credentials": m.Credentials,
				}
			}
			rec["hold_marks"] = marks
			return nil
		},
	}
}
