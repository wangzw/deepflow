package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type controlRow struct {
	tenant.Model
	ID             string
	Project        string `gorm:"column:project_id"`
	ConversationID string
	Words          string
	Kind           string
	Request        any `gorm:"serializer:json"`
	Step           string
	Outcome        string
	Reason         string
	Result         any `gorm:"serializer:json"`
	Final          bool
	CreatedAt      time.Time
	UpdatedAt      time.Time
	Position       int64
}

type controlRecordRow struct {
	tenant.Model
	Position    int64
	ControlKind string
	RecordKind  string
	Target      string
	Outcome     string
	Reason      string
	Result      any `gorm:"serializer:json"`
	RecordedAt  time.Time
}

func controlKind() querykind.Kind {
	return table[controlRow]{
		name: "flow.control",
		description: "Controls the engine applied and what became of each, with the records of its result " +
			"in position order.",
		tables: []string{"flow_control_results", "flow_control_records"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "conversation", Type: querykind.FieldID, Description: "conversation the control came from"},
			{Name: "words", Type: querykind.FieldText, Description: "the user's words"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the control"},
			{Name: "request", Type: querykind.FieldObject, Description: "request of the control"},
			{Name: "step", Type: querykind.FieldString, Description: "step the control has reached"},
			{Name: "outcome", Type: querykind.FieldString, Description: "what became of the control"},
			{Name: "reason", Type: querykind.FieldText, Description: "why the control was not applied"},
			{Name: "result", Type: querykind.FieldObject, Description: "result of the control"},
			{Name: "final", Type: querykind.FieldBoolean, Description: "whether the outcome will not change"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the control was recorded"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
			{Name: "position", Type: querykind.FieldInteger, Description: "position of its last change in the tenant"},
			{Name: "records", Type: querykind.FieldList, Description: "records of its result in position order; Get only"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			idFilter("conversation", "conversation_id", "conversation the control came from"),
			textFilter("kind", "kind", "kind of the control", controlKinds()),
			textFilter("outcome", "outcome", "what became of the control", []string{
				string(flow.OutcomePending), string(flow.OutcomeApplied), string(flow.OutcomeNotApplied),
			}),
			boolFilter("final", "final", "whether the outcome will not change"),
		},
		key:   []keyColumn{textKey("id")},
		keyOf: func(r controlRow) []string { return []string{r.ID} },
		summary: func(r controlRow) (string, string, time.Time) {
			title := brief(r.Words)
			if title == "" {
				title = r.Kind
			}
			return title, r.Outcome, r.UpdatedAt
		},
		record: func(r controlRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "conversation": r.ConversationID, "words": r.Words, "kind": r.Kind,
				"request": r.Request, "step": r.Step, "outcome": r.Outcome, "reason": r.Reason, "result": r.Result,
				"final": r.Final, "created_at": timeText(r.CreatedAt), "updated_at": timeText(r.UpdatedAt),
				"position": r.Position, "records": []querykind.Record{},
			}
		},
		children: func(db *gorm.DB, r controlRow, rec querykind.Record) error {
			rows, err := childRows[controlRecordRow](db, "flow_control_records", "position", "control_id = ?", r.ID)
			if err != nil {
				return err
			}
			records := make([]querykind.Record, len(rows))
			for i, c := range rows {
				records[i] = querykind.Record{
					"position": c.Position, "control_kind": c.ControlKind, "kind": c.RecordKind, "target": c.Target,
					"outcome": c.Outcome, "reason": c.Reason, "result": c.Result, "recorded_at": timeText(c.RecordedAt),
				}
			}
			rec["records"] = records
			return nil
		},
	}
}

func controlKinds() []string {
	kinds := []flow.ControlKind{
		flow.ControlRegisterProject, flow.ControlSubmitRequirement, flow.ControlWithdrawRequirement,
		flow.ControlAnswerPending, flow.ControlGiveGrant, flow.ControlRevokeGrant, flow.ControlAddInstruction,
		flow.ControlDeleteInstruction, flow.ControlTellSession, flow.ControlHoldItem, flow.ControlReleaseHold,
		flow.ControlPauseProject, flow.ControlResumeProject, flow.ControlHaltUnit, flow.ControlAlightUnit,
		flow.ControlSetPriority, flow.ControlChangeDependency, flow.ControlCancelUnit, flow.ControlReopenTask,
		flow.ControlRetry, flow.ControlDiscardSession, flow.ControlInterruptRun, flow.ControlTerminateRun,
		flow.ControlDiscardConversation, flow.ControlSetPolicy, flow.ControlCorrectLedger, flow.ControlDeleteEvent,
	}
	texts := make([]string, len(kinds))
	for i, k := range kinds {
		texts[i] = string(k)
	}
	return texts
}
