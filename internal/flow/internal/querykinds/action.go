package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type actionRow struct {
	tenant.Model
	Key             string
	Seq             int64
	Project         string `gorm:"column:project_id"`
	Kind            string
	ObjectKind      string
	ObjectID        string
	Advancing       bool
	Purpose         string
	Payload         any `gorm:"serializer:json"`
	Status          string
	Tries           int64
	Failures        int64
	StartedFailures int64
	Counted         int64
	Attempts        int64
	RecordedAt      time.Time
	StartedAt       *time.Time
	NextTryAt       *time.Time
	FirstFailureAt  *time.Time
	FinishedAt      *time.Time
	LastError       string
	Cause           string
	Result          any `gorm:"serializer:json"`
}

type actionSequenceRow struct {
	tenant.Model
	Count int64
}

func actionKind() querykind.Kind {
	return table[actionRow]{
		name:        "flow.action",
		description: "Actions the engine recorded, finished ones included, with the count of advancing actions of their object.",
		tables:      []string{"flow_actions", "flow_action_sequences"},
		fields: []querykind.Field{
			{Name: "key", Type: querykind.FieldString, Description: "idempotency key of the action"},
			{Name: "seq", Type: querykind.FieldInteger, Description: "recording order in the tenant"},
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the action"},
			{Name: "object_kind", Type: querykind.FieldString, Description: "kind of the object the action is about"},
			{Name: "object_id", Type: querykind.FieldID, Description: "the object the action is about"},
			{Name: "advancing", Type: querykind.FieldBoolean, Description: "whether the action advances its object"},
			{Name: "purpose", Type: querykind.FieldText, Description: "purpose of the action"},
			{Name: "payload", Type: querykind.FieldObject, Description: "content of the action"},
			{Name: "status", Type: querykind.FieldString, Description: "status of the action"},
			{Name: "tries", Type: querykind.FieldInteger, Description: "recorded outcomes"},
			{Name: "failures", Type: querykind.FieldInteger, Description: "recorded outcomes that failed"},
			{
				Name: "started_failures", Type: querykind.FieldInteger,
				Description: "failed outcomes after which something had started",
			},
			{Name: "counted", Type: querykind.FieldInteger, Description: "outcomes counted toward the retry limit"},
			{Name: "attempts", Type: querykind.FieldInteger, Description: "executions begun, resends included"},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "time the action was recorded"},
			{Name: "started_at", Type: querykind.FieldTime, Description: "time it last started"},
			{Name: "next_try_at", Type: querykind.FieldTime, Description: "time of the next try"},
			{Name: "first_failure_at", Type: querykind.FieldTime, Description: "time of the first failure"},
			{Name: "finished_at", Type: querykind.FieldTime, Description: "time it finished, null while unfinished"},
			{Name: "last_error", Type: querykind.FieldText, Description: "the last error as the executor reported it"},
			{Name: "cause", Type: querykind.FieldString, Description: "shared marker of the failure's cause"},
			{Name: "result", Type: querykind.FieldObject, Description: "result of the action"},
			{
				Name: "advancing_count", Type: querykind.FieldInteger,
				Description: "advancing actions ever recorded about its object; Get only",
			},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("kind", "kind", "kind of the action", nil),
			textFilter("object_kind", "object_kind", "kind of the object the action is about", nil),
			idFilter("object", "object_id", "the object the action is about"),
			textFilter("status", "status", "status of the action", nil),
			boolFilter("advancing", "advancing", "whether the action advances its object"),
			unsetFilter("open", "finished_at", "whether the action is unfinished"),
		},
		key:   []keyColumn{textKey("key")},
		keyOf: func(r actionRow) []string { return []string{r.Key} },
		summary: func(r actionRow) (string, string, time.Time) {
			return fmt.Sprintf("%s on %s %s", r.Kind, r.ObjectKind, r.ObjectID), r.Status, r.RecordedAt
		},
		record: func(r actionRow) querykind.Record {
			return querykind.Record{
				"key": r.Key, "seq": r.Seq, "project": r.Project, "kind": r.Kind, "object_kind": r.ObjectKind,
				"object_id": r.ObjectID, "advancing": r.Advancing, "purpose": r.Purpose, "payload": r.Payload,
				"status": r.Status, "tries": r.Tries, "failures": r.Failures, "started_failures": r.StartedFailures,
				"counted": r.Counted, "attempts": r.Attempts,
				"recorded_at": timeText(r.RecordedAt), "started_at": optionalTimeText(r.StartedAt),
				"next_try_at": optionalTimeText(r.NextTryAt), "first_failure_at": optionalTimeText(r.FirstFailureAt),
				"finished_at": optionalTimeText(r.FinishedAt), "last_error": r.LastError, "cause": r.Cause,
				"result": r.Result, "advancing_count": int64(0),
			}
		},
		children: func(db *gorm.DB, r actionRow, rec querykind.Record) error {
			rows, err := childRows[actionSequenceRow](db, "flow_action_sequences", "count",
				"project_id = ? AND object_kind = ? AND object_id = ?", r.Project, r.ObjectKind, r.ObjectID)
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				rec["advancing_count"] = rows[0].Count
			}
			return nil
		},
	}
}
