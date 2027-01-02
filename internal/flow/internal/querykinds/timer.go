package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type timerRow struct {
	tenant.Model
	Project    string `gorm:"column:project_id"`
	Key        string
	Kind       string
	ObjectKind string
	ObjectID   string
	DueAt      time.Time
	Payload    any `gorm:"serializer:json"`
	CreatedAt  time.Time
}

func timerKind() querykind.Kind {
	return table[timerRow]{
		name:        "flow.timer",
		description: "Timers the engine has set and not yet fired.",
		tables:      []string{"flow_timers"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "key", Type: querykind.FieldString, Description: "key of the timer in its project"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the timer"},
			{Name: "object_kind", Type: querykind.FieldString, Description: "kind of the object the timer is about"},
			{Name: "object_id", Type: querykind.FieldID, Description: "the object the timer is about"},
			{Name: "due_at", Type: querykind.FieldTime, Description: "time the timer fires"},
			{Name: "payload", Type: querykind.FieldObject, Description: "content of the timer"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the timer was set"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("kind", "kind", "kind of the timer", nil),
			textFilter("object_kind", "object_kind", "kind of the object the timer is about", nil),
			beforeFilter("due_before", "due_at", "timers that fire before the time"),
		},
		key:   []keyColumn{textKey("project_id"), textKey("key")},
		keyOf: func(r timerRow) []string { return []string{r.Project, r.Key} },
		summary: func(r timerRow) (string, string, time.Time) {
			return fmt.Sprintf("%s of %s", r.Key, projectLabel(r.Project)), "", r.DueAt
		},
		record: func(r timerRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "key": r.Key, "kind": r.Kind, "object_kind": r.ObjectKind,
				"object_id": r.ObjectID, "due_at": timeText(r.DueAt), "payload": r.Payload,
				"created_at": timeText(r.CreatedAt),
			}
		},
	}
}
