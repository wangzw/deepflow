package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type queueItemRow struct {
	tenant.Model
	Project        string `gorm:"column:project_id"`
	No             int64
	OwnerKind      string
	OwnerID        string
	Box            string
	Category       string
	Kind           string
	Origin         any `gorm:"serializer:json"`
	Units          any `gorm:"serializer:json"`
	AwaitQuestions any `gorm:"serializer:json"`
	AwaitPendings  any `gorm:"serializer:json"`
	HeldReason     string
	Dependency     any `gorm:"serializer:json"`
	Payload        any `gorm:"serializer:json"`
	CreatedAt      time.Time
	TakenRunID     string
	TakenAt        *time.Time
	SettledAt      *time.Time
	Settled        string
}

func queueItemKind() querykind.Kind {
	return table[queueItemRow]{
		name:        "flow.queue_item",
		description: "Items in the queues and mailboxes of sessions, settled ones included.",
		tables:      []string{"flow_queue_items"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the item in its project"},
			{Name: "owner_kind", Type: querykind.FieldString, Description: "kind of the owner: task, unit or session"},
			{Name: "owner_id", Type: querykind.FieldID, Description: "the task, unit or session the item belongs to"},
			{Name: "box", Type: querykind.FieldString, Description: "queue or mailbox the item is in"},
			{Name: "category", Type: querykind.FieldString, Description: "queue class of the item"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the item"},
			{Name: "origin", Type: querykind.FieldObject, Description: "the input the item came from"},
			{Name: "units", Type: querykind.FieldList, Description: "units the item concerns"},
			{Name: "await_questions", Type: querykind.FieldList, Description: "questions the item waits for"},
			{Name: "await_pendings", Type: querykind.FieldList, Description: "pending items the item waits for"},
			{Name: "held_reason", Type: querykind.FieldText, Description: "why the item is held"},
			{Name: "dependency", Type: querykind.FieldObject, Description: "the dependency the item waits for"},
			{Name: "payload", Type: querykind.FieldObject, Description: "content of the item"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the item was added"},
			{Name: "taken_run", Type: querykind.FieldID, Description: "the run the item was handed to"},
			{Name: "taken_at", Type: querykind.FieldTime, Description: "time it was handed to a run"},
			{Name: "settled_at", Type: querykind.FieldTime, Description: "time it was settled, null while open"},
			{Name: "settled", Type: querykind.FieldString, Description: "how it left: concluded, withdrawn or delivered"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("owner_kind", "owner_kind", "kind of the owner", nil),
			idFilter("owner", "owner_id", "the task, unit or session the item belongs to"),
			textFilter("box", "box", "queue or mailbox the item is in", nil),
			textFilter("category", "category", "queue class of the item", nil),
			textFilter("kind", "kind", "kind of the item", nil),
			unsetFilter("open", "settled_at", "whether the item is not settled"),
			textFilter("settled", "settled", "how the item left", nil),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r queueItemRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r queueItemRow) (string, string, time.Time) {
			status := r.Settled
			if r.SettledAt == nil {
				status = "open"
			}
			return fmt.Sprintf("%s in %s", r.Kind, r.Box), status, r.CreatedAt
		},
		record: func(r queueItemRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "owner_kind": r.OwnerKind, "owner_id": r.OwnerID, "box": r.Box,
				"category": r.Category, "kind": r.Kind, "origin": r.Origin, "units": r.Units,
				"await_questions": r.AwaitQuestions, "await_pendings": r.AwaitPendings, "held_reason": r.HeldReason,
				"dependency": r.Dependency, "payload": r.Payload, "created_at": timeText(r.CreatedAt),
				"taken_run": r.TakenRunID, "taken_at": optionalTimeText(r.TakenAt),
				"settled_at": optionalTimeText(r.SettledAt), "settled": r.Settled,
			}
		},
	}
}

type deliveryRow struct {
	tenant.Model
	Project       string `gorm:"column:project_id"`
	Kind          string
	Ref           string
	SessionID     string
	ItemID        string
	Status        string
	HeldFor       any `gorm:"serializer:json"`
	ReleasedAt    *time.Time
	DeliveredRun  string `gorm:"column:delivered_run_id"`
	DeliveredAt   *time.Time
	ReplyText     string
	ReplyBy       string
	ReplyRun      string
	ReplyAt       *time.Time
	ReplyPosition int64
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

func deliveryKind() querykind.Kind {
	return table[deliveryRow]{
		name:        "flow.delivery",
		description: "Delivery state of each question, answer and user's words to a session, with the reply to the words.",
		tables:      []string{"flow_deliveries"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "kind", Type: querykind.FieldString, Description: "question, answer or words"},
			{Name: "ref", Type: querykind.FieldString, Description: "question id, or the id of the control that told the words"},
			{Name: "session", Type: querykind.FieldID, Description: "the session it is delivered to"},
			{Name: "item", Type: querykind.FieldID, Description: "the queue item that carries it"},
			{Name: "status", Type: querykind.FieldString, Description: "delivery status"},
			{Name: "held_for", Type: querykind.FieldObject, Description: "the plan change an answer waits for"},
			{Name: "released_at", Type: querykind.FieldTime, Description: "time the answering project's line released it"},
			{Name: "delivered_run", Type: querykind.FieldID, Description: "the run it was delivered to"},
			{Name: "delivered_at", Type: querykind.FieldTime, Description: "time it was delivered"},
			{Name: "reply_text", Type: querykind.FieldText, Description: "the reply to the words"},
			{Name: "reply_by", Type: querykind.FieldString, Description: "who replied: the session or the engine in its place"},
			{Name: "reply_run", Type: querykind.FieldID, Description: "the run that replied"},
			{Name: "reply_at", Type: querykind.FieldTime, Description: "time of the reply, null without one"},
			{Name: "reply_position", Type: querykind.FieldInteger, Description: "commit-ordered position of the reply in the tenant"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the delivery was recorded"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "time of its last change"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("kind", "kind", "question, answer or words", nil),
			idFilter("session", "session_id", "the session it is delivered to"),
			idFilter("item", "item_id", "the queue item that carries it"),
			textFilter("status", "status", "delivery status", nil),
			setFilter("replied", "reply_at", "whether the words have a reply"),
		},
		key:   []keyColumn{textKey("project_id"), textKey("kind"), textKey("ref")},
		keyOf: func(r deliveryRow) []string { return []string{r.Project, r.Kind, r.Ref} },
		summary: func(r deliveryRow) (string, string, time.Time) {
			return r.Kind + " " + r.Ref, r.Status, r.UpdatedAt
		},
		record: func(r deliveryRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "kind": r.Kind, "ref": r.Ref, "session": r.SessionID, "item": r.ItemID,
				"status": r.Status, "held_for": r.HeldFor, "released_at": optionalTimeText(r.ReleasedAt),
				"delivered_run": r.DeliveredRun, "delivered_at": optionalTimeText(r.DeliveredAt),
				"reply_text": r.ReplyText, "reply_by": r.ReplyBy, "reply_run": r.ReplyRun,
				"reply_at": optionalTimeText(r.ReplyAt), "reply_position": r.ReplyPosition,
				"created_at": timeText(r.CreatedAt), "updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}
