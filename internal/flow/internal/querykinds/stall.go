package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type stallRow struct {
	tenant.Model
	Project        string `gorm:"column:project_id"`
	No             int64
	Key            string
	Kind           string
	ObjectKind     string
	ObjectID       string
	RunID          string
	Situation      string
	Deferred       any `gorm:"serializer:json"`
	Affected       any `gorm:"serializer:json"`
	StopsDispatch  bool
	DispatchReason string
	Detail         string
	RecordedAt     time.Time
	ClearedAt      *time.Time
}

func stallKind() querykind.Kind {
	return table[stallRow]{
		name:        "flow.stall",
		description: "Stalls the engine recorded, cleared ones included.",
		tables:      []string{"flow_stalls"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the stall in its project"},
			{Name: "key", Type: querykind.FieldString, Description: "identity of the situation among the present stalls"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the stall"},
			{Name: "object_kind", Type: querykind.FieldString, Description: "kind of the object that stalls"},
			{Name: "object_id", Type: querykind.FieldID, Description: "the object that stalls"},
			{Name: "run", Type: querykind.FieldID, Description: "the run that stalls"},
			{Name: "situation", Type: querykind.FieldText, Description: "the situation that stalls"},
			{Name: "deferred", Type: querykind.FieldObject, Description: "the input that waits, for a deferred input"},
			{Name: "affected", Type: querykind.FieldList, Description: "items the stall affects"},
			{Name: "stops_dispatch", Type: querykind.FieldBoolean, Description: "whether the stall stops dispatch"},
			{Name: "dispatch_reason", Type: querykind.FieldString, Description: "reason of the dispatch stop"},
			{Name: "detail", Type: querykind.FieldText, Description: "detail of the stall"},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "time the stall was recorded"},
			{Name: "cleared_at", Type: querykind.FieldTime, Description: "time it was cleared, null while it stands"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("kind", "kind", "kind of the stall", []string{
				string(flow.StallDispatchStop), string(flow.StallRunSilent), string(flow.StallRunNotStopping),
				string(flow.StallAssistantInvalid), string(flow.StallDeferredInput), string(flow.StallRetryLimit),
				string(flow.StallNoValidResult), string(flow.StallImpossible), string(flow.StallTrainRefused),
				string(flow.StallPlanCopyMismatch), string(flow.StallSandboxRebuildFailed),
			}),
			idFilter("object", "object_id", "the object that stalls"),
			unsetFilter("open", "cleared_at", "whether the stall stands"),
			boolFilter("stops_dispatch", "stops_dispatch", "whether the stall stops dispatch"),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r stallRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r stallRow) (string, string, time.Time) {
			status := "open"
			if r.ClearedAt != nil {
				status = "cleared"
			}
			return fmt.Sprintf("%s of %s", r.Kind, projectLabel(r.Project)), status, r.RecordedAt
		},
		record: func(r stallRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "key": r.Key, "kind": r.Kind, "object_kind": r.ObjectKind,
				"object_id": r.ObjectID, "run": r.RunID, "situation": r.Situation, "deferred": r.Deferred,
				"affected": r.Affected, "stops_dispatch": r.StopsDispatch, "dispatch_reason": r.DispatchReason,
				"detail": r.Detail, "recorded_at": timeText(r.RecordedAt), "cleared_at": optionalTimeText(r.ClearedAt),
			}
		},
	}
}
