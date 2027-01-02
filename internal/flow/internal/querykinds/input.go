package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type inputRow struct {
	tenant.Model
	Project  string `gorm:"column:project_id"`
	Seq      int64
	Kind     string
	Identity string
	Payload  any `gorm:"serializer:json"`
	At       time.Time
}

func inputKind() querykind.Kind {
	return table[inputRow]{
		name:        "flow.input",
		description: "The engine's own inputs, per project and at the service level.",
		tables:      []string{"flow_inputs"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project, empty at the service level"},
			{Name: "seq", Type: querykind.FieldInteger, Description: "number of the input in its project"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the input"},
			{Name: "identity", Type: querykind.FieldString, Description: "identity of the input, unique within its kind"},
			{Name: "payload", Type: querykind.FieldObject, Description: "content of the input"},
			{Name: "at", Type: querykind.FieldTime, Description: "time the input was added"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			serviceLevelFilter(),
			textFilter("kind", "kind", "kind of the input", nil),
		},
		key:   []keyColumn{textKey("project_id"), intKey("seq")},
		keyOf: func(r inputRow) []string { return projectNumber(r.Project, r.Seq) },
		summary: func(r inputRow) (string, string, time.Time) {
			return fmt.Sprintf("%s %s of %s", r.Kind, r.Identity, projectLabel(r.Project)), "", r.At
		},
		record: func(r inputRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "seq": r.Seq, "kind": r.Kind, "identity": r.Identity,
				"payload": r.Payload, "at": timeText(r.At),
			}
		},
	}
}
