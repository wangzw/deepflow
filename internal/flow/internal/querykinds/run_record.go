package querykinds

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type runRecordRow struct {
	tenant.Model
	Project        string `gorm:"column:project_id"`
	ObjectKind     string
	ObjectID       string
	SessionKind    string
	RunID          string
	ProcessedRunID string
	RecordedAt     time.Time
}

func runRecordKind() querykind.Kind {
	return table[runRecordRow]{
		name: "flow.run_record",
		description: "The engine's record of the runs of each role's sessions on each unit, task and " +
			"cross-project report: the current run and the last run whose outcome it processed.",
		tables: []string{"flow_run_records"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "object_kind", Type: querykind.FieldString, Description: "unit, task or report"},
			{Name: "object_id", Type: querykind.FieldID, Description: "the object"},
			{Name: "session_kind", Type: querykind.FieldString, Description: "kind of the sessions whose runs it records"},
			{
				Name: "run", Type: querykind.FieldID,
				Description: "run whose start's result the engine processed and whose outcome it has not, empty for none",
			},
			{Name: "processed_run", Type: querykind.FieldID, Description: "last run whose outcome the engine processed"},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "time of its last change"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			textFilter("object_kind", "object_kind", "kind of the object", []string{
				string(flow.ObjectUnit), string(flow.ObjectTask), string(flow.ObjectReport),
			}),
			idFilter("object", "object_id", "the object"),
			textFilter("session_kind", "session_kind", "kind of the sessions", nil),
			nonEmptyFilter("current", "run_id", "whether a run is current"),
		},
		key: []keyColumn{textKey("project_id"), textKey("object_kind"), textKey("object_id"), textKey("session_kind")},
		keyOf: func(r runRecordRow) []string {
			return []string{r.Project, r.ObjectKind, r.ObjectID, r.SessionKind}
		},
		summary: func(r runRecordRow) (string, string, time.Time) {
			status := "idle"
			if r.RunID != "" {
				status = "running"
			}
			return r.SessionKind + " of " + r.ObjectKind + " " + r.ObjectID, status, r.RecordedAt
		},
		record: func(r runRecordRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "object_kind": r.ObjectKind, "object_id": r.ObjectID,
				"session_kind": r.SessionKind, "run": r.RunID, "processed_run": r.ProcessedRunID,
				"recorded_at": timeText(r.RecordedAt),
			}
		},
	}
}
