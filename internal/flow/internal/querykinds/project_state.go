package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

type policyRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	Document  any    `gorm:"serializer:json"`
	Control   string
	UpdatedAt time.Time
}

func policyKind() querykind.Kind {
	return table[policyRow]{
		name:        "flow.policy",
		description: "The policy document of each project.",
		tables:      []string{"flow_policies"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "document", Type: querykind.FieldObject, Description: "policy document"},
			{Name: "control", Type: querykind.FieldString, Description: "control that set the policy"},
			{Name: "updated_at", Type: querykind.FieldTime, Description: "update time"},
		},
		filters: []filter{idFilter("project", "project_id", "project")},
		key:     []keyColumn{textKey("project_id")},
		keyOf:   func(r policyRow) []string { return []string{r.Project} },
		summary: func(r policyRow) (string, string, time.Time) {
			return "policy of " + r.Project, "", r.UpdatedAt
		},
		record: func(r policyRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "document": r.Document, "control": r.Control,
				"updated_at": timeText(r.UpdatedAt),
			}
		},
	}
}

type pauseRow struct {
	tenant.Model
	Project       string `gorm:"column:project_id"`
	No            int64
	StartedAt     time.Time
	EndedAt       *time.Time
	PauseControl  string
	ResumeControl string
}

func pauseKind() querykind.Kind {
	return table[pauseRow]{
		name:        "flow.pause",
		description: "Pauses of projects by the user, ended ones included.",
		tables:      []string{"flow_project_pauses"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the pause in its project"},
			{Name: "started_at", Type: querykind.FieldTime, Description: "start time"},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "end time, null while the pause lasts"},
			{Name: "pause_control", Type: querykind.FieldString, Description: "control that paused the project"},
			{Name: "resume_control", Type: querykind.FieldString, Description: "control that resumed it"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			unsetFilter("open", "ended_at", "whether the pause lasts"),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r pauseRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r pauseRow) (string, string, time.Time) {
			return fmt.Sprintf("pause %d of %s", r.No, r.Project), periodStatus(r.EndedAt), r.StartedAt
		},
		record: func(r pauseRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "started_at": timeText(r.StartedAt),
				"ended_at": optionalTimeText(r.EndedAt), "pause_control": r.PauseControl,
				"resume_control": r.ResumeControl,
			}
		},
	}
}

type dispatchStopRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	No        int64
	Reason    string
	StartedAt time.Time
	EndedAt   *time.Time
	NextTryAt *time.Time
	ResetAt   *time.Time
	Detail    string
	TrialKind string
	TrialID   string
	TrialAt   *time.Time
}

func dispatchStopKind() querykind.Kind {
	return table[dispatchStopRow]{
		name:        "flow.dispatch_stop",
		description: "Stops of dispatching in projects, one per reason, ended ones included.",
		tables:      []string{"flow_dispatch_stops"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the stop in its project"},
			{Name: "reason", Type: querykind.FieldString, Description: "why dispatch stopped"},
			{Name: "started_at", Type: querykind.FieldTime, Description: "start time"},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "end time, null while the stop lasts"},
			{Name: "next_try_at", Type: querykind.FieldTime, Description: "time of the next try"},
			{Name: "reset_at", Type: querykind.FieldTime, Description: "reset time a rate-limit error gave"},
			{Name: "detail", Type: querykind.FieldText, Description: "detail of the stop"},
			{
				Name: "trial_kind", Type: querykind.FieldString,
				Description: "kind of the object the latest retry dispatched, empty before the first retry",
			},
			{Name: "trial_id", Type: querykind.FieldID, Description: "the object the latest retry dispatched"},
			{Name: "trial_at", Type: querykind.FieldTime, Description: "time the latest retry dispatched it"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			textFilter("reason", "reason", "why dispatch stopped", []string{
				string(flow.DispatchStopLoginExpired), string(flow.DispatchStopUsageLimit),
				string(flow.DispatchStopPlatformToken), string(flow.DispatchStopSandboxBackend),
			}),
			unsetFilter("open", "ended_at", "whether the stop lasts"),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r dispatchStopRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r dispatchStopRow) (string, string, time.Time) {
			return fmt.Sprintf("%s stop %d of %s", r.Reason, r.No, r.Project), periodStatus(r.EndedAt), r.StartedAt
		},
		record: func(r dispatchStopRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "reason": r.Reason, "started_at": timeText(r.StartedAt),
				"ended_at": optionalTimeText(r.EndedAt), "next_try_at": optionalTimeText(r.NextTryAt),
				"reset_at": optionalTimeText(r.ResetAt), "detail": r.Detail, "trial_kind": r.TrialKind,
				"trial_id": r.TrialID, "trial_at": optionalTimeText(r.TrialAt),
			}
		},
	}
}

// periodStatus is the status of a period that lasts until ended.
func periodStatus(ended *time.Time) string {
	if ended == nil {
		return "open"
	}
	return "ended"
}
