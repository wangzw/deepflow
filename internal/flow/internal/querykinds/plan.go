package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type planBatchRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	No        int64
	TaskID    string
	RunID     string
	Step      string
	Reasons   any `gorm:"serializer:json"`
	CreatedAt time.Time
	SettledAt *time.Time
}

type batchMemberRow struct {
	tenant.Model
	UnitID     string
	Version    int64
	Conclusion string
	Detail     any `gorm:"serializer:json"`
}

func planBatchKind() querykind.Kind {
	return table[planBatchRow]{
		name:        "flow.plan_batch",
		description: "Batches of plan versions taking effect, with each member's plan version and conclusion.",
		tables:      []string{"flow_plan_batches", "flow_plan_batch_members"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the batch in its project"},
			{Name: "task", Type: querykind.FieldID, Description: "the task whose plan the batch carries"},
			{Name: "run", Type: querykind.FieldID, Description: "the run that wrote the plan"},
			{Name: "step", Type: querykind.FieldString, Description: "step the batch has reached"},
			{Name: "reasons", Type: querykind.FieldObject, Description: "why the batch was formed"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the batch was formed"},
			{Name: "settled_at", Type: querykind.FieldTime, Description: "time it was settled, null while open"},
			{Name: "members", Type: querykind.FieldList, Description: "units of the batch in the order stored; Get only"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("task", "task_id", "the task whose plan the batch carries"),
			textFilter("step", "step", "step the batch has reached", nil),
			unsetFilter("open", "settled_at", "whether the batch is not settled"),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r planBatchRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r planBatchRow) (string, string, time.Time) {
			status := "settled"
			if r.SettledAt == nil {
				status = "open"
			}
			return fmt.Sprintf("batch %d of %s", r.No, projectLabel(r.Project)), status, r.CreatedAt
		},
		record: func(r planBatchRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "task": r.TaskID, "run": r.RunID, "step": r.Step,
				"reasons": r.Reasons, "created_at": timeText(r.CreatedAt), "settled_at": optionalTimeText(r.SettledAt),
				"members": []querykind.Record{},
			}
		},
		children: func(db *gorm.DB, r planBatchRow, rec querykind.Record) error {
			rows, err := childRows[batchMemberRow](db, "flow_plan_batch_members", "rowid",
				"project_id = ? AND batch_no = ?", r.Project, r.No)
			if err != nil {
				return err
			}
			members := make([]querykind.Record, len(rows))
			for i, m := range rows {
				members[i] = querykind.Record{
					"unit": m.UnitID, "version": m.Version, "conclusion": m.Conclusion, "detail": m.Detail,
				}
			}
			rec["members"] = members
			return nil
		},
	}
}

type dispatchEntryRow struct {
	tenant.Model
	Project      string `gorm:"column:project_id"`
	No           int64
	Kind         string
	TargetBranch string
	Batches      any `gorm:"serializer:json"`
	SessionID    string
	CreatedAt    time.Time
	StartedAt    *time.Time
	SettledAt    *time.Time
	Outcome      string
}

func dispatchEntryKind() querykind.Kind {
	return table[dispatchEntryRow]{
		name:        "flow.dispatch_entry",
		description: "Entries of the dispatcher queue: waiting, running and settled ones.",
		tables:      []string{"flow_dispatch_queue"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "number of the entry in its project"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the entry"},
			{Name: "target_branch", Type: querykind.FieldString, Description: "target branch the entry is about"},
			{Name: "batches", Type: querykind.FieldList, Description: "numbers of the plan batches the entry compares"},
			{Name: "session", Type: querykind.FieldID, Description: "the session running the entry"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the entry was queued"},
			{Name: "started_at", Type: querykind.FieldTime, Description: "time it started, null while waiting"},
			{Name: "settled_at", Type: querykind.FieldTime, Description: "time it was settled, null while unsettled"},
			{Name: "outcome", Type: querykind.FieldString, Description: "outcome of the entry"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			textFilter("kind", "kind", "kind of the entry", nil),
			textFilter("target_branch", "target_branch", "target branch the entry is about", nil),
			idFilter("session", "session_id", "the session running the entry"),
			setFilter("started", "started_at", "whether the entry has started"),
			unsetFilter("open", "settled_at", "whether the entry is not settled"),
			textFilter("outcome", "outcome", "outcome of the entry", nil),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		keyOf: func(r dispatchEntryRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r dispatchEntryRow) (string, string, time.Time) {
			status := "waiting"
			switch {
			case r.SettledAt != nil:
				status = r.Outcome
			case r.StartedAt != nil:
				status = "running"
			}
			return fmt.Sprintf("%s on %s", r.Kind, r.TargetBranch), status, r.CreatedAt
		},
		record: func(r dispatchEntryRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "no": r.No, "kind": r.Kind, "target_branch": r.TargetBranch,
				"batches": r.Batches, "session": r.SessionID, "created_at": timeText(r.CreatedAt),
				"started_at": optionalTimeText(r.StartedAt), "settled_at": optionalTimeText(r.SettledAt),
				"outcome": r.Outcome,
			}
		},
	}
}

type dispatcherRunRow struct {
	tenant.Model
	Project        string `gorm:"column:project_id"`
	RunID          string
	ProcessedRunID string
	RecordedAt     time.Time
}

func dispatcherRunKind() querykind.Kind {
	return table[dispatcherRunRow]{
		name: "flow.dispatcher_run",
		description: "The dispatcher runs of each project: the run whose outcome is not processed yet " +
			"and the last run whose outcome is.",
		tables: []string{"flow_dispatcher_runs"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{
				Name: "run", Type: querykind.FieldID,
				Description: "the dispatcher run whose start's result is processed and whose outcome is not, empty when none",
			},
			{Name: "processed_run", Type: querykind.FieldID, Description: "the last dispatcher run whose outcome is processed"},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "time the record was written"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			idFilter("run", "run_id", "the dispatcher run whose outcome is not processed yet"),
			idFilter("processed_run", "processed_run_id", "the last dispatcher run whose outcome is processed"),
		},
		key:   []keyColumn{textKey("project_id")},
		keyOf: func(r dispatcherRunRow) []string { return []string{r.Project} },
		summary: func(r dispatcherRunRow) (string, string, time.Time) {
			status := "idle"
			if r.RunID != "" {
				status = "running"
			}
			return "dispatcher runs of " + r.Project, status, r.RecordedAt
		},
		record: func(r dispatcherRunRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "run": r.RunID, "processed_run": r.ProcessedRunID,
				"recorded_at": timeText(r.RecordedAt),
			}
		},
	}
}
