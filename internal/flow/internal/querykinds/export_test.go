package querykinds

import (
	"fmt"
	"strconv"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// EncodeCursor lets the external tests forge a cursor.
var EncodeCursor = encodeCursor

type policyTestRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	Document  any    `gorm:"serializer:json"`
	Control   string
	UpdatedAt time.Time
}

type pauseTestRow struct {
	tenant.Model
	Project   string `gorm:"column:project_id"`
	No        int64
	StartedAt time.Time
	EndedAt   *time.Time
}

type worktreeTestRow struct {
	tenant.Model
	Unit        string `gorm:"column:unit_id"`
	Ready       bool
	StartSource string
	PreparedAt  *time.Time
	UpdatedAt   time.Time
}

// PolicyTestKind is a table kind over flow_policies, keyed by project, whose
// Get reads the numbers of the project's pauses as a child table.
var PolicyTestKind querykind.Kind = table[policyTestRow]{
	name:        "flow.policy_test",
	description: "Project policies, for the tests of the table kind.",
	tables:      []string{"flow_policies", "flow_project_pauses"},
	fields: []querykind.Field{
		{Name: "project", Type: querykind.FieldID, Description: "project"},
		{Name: "document", Type: querykind.FieldObject, Description: "policy document"},
		{Name: "control", Type: querykind.FieldString, Description: "control that set the policy"},
		{Name: "updated_at", Type: querykind.FieldTime, Description: "update time"},
		{Name: "pauses", Type: querykind.FieldList, Description: "numbers of the project's pauses"},
	},
	filters: []filter{idFilter("project", "project_id", "project")},
	key:     []keyColumn{textKey("project_id")},
	keyOf:   func(r policyTestRow) []string { return []string{r.Project} },
	summary: func(r policyTestRow) (string, string, time.Time) {
		return "policy of " + r.Project, r.Control, r.UpdatedAt
	},
	record: func(r policyTestRow) querykind.Record {
		return querykind.Record{
			"project": r.Project, "document": r.Document, "control": r.Control, "updated_at": timeText(r.UpdatedAt),
		}
	},
	children: func(db *gorm.DB, r policyTestRow, rec querykind.Record) error {
		pauses, err := childRows[pauseTestRow](db, "flow_project_pauses", "no", "project_id = ?", r.Project)
		if err != nil {
			return err
		}
		nos := make([]int64, len(pauses))
		for i, p := range pauses {
			nos[i] = p.No
		}
		rec["pauses"] = nos
		return nil
	},
}

// PauseTestKind is a table kind over flow_project_pauses, keyed by project
// and number.
var PauseTestKind querykind.Kind = table[pauseTestRow]{
	name:        "flow.pause_test",
	description: "Project pauses, for the tests of a key with an integer column.",
	tables:      []string{"flow_project_pauses"},
	fields: []querykind.Field{
		{Name: "project", Type: querykind.FieldID, Description: "project"},
		{Name: "no", Type: querykind.FieldInteger, Description: "number of the pause in its project"},
		{Name: "started_at", Type: querykind.FieldTime, Description: "start time"},
		{Name: "ended_at", Type: querykind.FieldTime, Description: "end time, null while the pause lasts"},
	},
	key:   []keyColumn{textKey("project_id"), intKey("no")},
	keyOf: func(r pauseTestRow) []string { return []string{r.Project, strconv.FormatInt(r.No, 10)} },
	summary: func(r pauseTestRow) (string, string, time.Time) {
		status := "open"
		if r.EndedAt != nil {
			status = "ended"
		}
		return fmt.Sprintf("pause %d of %s", r.No, r.Project), status, r.StartedAt
	},
	record: func(r pauseTestRow) querykind.Record {
		return querykind.Record{
			"project": r.Project, "no": r.No, "started_at": timeText(r.StartedAt), "ended_at": optionalTimeText(r.EndedAt),
		}
	},
}

// WorktreeTestKind is a table kind over flow_worktrees with a filter of
// every condition.
var WorktreeTestKind querykind.Kind = table[worktreeTestRow]{
	name:        "flow.worktree_test",
	description: "Unit worktrees, for the tests of the filter conditions.",
	tables:      []string{"flow_worktrees"},
	fields: []querykind.Field{
		{Name: "ready", Type: querykind.FieldBoolean, Description: "whether the worktree is ready"},
		{Name: "start_source", Type: querykind.FieldString, Description: "what the branch starts from"},
		{Name: "prepared_at", Type: querykind.FieldTime, Description: "preparation time"},
		{Name: "updated_at", Type: querykind.FieldTime, Description: "update time"},
	},
	filters: []filter{
		idFilter("unit", "unit_id", "unit"),
		textFilter("start_source", "start_source", "what the branch starts from", []string{"target", "unit"}),
		boolFilter("ready", "ready", "whether the worktree is ready"),
		setFilter("prepared", "prepared_at", "whether the worktree was prepared"),
		unsetFilter("unprepared", "prepared_at", "whether the worktree was not prepared"),
		sinceFilter("updated_since", "updated_at", "updated at or after"),
		beforeFilter("updated_before", "updated_at", "updated before"),
	},
	key:   []keyColumn{textKey("unit_id")},
	keyOf: func(r worktreeTestRow) []string { return []string{r.Unit} },
	summary: func(r worktreeTestRow) (string, string, time.Time) {
		return "worktree of " + r.Unit, r.StartSource, r.UpdatedAt
	},
	record: func(r worktreeTestRow) querykind.Record {
		return querykind.Record{
			"ready": r.Ready, "start_source": r.StartSource,
			"prepared_at": optionalTimeText(r.PreparedAt), "updated_at": timeText(r.UpdatedAt),
		}
	},
}
