package querykinds

import (
	"strings"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type requirementRow struct {
	tenant.Model
	ID              string
	Project         string `gorm:"column:project_id"`
	Words           string
	Statement       string
	DesignDoc       string
	TargetBranch    string
	Completion      string
	Conversation    string `gorm:"column:conversation_id"`
	Control         string
	SubmittedAt     time.Time
	WithdrawnAt     *time.Time
	WithdrawControl string
}

func requirementKind() querykind.Kind {
	return table[requirementRow]{
		name:        "flow.requirement",
		description: "Requirements submitted to projects, withdrawn ones included.",
		tables:      []string{"flow_requirements"},
		fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "project the requirement belongs to"},
			{Name: "words", Type: querykind.FieldText, Description: "the user's words"},
			{Name: "statement", Type: querykind.FieldText, Description: "statement of the requirement"},
			{Name: "design_doc", Type: querykind.FieldString, Description: "design document"},
			{Name: "target_branch", Type: querykind.FieldString, Description: "target branch"},
			{Name: "completion", Type: querykind.FieldText, Description: "completion criteria"},
			{Name: "conversation", Type: querykind.FieldID, Description: "conversation the requirement came from"},
			{Name: "control", Type: querykind.FieldString, Description: "control that submitted it"},
			{Name: "submitted_at", Type: querykind.FieldTime, Description: "submission time"},
			{Name: "withdrawn_at", Type: querykind.FieldTime, Description: "withdrawal time, null while not withdrawn"},
			{Name: "withdraw_control", Type: querykind.FieldString, Description: "control that withdrew it"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project the requirement belongs to"),
			setFilter("withdrawn", "withdrawn_at", "whether the requirement was withdrawn"),
		},
		key:   []keyColumn{textKey("id")},
		keyOf: func(r requirementRow) []string { return []string{r.ID} },
		summary: func(r requirementRow) (string, string, time.Time) {
			status := "submitted"
			if r.WithdrawnAt != nil {
				status = "withdrawn"
			}
			return brief(r.Words), status, r.SubmittedAt
		},
		record: func(r requirementRow) querykind.Record {
			return querykind.Record{
				"project": r.Project, "words": r.Words, "statement": r.Statement, "design_doc": r.DesignDoc,
				"target_branch": r.TargetBranch, "completion": r.Completion, "conversation": r.Conversation,
				"control": r.Control, "submitted_at": timeText(r.SubmittedAt),
				"withdrawn_at": optionalTimeText(r.WithdrawnAt), "withdraw_control": r.WithdrawControl,
			}
		},
	}
}

// brief returns the first line of s, cut to 80 runes.
func brief(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	if r := []rune(line); len(r) > 80 {
		return string(r[:80]) + "..."
	}
	return line
}
