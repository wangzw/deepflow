package querykinds

import (
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

type grantRow struct {
	tenant.Model
	ID            string
	Project       string `gorm:"column:project_id"`
	No            int64
	Words         string
	Scope         string
	ExpiresAt     *time.Time
	Credentials   any `gorm:"serializer:json"`
	Source        string
	Pending       string `gorm:"column:pending_id"`
	Control       string
	GrantedAt     time.Time
	RevokedAt     *time.Time
	RevokeControl string
}

func grantKind() querykind.Kind {
	return table[grantRow]{
		name:        "flow.grant",
		description: "Grants of projects, expired and revoked ones included; credentials are names, never values.",
		tables:      []string{"flow_grants"},
		fields: []querykind.Field{
			{Name: "grant", Type: querykind.FieldID, Description: "the grant's own identifier, empty on a row stored before grants had one"},
			{Name: "project", Type: querykind.FieldID, Description: "project"},
			{Name: "no", Type: querykind.FieldInteger, Description: "place in the project's display order"},
			{Name: "words", Type: querykind.FieldText, Description: "the user's words"},
			{Name: "scope", Type: querykind.FieldText, Description: "what the grant covers"},
			{Name: "expires_at", Type: querykind.FieldTime, Description: "expiry time, null while it holds until revoked"},
			{Name: "credentials", Type: querykind.FieldList, Description: "names of the credentials granted"},
			{Name: "source", Type: querykind.FieldString, Description: "whether the user granted it or it answers a pending item"},
			{Name: "pending", Type: querykind.FieldID, Description: "pending item the grant answers"},
			{Name: "control", Type: querykind.FieldString, Description: "control that gave it"},
			{Name: "granted_at", Type: querykind.FieldTime, Description: "time it was given"},
			{Name: "revoked_at", Type: querykind.FieldTime, Description: "revocation time, null while not revoked"},
			{Name: "revoke_control", Type: querykind.FieldString, Description: "control that revoked it"},
		},
		filters: []filter{
			idFilter("project", "project_id", "project"),
			setFilter("revoked", "revoked_at", "whether the grant was revoked"),
			textFilter("source", "source", "whether the user granted it or it answers a pending item", []string{"user", "pending"}),
		},
		key:   []keyColumn{textKey("project_id"), intKey("no")},
		ownID: "id",
		keyOf: func(r grantRow) []string { return projectNumber(r.Project, r.No) },
		summary: func(r grantRow) (string, string, time.Time) {
			status := "granted"
			if r.RevokedAt != nil {
				status = "revoked"
			}
			return brief(r.Words), status, r.GrantedAt
		},
		record: func(r grantRow) querykind.Record {
			return querykind.Record{
				"grant": r.ID, "project": r.Project, "no": r.No, "words": r.Words, "scope": r.Scope,
				"expires_at": optionalTimeText(r.ExpiresAt), "credentials": r.Credentials, "source": r.Source,
				"pending": r.Pending, "control": r.Control, "granted_at": timeText(r.GrantedAt),
				"revoked_at": optionalTimeText(r.RevokedAt), "revoke_control": r.RevokeControl,
			}
		},
	}
}

// projectNumber is the key of a table keyed by project and number.
func projectNumber(project string, no int64) []string {
	return []string{project, fmt.Sprint(no)}
}
