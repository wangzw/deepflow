package store

import (
	"context"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Identify finds a run by its identifier across tenants; ctx need not carry a
// tenant, and a tenant it carries does not change the result. Error:
// agent.ErrUnknownRun.
func (s *Store) Identify(ctx context.Context, run ids.RunID) (agent.Caller, error) {
	return s.identify(ctx, "id", string(run), string(run))
}

// IdentifyToken finds a run by the digest of its token, as Identify does. An
// empty digest matches no run.
func (s *Store) IdentifyToken(ctx context.Context, digest string) (agent.Caller, error) {
	if digest == "" {
		return agent.Caller{}, unknown(agent.ErrUnknownRun, "no token digest")
	}
	return s.identify(ctx, "token_digest", digest, "token")
}

// callerRow is the result of the identification read.
type callerRow struct {
	TenantID       tenant.ID
	RunID          ids.RunID
	SessionID      ids.SessionID
	Kind           agent.SessionKind
	ProjectID      ids.ProjectID
	ItemID         ids.ItemID
	SubmissionID   ids.SubmissionID
	ReportID       ids.ReportID
	ConversationID ids.ConversationID
	Live           bool
}

// identify reads, under tenant.CrossTenant, the run whose column holds value
// with its session. label names the value in the error, which never repeats a
// digest. Nothing is written under that mark.
func (s *Store) identify(ctx context.Context, column, value, label string) (agent.Caller, error) {
	var found []callerRow
	err := dbtx.ReadOnly(tenant.CrossTenant(ctx), s.handle, nil, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT r.tenant_id AS tenant_id, r.id AS run_id, r.session_id AS session_id, s.kind AS kind,
    s.project_id AS project_id, s.item_id AS item_id, s.submission_id AS submission_id, s.report_id AS report_id,
    s.conversation_id AS conversation_id, r.outcome_kind IS NULL AS live
FROM agent_runs r JOIN agent_sessions s ON s.tenant_id = r.tenant_id AND s.id = r.session_id
WHERE r.`+column+` = ? LIMIT 1`, value).Scan(&found).Error
	})
	if err != nil {
		return agent.Caller{}, err
	}
	if len(found) == 0 {
		return agent.Caller{}, unknown(agent.ErrUnknownRun, label)
	}
	r := found[0]
	return agent.Caller{
		Tenant: r.TenantID, Run: r.RunID, Session: r.SessionID, Kind: r.Kind, Live: r.Live,
		Owner: agent.Owner{
			Project: r.ProjectID, Item: r.ItemID, Submission: r.SubmissionID,
			Report: r.ReportID, Conversation: r.ConversationID,
		},
	}, nil
}
