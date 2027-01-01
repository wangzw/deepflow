package store

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// The row types are the GORM models of the tables. SessionRow.CreatedAt turns
// off GORM's creation time, which would fill a zero value from GORM's own
// clock. A nil time is NULL. Empty text in an identifier or name column means
// none.

// SessionRow is a row of agent_sessions.
type SessionRow struct {
	tenant.Model
	ID ids.SessionID `gorm:"primaryKey"`
	// StartKey is the key of the Start call that created the session.
	StartKey       ids.IdempotencyKey
	Kind           agent.SessionKind
	ProjectID      ids.ProjectID
	ItemID         ids.ItemID
	SubmissionID   ids.SubmissionID
	ReportID       ids.ReportID
	ConversationID ids.ConversationID
	State          agent.SessionState
	SandboxID      ids.SandboxID
	Launch         *port.LaunchConfig `gorm:"serializer:json"`
	BriefVersion   string
	CreatedAt      time.Time `gorm:"autoCreateTime:false"`
	EndedAt        *time.Time
}

// TableName returns the table of the row type.
func (SessionRow) TableName() string { return "agent_sessions" }

// RunRow is a row of agent_runs.
type RunRow struct {
	tenant.Model
	ID        ids.RunID `gorm:"primaryKey"`
	SessionID ids.SessionID
	// IdempotencyKey is empty once a not-started run released it.
	IdempotencyKey  ids.IdempotencyKey
	Message         string
	CommandLine     []string `gorm:"serializer:json"`
	AllowedKinds    []string `gorm:"serializer:json"`
	Credentials     []string `gorm:"serializer:json"`
	FreshTranscript bool
	EndedArchitect  agent.EndedArchitectMode
	CommandID       ids.CommandID
	UnknownReason   string
	StartedAt       time.Time
	EndedAt         *time.Time
	StopRequestedAt *time.Time
	Interrupted     bool
	// TerminatedByUser is set when the run was terminated on request.
	TerminatedByUser bool
	OutcomeKind      *agent.OutcomeKind
	Outcome          *agent.Outcome `gorm:"serializer:json"`
	// ModelName is the model the run used.
	ModelName string `gorm:"column:model"`
	// EndValueCost is the cost of the end value, NULL without an end value.
	EndValueCost   *money.MicroUSD
	EndValueNoCost bool
	// EndValueMissing is why there is no end value: not_left or unreadable.
	EndValueMissing string
	// UsageCost is the cost of the run's usage; the usage exists when
	// UsageSource is set.
	UsageCost        *money.MicroUSD
	UsageNoCost      bool
	UsageSource      agent.UsageSource
	UsagePossiblyLow bool
	// TokenDigest is the digest of the run's token, never the token.
	TokenDigest string
}

// TableName returns the table of the row type.
func (RunRow) TableName() string { return "agent_runs" }

// The roles of a usage row: the run's end value, and the run's usage.
const (
	UsageRoleEnd   = "end"
	UsageRoleUsage = "usage"
)

// RunModelUsageRow is a row of agent_run_model_usage.
type RunModelUsageRow struct {
	tenant.Model
	RunID            ids.RunID `gorm:"primaryKey"`
	Role             string    `gorm:"primaryKey"`
	ModelName        string    `gorm:"column:model;primaryKey"`
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
}

// TableName returns the table of the row type.
func (RunModelUsageRow) TableName() string { return "agent_run_model_usage" }

// InputMessageRow is a row of agent_input_messages.
type InputMessageRow struct {
	tenant.Model
	RunID ids.RunID       `gorm:"primaryKey"`
	ID    agent.MessageID `gorm:"primaryKey"`
	// Seq counts the registrations within the run from 1.
	Seq         int64
	Purpose     agent.MessagePurpose
	Text        string
	WrittenAt   *time.Time
	ConfirmedAt *time.Time
}

// TableName returns the table of the row type.
func (InputMessageRow) TableName() string { return "agent_input_messages" }

// QuestionRow is a row of agent_questions. The question is unanswered while
// AnswerSource is empty.
type QuestionRow struct {
	tenant.Model
	ID              agent.QuestionID `gorm:"primaryKey"`
	RunID           ids.RunID
	SessionID       ids.SessionID
	TargetItemID    ids.ItemID
	TargetProjectID ids.ProjectID
	Text            string
	AskedAt         time.Time
	AnswerText      string
	AnswerSource    agent.AnswerSource
	AnswerRunID     ids.RunID
	AnsweredAt      *time.Time
}

// TableName returns the table of the row type.
func (QuestionRow) TableName() string { return "agent_questions" }

// RunChangeRow is a row of agent_run_changes. Rows are only appended.
type RunChangeRow struct {
	tenant.Model
	Stream     agent.ChangeStream `gorm:"primaryKey"`
	Seq        uint64             `gorm:"primaryKey"`
	Kind       agent.ChangeKind
	At         time.Time
	RunID      ids.RunID
	SessionID  ids.SessionID
	QuestionID agent.QuestionID
	MessageID  agent.MessageID
	Purpose    agent.MessagePurpose
	Outcome    *agent.Outcome `gorm:"serializer:json"`
}

// TableName returns the table of the row type.
func (RunChangeRow) TableName() string { return "agent_run_changes" }
