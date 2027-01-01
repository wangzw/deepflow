package runner

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Store is the part of agent's tables the runner uses. Every method has the
// signature and contract of port.Store's method of the same name; the runner
// calls Run, Session and Sessions with a nil tx.
type Store interface {
	Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error)
	Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error)
	Sessions(ctx context.Context, tx *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error)
	RunState(ctx context.Context, run ids.RunID) (port.RunState, error)
	OpenRuns(ctx context.Context) ([]port.RunState, error)
	BeginRun(ctx context.Context, in port.BeginRun) (port.BegunRun, error)

	// SetRunToken stores the digest of the run's token, replacing an earlier
	// one. Error: agent.ErrUnknownRun.
	SetRunToken(ctx context.Context, run ids.RunID, digest string) error

	RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, unknownReason string) error
	RecordNotStarted(ctx context.Context, run ids.RunID, reason agent.NotStartedReason, missing []string, detail string) error
	RecordMessage(ctx context.Context, run ids.RunID, m port.Message) (port.MessageState, bool, error)
	RecordMessageWritten(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error
	RecordMessageConfirmed(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error
	RecordStop(ctx context.Context, run ids.RunID, level port.StopLevel, at time.Time) (bool, error)
	RecordOutcome(ctx context.Context, in port.OutcomeInput) error
	EndSession(ctx context.Context, session ids.SessionID, at time.Time) (bool, error)
	SetSandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) error
	SetBriefVersion(ctx context.Context, session ids.SessionID, version string) error
	AnswerQuestion(ctx context.Context, q agent.QuestionID, a agent.Answer) (agent.Answer, bool, error)
}

// Tokens issues run tokens.
type Tokens interface {
	// Issue returns a new run token and its digest. Only the run's credential
	// may hold the value.
	Issue() (value, digest string, err error)
}
