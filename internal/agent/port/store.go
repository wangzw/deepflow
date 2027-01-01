package port

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Store is agent's tables. Every write method commits a transaction of its
// own, except BackfillUsage, which joins the caller's. No write touches exec
// or files, and each raises the change sequence after its commit.
type Store interface {
	agent.RecordReads

	// IdentifyToken finds a run by the digest of its token across tenants;
	// ctx need not carry a tenant. Error: agent.ErrUnknownRun when no run has
	// the digest.
	IdentifyToken(ctx context.Context, digest string) (agent.Caller, error)

	// SetRunToken stores the digest of the run's token, replacing an earlier
	// one; the digest is opaque to the store. Error: agent.ErrUnknownRun.
	SetRunToken(ctx context.Context, run ids.RunID, digest string) error

	// BackfillUsage is agent.TelemetrySupport's method of the same name.
	BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error

	// BeginRun looks up in.Key. A known key returns the recorded run with
	// Existing set, its stored message, command line, command and unknown
	// reason, and leaves the stored token digest as it is. Otherwise it
	// creates the session when in.New is set, registers the run with its
	// message, command line, allowed kinds, credential names, token digest and
	// first-input message, and sets the session running. Errors:
	// agent.ErrSessionRunning, agent.ErrSessionEnded, agent.ErrUnknownSession,
	// *agent.KeyConflictError (matching agent.ErrKeyConflict) for a held key of
	// another operation or session and for a resume with a start key; the
	// plain agent.ErrKeyConflict for a session identifier already taken or a
	// key registered by a concurrent call.
	BeginRun(ctx context.Context, in BeginRun) (BegunRun, error)

	// RecordCommand records the command started for the run and the reason
	// whether it started is unknown. Errors: agent.ErrUnknownRun,
	// agent.ErrInvalidRequest (an empty cmd, or another cmd once the run has
	// one).
	RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, unknownReason string) error

	// RecordNotStarted records the outcome not_started, releases the key and
	// returns the session to its previous state (idle for a first run).
	RecordNotStarted(ctx context.Context, run ids.RunID, reason agent.NotStartedReason, missing []string, detail string) error

	// RecordMessage registers a message before it is written. The bool is
	// true when the identifier was already registered on the run.
	RecordMessage(ctx context.Context, run ids.RunID, m Message) (MessageState, bool, error)

	// RecordMessageWritten records the time the message was written.
	RecordMessageWritten(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error

	// RecordMessageConfirmed records the confirmation and, for assistant
	// runs (first input and user messages), appends message_confirmed.
	RecordMessageConfirmed(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error

	// RecordStop records a stop request. The bool is true the first time.
	RecordStop(ctx context.Context, run ids.RunID, level StopLevel, at time.Time) (bool, error)

	// RecordOutcome writes, in one transaction, the outcome, model, end time,
	// the end value or why there is none, the run's usage, the answers of
	// result replies whose To is an unanswered question, the session's new
	// state and the change records, outcome before question_answered. An end
	// value with a negative count or cost is recorded as missing with
	// EndValueUnreadable. The usage is the end value minus the base per model
	// and in cost. The base is zero for a run begun with FreshTranscript;
	// otherwise it is the end value of the session's latest earlier run that
	// has one, skipping runs that did not start or whose end value is missing
	// with EndValueNotLeft. The search ends with a zero base at an
	// EndValueNotLeft run begun with FreshTranscript, and with no base at an
	// EndValueUnreadable run. Backfills never enter a base. Without an end
	// value, a base or a difference that agent.Usage.Sub accepts, the run has
	// no total. A run that already has an outcome is left as it is. Errors:
	// agent.ErrUnknownRun, agent.ErrInvalidRequest.
	RecordOutcome(ctx context.Context, in OutcomeInput) error

	// EndSession appends session_ended for assistant sessions. The bool is
	// true when the session was already ended. Error: agent.ErrSessionRunning.
	EndSession(ctx context.Context, session ids.SessionID, at time.Time) (bool, error)

	// SetSandbox records the session's sandbox.
	SetSandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) error

	// SetBriefVersion records the role brief version the session was given.
	SetBriefVersion(ctx context.Context, session ids.SessionID, version string) error

	// RecordQuestion appends question_asked. The bool is true for a repeat.
	RecordQuestion(ctx context.Context, q QuestionInput) (agent.QuestionRecord, bool, error)

	// AnswerQuestion appends question_answered. An existing answer is kept
	// and returned with the bool set to true.
	AnswerQuestion(ctx context.Context, q agent.QuestionID, a agent.Answer) (agent.Answer, bool, error)

	// RunState returns what the runner needs to follow one run.
	RunState(ctx context.Context, run ids.RunID) (RunState, error)

	// OpenRuns returns the runs without an outcome in the context's tenant.
	OpenRuns(ctx context.Context) ([]RunState, error)
}

// StopLevel is how hard a run is asked to stop.
type StopLevel string

// Stop levels.
const (
	StopLevelStop      StopLevel = "stop"
	StopLevelInterrupt StopLevel = "interrupt"
	StopLevelTerminate StopLevel = "terminate"
)

// Valid reports whether l is one of the constants.
func (l StopLevel) Valid() bool {
	switch l {
	case StopLevelStop, StopLevelInterrupt, StopLevelTerminate:
		return true
	}
	return false
}

var stopLevels = []StopLevel{StopLevelStop, StopLevelInterrupt, StopLevelTerminate}

// ParseStopLevel accepts exactly the constants' text.
func ParseStopLevel(s string) (StopLevel, error) {
	return parseEnum("stop level", s, stopLevels)
}

// BeginRun is the input of Store.BeginRun.
type BeginRun struct {
	Key             ids.IdempotencyKey
	Session         ids.SessionID
	New             *NewSession
	Run             ids.RunID
	AllowedKinds    []string
	Credentials     []string
	Message         string
	CommandLine     []string
	FirstInput      agent.MessageID
	FreshTranscript bool
	EndedArchitect  agent.EndedArchitectMode
	// TokenDigest is the digest of the run's token, stored with the run; the
	// token itself is never given to the store.
	TokenDigest string
}

// NewSession describes a session to create.
type NewSession struct {
	Kind   agent.SessionKind
	Owner  agent.Owner
	Launch LaunchConfig
}

// LaunchConfig is the launch settings of a session.
type LaunchConfig struct {
	Image     string
	Mounts    []Mount
	WorkDir   string
	MemoryDir string
	Env       map[string]string
}

// Mount is a directory made visible in the sandbox.
type Mount struct {
	Host, Sandbox string
	ReadOnly      bool
}

// BegunRun is what Store.BeginRun returns.
type BegunRun struct {
	Session     ids.SessionID
	Run         ids.RunID
	Existing    bool
	Message     string
	CommandLine []string
	CommandID   ids.CommandID
	// UnknownReason is the reason RecordCommand gave for not knowing whether
	// the command started, empty when it is known.
	UnknownReason string
}

// Message is a message handed to a running session.
type Message struct {
	ID      agent.MessageID
	Purpose agent.MessagePurpose
	Text    string
}

// MessageState is a registered message with its write and confirmation times.
type MessageState struct {
	Message
	WrittenAt, ConfirmedAt time.Time
}

// OutcomeInput is the input of Store.RecordOutcome. Cumulative is the run's
// end value, nil when the run has none.
type OutcomeInput struct {
	Run          ids.RunID
	Outcome      agent.Outcome
	EndedAt      time.Time
	Model        string
	Cumulative   *agent.Usage
	SessionAfter agent.SessionState
	// EndValueMissing is why Cumulative is nil, zero when it is set.
	EndValueMissing EndValueMissing
}

// EndValueMissing is why a run has no end value.
type EndValueMissing string

// The reasons a run has no end value: it left neither a result event nor a
// cumulative record in the transcript, or no process ran; or the transcript
// could not be read.
const (
	EndValueNotLeft    EndValueMissing = "not_left"
	EndValueUnreadable EndValueMissing = "unreadable"
)

// Valid reports whether m is one of the constants.
func (m EndValueMissing) Valid() bool {
	return m == EndValueNotLeft || m == EndValueUnreadable
}

var endValueMissings = []EndValueMissing{EndValueNotLeft, EndValueUnreadable}

// ParseEndValueMissing accepts exactly the constants' text.
func ParseEndValueMissing(s string) (EndValueMissing, error) {
	return parseEnum("end value missing reason", s, endValueMissings)
}

// QuestionInput is the input of Store.RecordQuestion.
type QuestionInput struct {
	ID            agent.QuestionID
	Run           ids.RunID
	Target        ids.ItemID
	TargetProject ids.ProjectID
	Text          string
}

// RunState is what the runner needs to follow one run.
type RunState struct {
	Run          agent.RunRecord
	Session      agent.SessionRecord
	Launch       LaunchConfig
	BriefVersion string
	Message      string
	CommandLine  []string
	// Messages lists the run's messages in registration order. The first is
	// the run's first input, registered with empty text.
	Messages        []MessageState
	FreshTranscript bool
	// EndedArchitect is the mode of a run that resumes an ended architect,
	// empty for any other run.
	EndedArchitect agent.EndedArchitectMode
}
