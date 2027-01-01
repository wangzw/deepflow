package intake

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// AssistantRuns is what the dispatcher needs from agent for assistant
// sessions. The adapter over agent's AssistantSessions and RecordReads lives
// in the assembly package. It sets the session kind, the owner, the allowed
// result kind and no credentials.
type AssistantRuns interface {
	// Waiter is agent's change sequence.
	changeseq.Waiter

	// Start creates the session and starts its first run.
	Start(ctx context.Context, req AssistantStart) (AssistantStarted, error)

	// Resume starts a run in an existing session.
	Resume(ctx context.Context, req AssistantResume) (AssistantStarted, error)

	// Send hands text to a running run under the message identifier msg. The
	// same msg on the same run is not written twice.
	Send(ctx context.Context, run ids.RunID, msg string, text string) (MessageDelivery, error)

	// Changes returns the assistant stream after the sequence after in
	// ascending order, at most limit, read in tx with the tenant of ctx.
	Changes(ctx context.Context, tx *gorm.DB, after uint64, limit int) ([]AssistantChange, error)
}

// AssistantStart asks for a session and its first run.
type AssistantStart struct {
	Key          ids.IdempotencyKey
	Conversation ids.ConversationID
	// Project is empty for the global assistant.
	Project ids.ProjectID
	// Image empty means the service default.
	Image   string
	Message string
}

// AssistantResume asks for a run in an existing session.
type AssistantResume struct {
	Key     ids.IdempotencyKey
	Session ids.SessionID
	Message string
}

// AssistantStarted is what agent answers to a start or resume.
type AssistantStarted struct {
	Session ids.SessionID
	Run     ids.RunID
	// Unknown is true when agent could not tell whether the command started;
	// the run's outcome follows.
	Unknown       bool
	UnknownReason string
}

// MessageDelivery says what became of a message sent to a running run.
type MessageDelivery string

const (
	MessageWritten      MessageDelivery = "written"
	MessageUnknown      MessageDelivery = "unknown"
	MessageConfirmed    MessageDelivery = "confirmed"
	MessageNotDelivered MessageDelivery = "not-delivered"
)

// AssistantChangeKind is the kind of a change of the assistant stream.
type AssistantChangeKind string

const (
	ChangeRunOutcome       AssistantChangeKind = "outcome"
	ChangeMessageConfirmed AssistantChangeKind = "message-confirmed"
	ChangeSessionEnded     AssistantChangeKind = "session-ended"
	// ChangeOther stands for every other kind; the reader passes it.
	ChangeOther AssistantChangeKind = "other"
)

// AssistantChange is one record of agent's assistant stream.
type AssistantChange struct {
	Seq  uint64
	Kind AssistantChangeKind
	At   time.Time
	// Run and Session are set for every kind but ChangeOther, except that
	// ChangeSessionEnded has no run.
	Run     ids.RunID
	Session ids.SessionID
	// Message and FirstInput are set for ChangeMessageConfirmed.
	Message    string
	FirstInput bool
	// Outcome is set for ChangeRunOutcome.
	Outcome *AssistantOutcome
}

// RunOutcome is how a run ended. The string values are stored in
// intake_runs.outcome.
type RunOutcome string

const (
	OutcomeValidResult   RunOutcome = "valid-result"
	OutcomeStopped       RunOutcome = "stopped"
	OutcomeLost          RunOutcome = "lost"
	OutcomeLoginExpired  RunOutcome = "login-expired"
	OutcomeRateLimited   RunOutcome = "rate-limited"
	OutcomeServerError   RunOutcome = "server-error"
	OutcomeNoResult      RunOutcome = "no-result"
	OutcomeInvalidResult RunOutcome = "invalid-result"

	// OutcomeNotStarted and OutcomeAbandoned are stored only by intake.
	OutcomeNotStarted RunOutcome = "not-started"
	OutcomeAbandoned  RunOutcome = "abandoned"
)

// AssistantOutcome is the outcome of a run as agent reports it.
type AssistantOutcome struct {
	Kind RunOutcome
	// Replies is set when a valid result exists: a valid result, or a run
	// stopped with a valid result.
	Replies  []AssistantReply
	Problems []string
	// NeverConfirmedStarted is true for a lost run that was never confirmed
	// to have started.
	NeverConfirmedStarted bool
	// SessionNotBegun is true when the session never got to begin.
	SessionNotBegun bool
	// Unconfirmed lists the user messages written and never confirmed.
	Unconfirmed []string
}

// AssistantReply is one reply of a result. To is the message identifier it
// answers, empty when it answers none in particular.
type AssistantReply struct {
	To   string
	Text string
}

// NotStartedReason says why a start or resume did not start.
type NotStartedReason string

const (
	NotStartedNoCapacity         NotStartedReason = "no-capacity"
	NotStartedBackendUnreachable NotStartedReason = "backend-unreachable"
	NotStartedImageUnusable      NotStartedReason = "image-unusable"
	NotStartedSandboxUnavailable NotStartedReason = "sandbox-unavailable"
	NotStartedOther              NotStartedReason = "other"
)

var (
	// ErrAgentNotStarted is matched by *AgentNotStartedError.
	ErrAgentNotStarted = errors.New("intake: the run did not start")
	// ErrAgentSessionRunning means the session already has a run.
	ErrAgentSessionRunning = errors.New("intake: the session has a run")
	// ErrAgentSessionEnded means the session has ended.
	ErrAgentSessionEnded = errors.New("intake: the session has ended")
	// ErrAgentUnknownRun means agent has no such run.
	ErrAgentUnknownRun = errors.New("intake: unknown run")
	// ErrAgentKeyConflict means the key was used for a different request. It
	// is matched by *AgentKeyConflictError.
	ErrAgentKeyConflict = errors.New("intake: idempotency key conflict")
)

// AgentKeyConflictError is what Start and Resume return when agent holds the
// key for a different request. Session and Run name the run agent recorded
// for the key. It matches ErrAgentKeyConflict.
type AgentKeyConflictError struct {
	Session ids.SessionID
	Run     ids.RunID
}

func (e *AgentKeyConflictError) Error() string {
	return "intake: idempotency key conflict: the key holds run " + string(e.Run)
}

// Is matches ErrAgentKeyConflict.
func (e *AgentKeyConflictError) Is(target error) bool { return target == ErrAgentKeyConflict }

// AgentNotStartedError is what Start and Resume return when the run did not
// start. It matches ErrAgentNotStarted.
type AgentNotStartedError struct {
	// Session is set when agent created the session.
	Session ids.SessionID
	Run     ids.RunID
	Reason  NotStartedReason
}

func (e *AgentNotStartedError) Error() string {
	return "intake: the run did not start: " + string(e.Reason)
}

// Is matches ErrAgentNotStarted.
func (e *AgentNotStartedError) Is(target error) bool { return target == ErrAgentNotStarted }

// AssistantFlow is what the dispatcher needs from flow.
type AssistantFlow interface {
	// AssistantPolicy returns the limit and image of a project. A nil tx
	// opens a read-only transaction.
	AssistantPolicy(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (AssistantPolicy, error)

	// ProposeStuck reports the situation "assistant without a valid result up
	// to the limit", keyed by run, and returns the run it reported: s.Run or,
	// when s names none, the latest run of s.Session, failing when the
	// session has none. Repeating it changes nothing.
	ProposeStuck(ctx context.Context, s StuckAssistant) (ids.RunID, error)

	// ClearStuck withdraws the report made for the run. Repeating it changes
	// nothing.
	ClearStuck(ctx context.Context, s StuckAssistant) error

	// DiscardConversation asks flow to discard the session of a conversation
	// that became discarding while its first start was in flight. key is the
	// conversation's discard key.
	DiscardConversation(ctx context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error
}

// AssistantPolicy is the project's setting for its assistant.
type AssistantPolicy struct {
	// Limit is the number of consecutive runs without a valid result after
	// which automatic resuming stops.
	Limit int
	// Image is empty for the service default.
	Image string
}

// StuckAssistant names the run a stuck report is made for.
type StuckAssistant struct {
	Run          ids.RunID
	Session      ids.SessionID
	Conversation ids.ConversationID
}

// TenantRoster lists the tenants and enters them. speed's tenant.Catalog
// satisfies it.
type TenantRoster interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// relayedReplies registers the reply to words relayed from another
// conversation. tellAnswers implements it.
type relayedReplies interface {
	// relayed is called inside the transaction that applies a valid result,
	// once per relayed user entry the run received. An error rolls the
	// outcome back.
	relayed(ctx context.Context, tx *gorm.DB, r relayedReply) error
}

// relayedReply is the reply to one relayed user entry.
type relayedReply struct {
	Asking ids.ConversationID
	Target ids.ConversationID
	// Words is the user entry in the target conversation; its
	// FromConversation is Asking.
	Words   Entry
	Session ids.SessionID
	Run     ids.RunID
	// Text is the reply addressed to Words, or the whole reply when none is.
	Text string
	// At is when the reply was registered in the target conversation.
	At time.Time
}

// defaultRetryAfter is the interval before a run that did not start, or a
// call that failed, is tried again.
const defaultRetryAfter = time.Minute

// dispatchConfig holds what newDispatcher needs. Every field but RetryAfter
// is required.
type dispatchConfig struct {
	DB      *gorm.DB
	Agent   AssistantRuns
	Flow    AssistantFlow
	Tenants TenantRoster
	Digest  digester
	Live    liveReplies
	Relay   relayedReplies
	Seq     bumper
	Clock   clock.Clock
	// GlobalLimit is the global assistant's limit; positive.
	GlobalLimit int
	// RetryAfter zero means one minute.
	RetryAfter time.Duration
}
