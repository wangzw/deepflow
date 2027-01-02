package port

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// SessionKind is the kind of an agent session.
type SessionKind string

// The values of SessionKind; each constant's text is the text agent uses.
const (
	SessionKindArchitect  SessionKind = "architect"
	SessionKindEngineer   SessionKind = "engineer"
	SessionKindReviewer   SessionKind = "reviewer"
	SessionKindTriager    SessionKind = "triager"
	SessionKindDispatcher SessionKind = "dispatcher"
	SessionKindAssistant  SessionKind = "assistant"
)

var sessionKinds = []SessionKind{
	SessionKindArchitect,
	SessionKindEngineer,
	SessionKindReviewer,
	SessionKindTriager,
	SessionKindDispatcher,
	SessionKindAssistant,
}

// Valid reports whether k is one of the listed values.
func (k SessionKind) Valid() bool { return validEnum(k, sessionKinds) }

// String returns the text of k.
func (k SessionKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (SessionKind) Values() []SessionKind { return slices.Clone(sessionKinds) }

// ParseSessionKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseSessionKind(s string) (SessionKind, error) {
	return parseEnum("session kind", s, sessionKinds)
}

// SessionState is the state of an agent session.
type SessionState string

// The values of SessionState; each constant's text is the text agent uses.
const (
	SessionStateIdle    SessionState = "idle"
	SessionStateRunning SessionState = "running"
	SessionStateEnded   SessionState = "ended"
)

var sessionStates = []SessionState{
	SessionStateIdle,
	SessionStateRunning,
	SessionStateEnded,
}

// Valid reports whether k is one of the listed values.
func (k SessionState) Valid() bool { return validEnum(k, sessionStates) }

// String returns the text of k.
func (k SessionState) String() string { return string(k) }

// Values returns every value in its documented order.
func (SessionState) Values() []SessionState { return slices.Clone(sessionStates) }

// ParseSessionState returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseSessionState(s string) (SessionState, error) {
	return parseEnum("session state", s, sessionStates)
}

// OutcomeKind is how a run ended (design-flow "启动、恢复和结束会话", the
// outcome table).
type OutcomeKind string

// The values of OutcomeKind; each constant's text is the text agent uses.
const (
	OutcomeNotStarted    OutcomeKind = "not_started"
	OutcomeStopped       OutcomeKind = "stopped"
	OutcomeLost          OutcomeKind = "lost"
	OutcomeLoginExpired  OutcomeKind = "login_expired"
	OutcomeRateLimited   OutcomeKind = "rate_limited"
	OutcomeServerError   OutcomeKind = "server_error"
	OutcomeNoResult      OutcomeKind = "no_result"
	OutcomeInvalidResult OutcomeKind = "invalid_result"
	OutcomeValidResult   OutcomeKind = "valid_result"
)

var outcomeKinds = []OutcomeKind{
	OutcomeNotStarted,
	OutcomeStopped,
	OutcomeLost,
	OutcomeLoginExpired,
	OutcomeRateLimited,
	OutcomeServerError,
	OutcomeNoResult,
	OutcomeInvalidResult,
	OutcomeValidResult,
}

// Valid reports whether k is one of the listed values.
func (k OutcomeKind) Valid() bool { return validEnum(k, outcomeKinds) }

// String returns the text of k.
func (k OutcomeKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (OutcomeKind) Values() []OutcomeKind { return slices.Clone(outcomeKinds) }

// ParseOutcomeKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseOutcomeKind(s string) (OutcomeKind, error) {
	return parseEnum("outcome kind", s, outcomeKinds)
}

// NotStartedReason is why a run did not start.
type NotStartedReason string

// The values of NotStartedReason; each constant's text is the text agent uses.
const (
	NotStartedCredentialsMissing NotStartedReason = "credentials_missing"
	NotStartedNoCapacity         NotStartedReason = "no_capacity"
	NotStartedBackendUnreachable NotStartedReason = "backend_unreachable"
	NotStartedImageUnusable      NotStartedReason = "image_unusable"
	NotStartedSandboxUnavailable NotStartedReason = "sandbox_unavailable"
)

var notStartedReasons = []NotStartedReason{
	NotStartedCredentialsMissing,
	NotStartedNoCapacity,
	NotStartedBackendUnreachable,
	NotStartedImageUnusable,
	NotStartedSandboxUnavailable,
}

// Valid reports whether k is one of the listed values.
func (k NotStartedReason) Valid() bool { return validEnum(k, notStartedReasons) }

// String returns the text of k.
func (k NotStartedReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (NotStartedReason) Values() []NotStartedReason { return slices.Clone(notStartedReasons) }

// ParseNotStartedReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseNotStartedReason(s string) (NotStartedReason, error) {
	return parseEnum("not-started reason", s, notStartedReasons)
}

// EndedArchitectMode is what resuming a session of an ended architect does.
type EndedArchitectMode string

// The values of EndedArchitectMode; each constant's text is the text agent uses.
const (
	EndedArchitectReplyOnly EndedArchitectMode = "reply_only"
	EndedArchitectReopen    EndedArchitectMode = "reopen"
)

var endedArchitectModes = []EndedArchitectMode{
	EndedArchitectReplyOnly,
	EndedArchitectReopen,
}

// Valid reports whether k is one of the listed values.
func (k EndedArchitectMode) Valid() bool { return validEnum(k, endedArchitectModes) }

// String returns the text of k.
func (k EndedArchitectMode) String() string { return string(k) }

// Values returns every value in its documented order.
func (EndedArchitectMode) Values() []EndedArchitectMode { return slices.Clone(endedArchitectModes) }

// ParseEndedArchitectMode returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEndedArchitectMode(s string) (EndedArchitectMode, error) {
	return parseEnum("ended architect mode", s, endedArchitectModes)
}

// Delivery is how far a message sent to a run got.
type Delivery string

// The values of Delivery; each constant's text is the text agent uses.
const (
	DeliveryWritten      Delivery = "written"
	DeliveryUnknown      Delivery = "unknown"
	DeliveryConfirmed    Delivery = "confirmed"
	DeliveryNotDelivered Delivery = "not_delivered"
)

var deliveries = []Delivery{
	DeliveryWritten,
	DeliveryUnknown,
	DeliveryConfirmed,
	DeliveryNotDelivered,
}

// Valid reports whether k is one of the listed values.
func (k Delivery) Valid() bool { return validEnum(k, deliveries) }

// String returns the text of k.
func (k Delivery) String() string { return string(k) }

// Values returns every value in its documented order.
func (Delivery) Values() []Delivery { return slices.Clone(deliveries) }

// ParseDelivery returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseDelivery(s string) (Delivery, error) { return parseEnum("delivery", s, deliveries) }

// AnswerSource is who gave the answer to a question.
type AnswerSource string

// The values of AnswerSource; each constant's text is the text agent uses.
const (
	AnswerSourceRun    AnswerSource = "run"
	AnswerSourceEngine AnswerSource = "engine"
	AnswerSourceUser   AnswerSource = "user"
)

var answerSources = []AnswerSource{
	AnswerSourceRun,
	AnswerSourceEngine,
	AnswerSourceUser,
}

// Valid reports whether k is one of the listed values.
func (k AnswerSource) Valid() bool { return validEnum(k, answerSources) }

// String returns the text of k.
func (k AnswerSource) String() string { return string(k) }

// Values returns every value in its documented order.
func (AnswerSource) Values() []AnswerSource { return slices.Clone(answerSources) }

// ParseAnswerSource returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseAnswerSource(s string) (AnswerSource, error) {
	return parseEnum("answer source", s, answerSources)
}

// RunChangeKind is the kind of a change in agent's run streams.
type RunChangeKind string

// The values of RunChangeKind; each constant's text is the text agent uses.
const (
	RunChangeOutcome          RunChangeKind = "outcome"
	RunChangeQuestionAsked    RunChangeKind = "question_asked"
	RunChangeQuestionAnswered RunChangeKind = "question_answered"
	RunChangeMessageConfirmed RunChangeKind = "message_confirmed"
	RunChangeSessionEnded     RunChangeKind = "session_ended"
)

var runChangeKinds = []RunChangeKind{
	RunChangeOutcome,
	RunChangeQuestionAsked,
	RunChangeQuestionAnswered,
	RunChangeMessageConfirmed,
	RunChangeSessionEnded,
}

// Valid reports whether k is one of the listed values.
func (k RunChangeKind) Valid() bool { return validEnum(k, runChangeKinds) }

// String returns the text of k.
func (k RunChangeKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (RunChangeKind) Values() []RunChangeKind { return slices.Clone(runChangeKinds) }

// ParseRunChangeKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseRunChangeKind(s string) (RunChangeKind, error) {
	return parseEnum("run change kind", s, runChangeKinds)
}

// MessageID identifies a message sent to a run; its text rules are those of
// ids.IdempotencyKey.
type MessageID string

// ParseMessageID returns s as a message id, or an error wrapping ErrInvalid.
func ParseMessageID(s string) (MessageID, error) {
	k, err := ids.ParseKey(s)
	if err != nil {
		return "", fmt.Errorf("%w: message id: %w", ErrInvalid, err)
	}
	return MessageID(k), nil
}

// QuestionID identifies a question a run asked; its text rules are those of
// ids.IdempotencyKey.
type QuestionID string

// ParseQuestionID returns s as a question id, or an error wrapping ErrInvalid.
func ParseQuestionID(s string) (QuestionID, error) {
	k, err := ids.ParseKey(s)
	if err != nil {
		return "", fmt.Errorf("%w: question id: %w", ErrInvalid, err)
	}
	return QuestionID(k), nil
}

// Owner is what a session belongs to; which fields are set depends on the
// session kind.
type Owner struct {
	Project      ids.ProjectID
	Item         ids.ItemID
	Submission   ids.SubmissionID
	Report       ids.ReportID
	Conversation ids.ConversationID
}

// Reply is a reply a result carries to a session or conversation.
type Reply struct {
	To, Text string
}

// Result is the valid result of a run. Kind names a result kind of agent's
// result-kind package; flow decodes Raw with that package, outside the port.
type Result struct {
	Kind    string
	Raw     json.RawMessage
	Replies []Reply
}

// Outcome is how a run ended. Which fields are set depends on Kind.
type Outcome struct {
	Kind                  OutcomeKind
	Result                *Result
	Problems              []string
	ResetAt               time.Time
	NeverConfirmedStarted bool
	SessionNotBegun       bool
	UnconfirmedMessages   []MessageID
	NotStartedReason      NotStartedReason
	MissingCredentials    []string
}

// StartSession asks agent to start a session and its first run. The port does
// not validate it; agent does.
type StartSession struct {
	Key          ids.IdempotencyKey
	Kind         SessionKind
	Owner        Owner
	Image        string
	Message      string
	AllowedKinds []string
	Credentials  []string
}

// ResumeSession asks agent to start a new run of an existing session.
type ResumeSession struct {
	Key            ids.IdempotencyKey
	Session        ids.SessionID
	Message        string
	AllowedKinds   []string
	Credentials    []string
	EndedArchitect EndedArchitectMode
}

// SessionStarted is what Start and Resume return; the same key returns the
// same value. Unknown is set when it is not known whether the run started.
type SessionStarted struct {
	Session       ids.SessionID
	Run           ids.RunID
	Unknown       bool
	UnknownReason string
}

// Answer is the answer to a question.
type Answer struct {
	Text   string
	Source AnswerSource
	Run    ids.RunID
	At     time.Time
}

// QuestionRecord is a question a run asked; Answer is nil while it is open.
type QuestionRecord struct {
	ID            QuestionID
	Run           ids.RunID
	Session       ids.SessionID
	Target        ids.ItemID
	TargetProject ids.ProjectID
	Text          string
	AskedAt       time.Time
	Answer        *Answer
}

// ChangeStream names one of agent's two run-change streams.
type ChangeStream string

// AssistantStream is the stream of the assistant's runs.
const AssistantStream ChangeStream = "assistant"

const projectStreamPrefix = "project:"

// ProjectStream returns the stream of a project's runs; its text is
// "project:<id>".
func ProjectStream(p ids.ProjectID) ChangeStream {
	return ChangeStream(projectStreamPrefix + string(p))
}

// Project returns the project of a project stream; ok is false for any other
// text, and for an empty project id.
func (s ChangeStream) Project() (p ids.ProjectID, ok bool) {
	id, found := strings.CutPrefix(string(s), projectStreamPrefix)
	if !found || id == "" {
		return "", false
	}
	return ids.ProjectID(id), true
}

// Valid reports whether s is the assistant stream or a project stream.
func (s ChangeStream) Valid() bool {
	_, ok := s.Project()
	return ok || s == AssistantStream
}

// String returns the text of s.
func (s ChangeStream) String() string { return string(s) }

// RunChange is one change in a run stream; Seq orders the changes of a stream.
// Outcome is set for an outcome change and Question for the question kinds.
type RunChange struct {
	Stream   ChangeStream
	Seq      uint64
	Kind     RunChangeKind
	At       time.Time
	Run      ids.RunID
	Session  ids.SessionID
	Outcome  *Outcome
	Question QuestionID
}

// RunInfo is a run as agent records it.
type RunInfo struct {
	ID               ids.RunID
	Session          ids.SessionID
	Kind             SessionKind
	Owner            Owner
	AllowedKinds     []string
	StartedAt        time.Time
	EndedAt          time.Time
	Outcome          *Outcome
	Interrupted      bool
	TerminatedByUser bool
}

// SessionInfo is a session as agent records it.
type SessionInfo struct {
	ID        ids.SessionID
	Kind      SessionKind
	Owner     Owner
	State     SessionState
	CreatedAt time.Time
	EndedAt   time.Time
	Runs      []ids.RunID
}

// RunQuery selects runs; agent's matching rules apply to these fields.
type RunQuery struct {
	Sessions  []ids.SessionID
	Items     []ids.ItemID
	Kinds     []SessionKind
	Running   bool
	Ended     bool
	EndedFrom time.Time
	EndedTo   time.Time
}

// The errors of Agent, with the meaning agent gives them.
var (
	ErrInvalidRequest  = errors.New("port: invalid request")
	ErrUnknownSession  = errors.New("port: unknown session")
	ErrUnknownRun      = errors.New("port: unknown run")
	ErrUnknownQuestion = errors.New("port: unknown question")
	ErrSessionRunning  = errors.New("port: session is running")
	ErrSessionEnded    = errors.New("port: session has ended")
	ErrKindNotAllowed  = errors.New("port: result kind not allowed")
	ErrKeyConflict     = errors.New("port: idempotency key used with another request")
	ErrNotStarted      = errors.New("port: run not started")
	ErrNotDelivered    = errors.New("port: interrupt request not delivered")
)

// NotStartedError is ErrNotStarted with the reason and what is missing.
type NotStartedError struct {
	Session            ids.SessionID
	Run                ids.RunID
	Reason             NotStartedReason
	MissingCredentials []string
	Detail             string
}

// Error names the reason, the run and the detail.
func (e *NotStartedError) Error() string {
	s := fmt.Sprintf("%s: %s (session %q, run %q)", ErrNotStarted, e.Reason, e.Session, e.Run)
	if len(e.MissingCredentials) > 0 {
		s += fmt.Sprintf(", missing credentials %v", e.MissingCredentials)
	}
	if e.Detail != "" {
		s += ": " + e.Detail
	}
	return s
}

// Is reports whether target is ErrNotStarted.
func (e *NotStartedError) Is(target error) bool { return target == ErrNotStarted }

// Agent is what flow uses of the agent module: starting, resuming and ending
// sessions, messages, questions and the run records (design-flow "启动、恢复和结束会话"
// and "提问、答复、队列和信箱"). Discarding an assistant conversation uses Terminate
// and End. Reads take the caller's transaction or nil; the other methods are
// called outside flow's transaction.
type Agent interface {
	changeseq.Waiter

	// Start starts a session and its first run; the same key returns the same
	// SessionStarted.
	Start(ctx context.Context, req StartSession) (SessionStarted, error)
	// Resume starts a new run of a session; the same key returns the same
	// SessionStarted.
	Resume(ctx context.Context, req ResumeSession) (SessionStarted, error)
	// Send sends text to a run as message msg.
	Send(ctx context.Context, run ids.RunID, msg MessageID, text string) (Delivery, error)
	// RequestStop asks a run to stop.
	RequestStop(ctx context.Context, run ids.RunID) error
	// Interrupt interrupts a run: the outcome when the run has already ended,
	// nil when the request was made. ErrNotDelivered means the request was not
	// written; calling again tries the write again.
	Interrupt(ctx context.Context, run ids.RunID) (*Outcome, error)
	// Terminate terminates a run and returns its outcome.
	Terminate(ctx context.Context, run ids.RunID) (*Outcome, error)
	// End ends a session.
	End(ctx context.Context, session ids.SessionID) error
	// AnswerQuestion records the answer to a question.
	AnswerQuestion(ctx context.Context, q QuestionID, text string, source AnswerSource) (Answer, error)

	// RunChanges returns at most limit changes of stream after sequence after.
	RunChanges(ctx context.Context, tx *gorm.DB, stream ChangeStream, after uint64, limit int) ([]RunChange, error)
	// Run returns a run.
	Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (RunInfo, error)
	// Runs returns the runs q selects.
	Runs(ctx context.Context, tx *gorm.DB, q RunQuery) ([]RunInfo, error)
	// Session returns a session.
	Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (SessionInfo, error)
	// Question returns a question.
	Question(ctx context.Context, tx *gorm.DB, id QuestionID) (QuestionRecord, error)
}
