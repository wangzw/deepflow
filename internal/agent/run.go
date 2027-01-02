package agent

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// OutcomeKind is how a run ended.
type OutcomeKind string

// The outcome kinds. NotStarted appears on run records only, never in a change record.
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
	OutcomeNotStarted, OutcomeStopped, OutcomeLost, OutcomeLoginExpired, OutcomeRateLimited,
	OutcomeServerError, OutcomeNoResult, OutcomeInvalidResult, OutcomeValidResult,
}

// OutcomeKinds returns every OutcomeKind constant in a new slice.
func OutcomeKinds() []OutcomeKind { return slices.Clone(outcomeKinds) }

// Valid reports whether k is one of the constants.
func (k OutcomeKind) Valid() bool { return slices.Contains(outcomeKinds, k) }

// ParseOutcomeKind accepts exactly the text of the constants.
func ParseOutcomeKind(s string) (OutcomeKind, error) {
	return parseEnum("outcome kind", outcomeKinds, s)
}

// NotStartedReason says why a command certainly did not start.
type NotStartedReason string

// The reasons a command did not start.
const (
	NotStartedCredentialsMissing NotStartedReason = "credentials_missing"
	NotStartedNoCapacity         NotStartedReason = "no_capacity"
	NotStartedBackendUnreachable NotStartedReason = "backend_unreachable"
	NotStartedImageUnusable      NotStartedReason = "image_unusable"
	NotStartedSandboxUnavailable NotStartedReason = "sandbox_unavailable"
)

var notStartedReasons = []NotStartedReason{
	NotStartedCredentialsMissing, NotStartedNoCapacity, NotStartedBackendUnreachable,
	NotStartedImageUnusable, NotStartedSandboxUnavailable,
}

// Valid reports whether r is one of the constants.
func (r NotStartedReason) Valid() bool { return slices.Contains(notStartedReasons, r) }

// ParseNotStartedReason accepts exactly the text of the constants.
func ParseNotStartedReason(s string) (NotStartedReason, error) {
	return parseEnum("not-started reason", notStartedReasons, s)
}

// Result is a validated result object.
type Result struct {
	// Kind is a result-kind name defined outside this package.
	Kind string
	// Replies answers questions or user messages.
	Replies []Reply
	// Raw is the whole validated result object.
	Raw json.RawMessage
}

// Reply answers one question or user message.
type Reply struct {
	// To is a question or user-message identifier.
	To   string
	Text string
}

// Outcome is how a run ended.
type Outcome struct {
	Kind OutcomeKind
	// Result is set for valid_result, and for stopped when a valid result file was written.
	Result *Result
	// Problems holds one English line each, for invalid_result and no_result,
	// and for not_started at most one line explaining why the run did not start.
	Problems []string
	// ResetAt is set for rate_limited when Claude Code gave a reset time.
	ResetAt time.Time
	// NeverConfirmedStarted is set for lost.
	NeverConfirmedStarted bool
	// SessionNotBegun means no transcript existed on the host when the run ended.
	SessionNotBegun bool
	// UnconfirmedMessages lists user messages written to the run that were never confirmed.
	UnconfirmedMessages []MessageID
	// NotStartedReason and MissingCredentials are set only for not_started.
	NotStartedReason   NotStartedReason
	MissingCredentials []string
}

// RunRecord is the stored state of one run.
type RunRecord struct {
	ID           ids.RunID
	Session      ids.SessionID
	Kind         SessionKind
	Owner        Owner
	Layer        Layer
	AllowedKinds []string
	Credentials  []string
	CommandID    ids.CommandID
	// StartedAt is when the run was registered.
	StartedAt time.Time
	// EndedAt is zero while the run is running.
	EndedAt time.Time
	// Outcome is nil while the run is running.
	Outcome          *Outcome
	Interrupted      bool
	TerminatedByUser bool
	Model            string
	// LastOutputAt comes from exec's command record and is zero when there is none.
	LastOutputAt    time.Time
	StopRequestedAt time.Time
	// Usage is nil when the run has none yet.
	Usage *RunUsage
}

// SessionRecord is the stored state of one session.
type SessionRecord struct {
	ID        ids.SessionID
	Kind      SessionKind
	Owner     Owner
	State     SessionState
	SandboxID ids.SandboxID
	CreatedAt time.Time
	EndedAt   time.Time
	// Runs is in start order.
	Runs []ids.RunID
}

// AnswerSource says who gave an answer.
type AnswerSource string

// The answer sources.
const (
	AnswerFromRun    AnswerSource = "run"
	AnswerFromEngine AnswerSource = "engine"
	AnswerFromUser   AnswerSource = "user"
)

var answerSources = []AnswerSource{AnswerFromRun, AnswerFromEngine, AnswerFromUser}

// Valid reports whether s is one of the constants.
func (s AnswerSource) Valid() bool { return slices.Contains(answerSources, s) }

// ParseAnswerSource accepts exactly the text of the constants.
func ParseAnswerSource(s string) (AnswerSource, error) {
	return parseEnum("answer source", answerSources, s)
}

// Answer is the answer to a question.
type Answer struct {
	Text   string
	Source AnswerSource
	// Run is set when Source is run.
	Run ids.RunID
	At  time.Time
}

// QuestionRecord is a question a session asked.
type QuestionRecord struct {
	ID            QuestionID
	Run           ids.RunID
	Session       ids.SessionID
	Target        ids.ItemID
	TargetProject ids.ProjectID
	Text          string
	AskedAt       time.Time
	// Answer is nil until answered.
	Answer *Answer
}

// UnansweredQuestion is a question that has no answer yet, as a unit's
// sessions raised it. It carries no question text.
type UnansweredQuestion struct {
	ID      QuestionID
	Run     ids.RunID
	Session ids.SessionID
	// Item is the item the raising session belongs to, and Kind its kind.
	Item    ids.ItemID
	Kind    SessionKind
	AskedAt time.Time
}

// MessagePurpose says why a message was written to a run.
type MessagePurpose string

// The message purposes.
const (
	PurposeFirstInput MessagePurpose = "first_input"
	PurposeUser       MessagePurpose = "user"
	PurposeStop       MessagePurpose = "stop"
)

var messagePurposes = []MessagePurpose{PurposeFirstInput, PurposeUser, PurposeStop}

// MessagePurposes returns every MessagePurpose constant in a new slice.
func MessagePurposes() []MessagePurpose { return slices.Clone(messagePurposes) }

// Valid reports whether p is one of the constants.
func (p MessagePurpose) Valid() bool { return slices.Contains(messagePurposes, p) }

// ParseMessagePurpose accepts exactly the text of the constants.
func ParseMessagePurpose(s string) (MessagePurpose, error) {
	return parseEnum("message purpose", messagePurposes, s)
}

// Delivery is the state of a message written to a run.
type Delivery string

// The delivery states. DeliveryUnknown means the write's result is not known;
// DeliveryNotDelivered means stdin was closed or the run had ended.
const (
	DeliveryWritten      Delivery = "written"
	DeliveryUnknown      Delivery = "unknown"
	DeliveryConfirmed    Delivery = "confirmed"
	DeliveryNotDelivered Delivery = "not_delivered"
)

var deliveries = []Delivery{DeliveryWritten, DeliveryUnknown, DeliveryConfirmed, DeliveryNotDelivered}

// Valid reports whether d is one of the constants.
func (d Delivery) Valid() bool { return slices.Contains(deliveries, d) }

// ParseDelivery accepts exactly the text of the constants.
func ParseDelivery(s string) (Delivery, error) { return parseEnum("delivery", deliveries, s) }
