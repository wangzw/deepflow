package port

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// TrainStep is the point of a unit's train entry that a dependency waits for.
type TrainStep string

// The values of TrainStep; each constant's text is the text train uses.
const (
	TrainStepBoarded TrainStep = "boarded"
	TrainStepLanded  TrainStep = "landed"
)

var trainSteps = []TrainStep{
	TrainStepBoarded,
	TrainStepLanded,
}

// Valid reports whether v is one of the listed values.
func (v TrainStep) Valid() bool { return validEnum(v, trainSteps) }

// String returns the text of v.
func (v TrainStep) String() string { return string(v) }

// Values returns every value in its documented order.
func (TrainStep) Values() []TrainStep { return slices.Clone(trainSteps) }

// ParseTrainStep returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTrainStep(s string) (TrainStep, error) {
	return parseEnum("train step", s, trainSteps)
}

// TrainOutcome is what a train operation did.
type TrainOutcome string

// The values of TrainOutcome; each constant's text is the text train uses.
const (
	TrainOutcomeApplied   TrainOutcome = "applied"
	TrainOutcomeUnchanged TrainOutcome = "unchanged"
	TrainOutcomeLanded    TrainOutcome = "landed"
	TrainOutcomeAlighted  TrainOutcome = "alighted"
	TrainOutcomeAsRebuild TrainOutcome = "as-rebuild"
)

var trainOutcomes = []TrainOutcome{
	TrainOutcomeApplied,
	TrainOutcomeUnchanged,
	TrainOutcomeLanded,
	TrainOutcomeAlighted,
	TrainOutcomeAsRebuild,
}

// Valid reports whether v is one of the listed values.
func (v TrainOutcome) Valid() bool { return validEnum(v, trainOutcomes) }

// String returns the text of v.
func (v TrainOutcome) String() string { return string(v) }

// Values returns every value in its documented order.
func (TrainOutcome) Values() []TrainOutcome { return slices.Clone(trainOutcomes) }

// ParseTrainOutcome returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTrainOutcome(s string) (TrainOutcome, error) {
	return parseEnum("train outcome", s, trainOutcomes)
}

// ReportKind is the kind of a train report: who has to act.
type ReportKind string

// The values of ReportKind; each constant's text is the text train uses.
const (
	ReportKindNeedsAuthor    ReportKind = "needs-author"
	ReportKindNeedsJudgement ReportKind = "needs-judgement"
)

var reportKinds = []ReportKind{
	ReportKindNeedsAuthor,
	ReportKindNeedsJudgement,
}

// Valid reports whether v is one of the listed values.
func (v ReportKind) Valid() bool { return validEnum(v, reportKinds) }

// String returns the text of v.
func (v ReportKind) String() string { return string(v) }

// Values returns every value in its documented order.
func (ReportKind) Values() []ReportKind { return slices.Clone(reportKinds) }

// ParseReportKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseReportKind(s string) (ReportKind, error) {
	return parseEnum("report kind", s, reportKinds)
}

// ReportReason is why train raised a report.
type ReportReason string

// The values of ReportReason; each constant's text is the text train uses.
const (
	ReportReasonReplayConflict       ReportReason = "replay-conflict"
	ReportReasonBasicCheckFailed     ReportReason = "basic-check-failed"
	ReportReasonCheckFailedRelated   ReportReason = "check-failed-related"
	ReportReasonCheckFailedUnrelated ReportReason = "check-failed-unrelated"
	ReportReasonCheckNotRetryable    ReportReason = "check-not-retryable"
	ReportReasonRetryLimit           ReportReason = "retry-limit"
	ReportReasonLandingRejected      ReportReason = "landing-rejected"
	ReportReasonContentOnBase        ReportReason = "content-on-base"
	ReportReasonLocalStepFailures    ReportReason = "local-step-failures"
	ReportReasonCheckRequestClosed   ReportReason = "check-request-closed"
	ReportReasonTargetMissing        ReportReason = "target-missing"
)

var reportReasons = []ReportReason{
	ReportReasonReplayConflict,
	ReportReasonBasicCheckFailed,
	ReportReasonCheckFailedRelated,
	ReportReasonCheckFailedUnrelated,
	ReportReasonCheckNotRetryable,
	ReportReasonRetryLimit,
	ReportReasonLandingRejected,
	ReportReasonContentOnBase,
	ReportReasonLocalStepFailures,
	ReportReasonCheckRequestClosed,
	ReportReasonTargetMissing,
}

// Valid reports whether v is one of the listed values.
func (v ReportReason) Valid() bool { return validEnum(v, reportReasons) }

// String returns the text of v.
func (v ReportReason) String() string { return string(v) }

// Values returns every value in its documented order.
func (ReportReason) Values() []ReportReason { return slices.Clone(reportReasons) }

// ParseReportReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseReportReason(s string) (ReportReason, error) {
	return parseEnum("report reason", s, reportReasons)
}

// VoidReason is why train voided a segment.
type VoidReason string

// The values of VoidReason; each constant's text is the text train uses.
const (
	VoidReasonCascaded              VoidReason = "cascaded"
	VoidReasonDisplacedByUrgent     VoidReason = "displaced-by-urgent"
	VoidReasonYieldedToPriority     VoidReason = "yielded-to-priority"
	VoidReasonTargetChanged         VoidReason = "target-changed"
	VoidReasonBranchChanged         VoidReason = "branch-changed"
	VoidReasonWaivedLandingRejected VoidReason = "waived-landing-rejected"
	VoidReasonDependencyUnmet       VoidReason = "dependency-unmet"
	VoidReasonUrgentRebuild         VoidReason = "urgent-rebuild"
	VoidReasonAnswered              VoidReason = "answered"
	VoidReasonFailureDeadline       VoidReason = "failure-deadline"
	VoidReasonCheckRequestClosed    VoidReason = "check-request-closed"
	VoidReasonTargetMissing         VoidReason = "target-missing"
	VoidReasonAlighted              VoidReason = "alighted"
)

var voidReasons = []VoidReason{
	VoidReasonCascaded,
	VoidReasonDisplacedByUrgent,
	VoidReasonYieldedToPriority,
	VoidReasonTargetChanged,
	VoidReasonBranchChanged,
	VoidReasonWaivedLandingRejected,
	VoidReasonDependencyUnmet,
	VoidReasonUrgentRebuild,
	VoidReasonAnswered,
	VoidReasonFailureDeadline,
	VoidReasonCheckRequestClosed,
	VoidReasonTargetMissing,
	VoidReasonAlighted,
}

// Valid reports whether v is one of the listed values.
func (v VoidReason) Valid() bool { return validEnum(v, voidReasons) }

// String returns the text of v.
func (v VoidReason) String() string { return string(v) }

// Values returns every value in its documented order.
func (VoidReason) Values() []VoidReason { return slices.Clone(voidReasons) }

// ParseVoidReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseVoidReason(s string) (VoidReason, error) {
	return parseEnum("void reason", s, voidReasons)
}

// FailureClass is how a check failed.
type FailureClass string

// The values of FailureClass; each constant's text is the text train uses.
const (
	FailureClassTestOrCode FailureClass = "test-or-code"
	FailureClassCancelled  FailureClass = "cancelled"
	FailureClassTimeout    FailureClass = "timeout"
	FailureClassNotStarted FailureClass = "not-started"
)

var failureClasses = []FailureClass{
	FailureClassTestOrCode,
	FailureClassCancelled,
	FailureClassTimeout,
	FailureClassNotStarted,
}

// Valid reports whether v is one of the listed values.
func (v FailureClass) Valid() bool { return validEnum(v, failureClasses) }

// String returns the text of v.
func (v FailureClass) String() string { return string(v) }

// Values returns every value in its documented order.
func (FailureClass) Values() []FailureClass { return slices.Clone(failureClasses) }

// ParseFailureClass returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseFailureClass(s string) (FailureClass, error) {
	return parseEnum("failure class", s, failureClasses)
}

// AnswerKind is the kind of an answer to a train report.
type AnswerKind string

// The values of AnswerKind; each constant's text is the text train uses.
const (
	AnswerKindFix          AnswerKind = "fix"
	AnswerKindRetry        AnswerKind = "retry"
	AnswerKindWaive        AnswerKind = "waive"
	AnswerKindWaitAhead    AnswerKind = "wait-ahead"
	AnswerKindRebuild      AnswerKind = "rebuild"
	AnswerKindLandAsLanded AnswerKind = "land-as-landed"
)

var answerKinds = []AnswerKind{
	AnswerKindFix,
	AnswerKindRetry,
	AnswerKindWaive,
	AnswerKindWaitAhead,
	AnswerKindRebuild,
	AnswerKindLandAsLanded,
}

// Valid reports whether v is one of the listed values.
func (v AnswerKind) Valid() bool { return validEnum(v, answerKinds) }

// String returns the text of v.
func (v AnswerKind) String() string { return string(v) }

// Values returns every value in its documented order.
func (AnswerKind) Values() []AnswerKind { return slices.Clone(answerKinds) }

// ParseAnswerKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseAnswerKind(s string) (AnswerKind, error) {
	return parseEnum("answer kind", s, answerKinds)
}

// TrainEventKind is the kind of a train event.
type TrainEventKind string

// The values of TrainEventKind; each constant's text is the text train uses.
const (
	TrainEventBoarded           TrainEventKind = "boarded"
	TrainEventVoided            TrainEventKind = "voided"
	TrainEventLanded            TrainEventKind = "landed"
	TrainEventNeedsAuthor       TrainEventKind = "needs-author"
	TrainEventNeedsJudgement    TrainEventKind = "needs-judgement"
	TrainEventYielded           TrainEventKind = "yielded"
	TrainEventTargetBroken      TrainEventKind = "target-broken"
	TrainEventTargetRecovered   TrainEventKind = "target-recovered"
	TrainEventLandedContentGone TrainEventKind = "landed-content-gone"
	TrainEventSandboxUnusable   TrainEventKind = "sandbox-unusable"
)

var trainEventKinds = []TrainEventKind{
	TrainEventBoarded,
	TrainEventVoided,
	TrainEventLanded,
	TrainEventNeedsAuthor,
	TrainEventNeedsJudgement,
	TrainEventYielded,
	TrainEventTargetBroken,
	TrainEventTargetRecovered,
	TrainEventLandedContentGone,
	TrainEventSandboxUnusable,
}

// Valid reports whether v is one of the listed values.
func (v TrainEventKind) Valid() bool { return validEnum(v, trainEventKinds) }

// String returns the text of v.
func (v TrainEventKind) String() string { return string(v) }

// Values returns every value in its documented order.
func (TrainEventKind) Values() []TrainEventKind { return slices.Clone(trainEventKinds) }

// ParseTrainEventKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTrainEventKind(s string) (TrainEventKind, error) {
	return parseEnum("train event kind", s, trainEventKinds)
}

// EntryNext is what happens to an entry after its segment was voided.
type EntryNext string

// The values of EntryNext; each constant's text is the text train uses.
const (
	EntryNextQueued         EntryNext = "queued"
	EntryNextAwaitingAnswer EntryNext = "awaiting-answer"
	EntryNextEnded          EntryNext = "ended"
)

var entryNexts = []EntryNext{
	EntryNextQueued,
	EntryNextAwaitingAnswer,
	EntryNextEnded,
}

// Valid reports whether v is one of the listed values.
func (v EntryNext) Valid() bool { return validEnum(v, entryNexts) }

// String returns the text of v.
func (v EntryNext) String() string { return string(v) }

// Values returns every value in its documented order.
func (EntryNext) Values() []EntryNext { return slices.Clone(entryNexts) }

// ParseEntryNext returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEntryNext(s string) (EntryNext, error) {
	return parseEnum("entry next", s, entryNexts)
}

// YieldCause is why an entry yielded its build location.
type YieldCause string

// The values of YieldCause; each constant's text is the text train uses.
const (
	YieldCauseHold   YieldCause = "hold"
	YieldCauseAlight YieldCause = "alight"
)

var yieldCauses = []YieldCause{
	YieldCauseHold,
	YieldCauseAlight,
}

// Valid reports whether v is one of the listed values.
func (v YieldCause) Valid() bool { return validEnum(v, yieldCauses) }

// String returns the text of v.
func (v YieldCause) String() string { return string(v) }

// Values returns every value in its documented order.
func (YieldCause) Values() []YieldCause { return slices.Clone(yieldCauses) }

// ParseYieldCause returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseYieldCause(s string) (YieldCause, error) {
	return parseEnum("yield cause", s, yieldCauses)
}

// SandboxCause is why the project sandbox cannot be used.
type SandboxCause string

// The values of SandboxCause; each constant's text is the text train uses.
const (
	SandboxCauseMountRejected      SandboxCause = "mount-rejected"
	SandboxCauseCredentialsMissing SandboxCause = "credentials-missing"
)

var sandboxCauses = []SandboxCause{
	SandboxCauseMountRejected,
	SandboxCauseCredentialsMissing,
}

// Valid reports whether v is one of the listed values.
func (v SandboxCause) Valid() bool { return validEnum(v, sandboxCauses) }

// String returns the text of v.
func (v SandboxCause) String() string { return string(v) }

// Values returns every value in its documented order.
func (SandboxCause) Values() []SandboxCause { return slices.Clone(sandboxCauses) }

// ParseSandboxCause returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseSandboxCause(s string) (SandboxCause, error) {
	return parseEnum("sandbox cause", s, sandboxCauses)
}

// EntryState is the state of a unit's train entry.
type EntryState string

// The values of EntryState; each constant's text is the text train uses.
const (
	EntryStateQueued         EntryState = "queued"
	EntryStateBuilding       EntryState = "building"
	EntryStateOnTrain        EntryState = "on-train"
	EntryStateAwaitingAnswer EntryState = "awaiting-answer"
	EntryStateLanded         EntryState = "landed"
	EntryStateAlighted       EntryState = "alighted"
)

var entryStates = []EntryState{
	EntryStateQueued,
	EntryStateBuilding,
	EntryStateOnTrain,
	EntryStateAwaitingAnswer,
	EntryStateLanded,
	EntryStateAlighted,
}

// Valid reports whether v is one of the listed values.
func (v EntryState) Valid() bool { return validEnum(v, entryStates) }

// String returns the text of v.
func (v EntryState) String() string { return string(v) }

// Values returns every value in its documented order.
func (EntryState) Values() []EntryState { return slices.Clone(entryStates) }

// ParseEntryState returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEntryState(s string) (EntryState, error) {
	return parseEnum("entry state", s, entryStates)
}

// NotApplicableReason is why an answer does not apply to a report.
type NotApplicableReason string

// The values of NotApplicableReason; each constant's text is the text train uses.
const (
	NotApplicableReasonNotAcceptedForReason NotApplicableReason = "not-accepted-for-reason"
	NotApplicableReasonNotRetryable         NotApplicableReason = "not-retryable"
	NotApplicableReasonWaiveIncomplete      NotApplicableReason = "waive-incomplete"
	NotApplicableReasonWaiveRefused         NotApplicableReason = "waive-refused"
)

var notApplicableReasons = []NotApplicableReason{
	NotApplicableReasonNotAcceptedForReason,
	NotApplicableReasonNotRetryable,
	NotApplicableReasonWaiveIncomplete,
	NotApplicableReasonWaiveRefused,
}

// Valid reports whether v is one of the listed values.
func (v NotApplicableReason) Valid() bool { return validEnum(v, notApplicableReasons) }

// String returns the text of v.
func (v NotApplicableReason) String() string { return string(v) }

// Values returns every value in its documented order.
func (NotApplicableReason) Values() []NotApplicableReason { return slices.Clone(notApplicableReasons) }

// ParseNotApplicableReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseNotApplicableReason(s string) (NotApplicableReason, error) {
	return parseEnum("not-applicable reason", s, notApplicableReasons)
}

// TrainParams are the parameters of a project's train. It is the port's own
// copy of the fields train accepts; train validates them.
type TrainParams struct {
	BasicCheckCommand string
	BuildCredentials  []string
	MaxSegments       int
	CheckPollInterval time.Duration
	MaxCheckRetries   int
	MaxLocalFailures  int
	StepTimeout       time.Duration
	FailureDeadline   time.Duration
}

// TrainDependency makes a unit's entry wait until Unit has reached Until.
type TrainDependency struct {
	Unit  ids.ItemID
	Until TrainStep
}

// SubmitRequest asks train to take a unit's approved change. Range.Base is
// excluded and Range.Tip included.
type SubmitRequest struct {
	Project       ids.ProjectID
	Unit          ids.ItemID
	Approval      ids.ApprovalID
	Target        string
	Urgent        bool
	Priority      Priority
	Range         CommitRange
	Dependencies  []TrainDependency
	BuildLocation string
}

// SubmitResult is what Submit did; Seq is the train's sequence after it.
type SubmitResult struct {
	Outcome TrainOutcome
	Seq     int64
}

// UpdateRequest changes the urgency, priority and dependencies of a unit's
// entry.
type UpdateRequest struct {
	Project      ids.ProjectID
	Unit         ids.ItemID
	Urgent       bool
	Priority     Priority
	Dependencies []TrainDependency
}

// AnswerRequest answers the train report numbered Report.
type AnswerRequest struct {
	Project ids.ProjectID
	Report  int64
	Answer  TrainAnswer
}

// TrainAnswer is an answer to a train report; the implementations are the six
// answer types below.
type TrainAnswer interface {
	Kind() AnswerKind
	trainAnswer()
}

// FixAnswer replaces the unit's range with one that contains the fixes.
type FixAnswer struct {
	Base, Tip Commit
	Fixes     []Commit
}

// RetryAnswer retries the failed check.
type RetryAnswer struct{}

// WaiveAnswer lets the entry land although a check failed.
type WaiveAnswer struct {
	Reason string
	By     ids.RunID
}

// WaitAheadAnswer waits for the entries ahead to land first.
type WaitAheadAnswer struct{}

// RebuildAnswer rebuilds the segment.
type RebuildAnswer struct{}

// LandAsLandedAnswer treats the unit's content as already landed.
type LandAsLandedAnswer struct{}

// Kind returns AnswerKindFix.
func (FixAnswer) Kind() AnswerKind { return AnswerKindFix }

// Kind returns AnswerKindRetry.
func (RetryAnswer) Kind() AnswerKind { return AnswerKindRetry }

// Kind returns AnswerKindWaive.
func (WaiveAnswer) Kind() AnswerKind { return AnswerKindWaive }

// Kind returns AnswerKindWaitAhead.
func (WaitAheadAnswer) Kind() AnswerKind { return AnswerKindWaitAhead }

// Kind returns AnswerKindRebuild.
func (RebuildAnswer) Kind() AnswerKind { return AnswerKindRebuild }

// Kind returns AnswerKindLandAsLanded.
func (LandAsLandedAnswer) Kind() AnswerKind { return AnswerKindLandAsLanded }

func (FixAnswer) trainAnswer()          {}
func (RetryAnswer) trainAnswer()        {}
func (WaiveAnswer) trainAnswer()        {}
func (WaitAheadAnswer) trainAnswer()    {}
func (RebuildAnswer) trainAnswer()      {}
func (LandAsLandedAnswer) trainAnswer() {}

// The rejections of Train, with the meaning train gives them. Each is a
// definite refusal: the call changed nothing.
var (
	ErrProjectUnknown            = errors.New("port: project is not registered with the train")
	ErrEmptyRange                = errors.New("port: commit range is empty")
	ErrUnitNotSubmitted          = errors.New("port: unit has no boarding entry in the project")
	ErrOtherActiveEntry          = errors.New("port: unit has another unfinished boarding entry")
	ErrNotYielded                = errors.New("port: the alighting entry has not yielded its build location yet")
	ErrReportUnknown             = errors.New("port: no such train report")
	ErrReportAnsweredDifferently = errors.New("port: train report was answered differently")
	ErrAnswerNotApplicable       = errors.New("port: answer does not apply to the train report")
	ErrLanding                   = errors.New("port: the entry is being landed")
)

var trainRejections = []error{
	ErrProjectUnknown, ErrEmptyRange, ErrUnitNotSubmitted, ErrOtherActiveEntry, ErrNotYielded,
	ErrReportUnknown, ErrReportAnsweredDifferently, ErrAnswerNotApplicable, ErrLanding,
}

// NotApplicableError is ErrAnswerNotApplicable naming the reason.
type NotApplicableError struct {
	Reason NotApplicableReason
}

// Error names the reason.
func (e *NotApplicableError) Error() string {
	return fmt.Sprintf("%s: %s", ErrAnswerNotApplicable, e.Reason)
}

// Unwrap returns ErrAnswerNotApplicable.
func (e *NotApplicableError) Unwrap() error { return ErrAnswerNotApplicable }

// IsRejection reports whether err is, or wraps, one of the nine rejections.
// ErrInvalidRequest is not a rejection.
func IsRejection(err error) bool {
	for _, r := range trainRejections {
		if errors.Is(err, r) {
			return true
		}
	}
	return false
}

// Train is what flow uses of the train module: the nine operations, the
// events, the fault state of each target branch, a unit's entry, and a
// project's parameters with their validation (design-flow
// "与合并列车交界的判定表", "目标分支故障" and "上限和策略参数"). Operations commit in
// train's own transaction. Reads take the caller's transaction or nil. A
// malformed request, including parameters train refuses, is ErrInvalidRequest;
// an error that is neither a rejection nor ErrInvalidRequest means the outcome
// is unknown and the same call may be repeated.
type Train interface {
	changeseq.Waiter

	// SetParams sets the parameters of a project's train.
	SetParams(ctx context.Context, project ids.ProjectID, p TrainParams) error
	// ValidateParams returns nil when train accepts p as a project's
	// parameters, otherwise an error wrapping ErrInvalidRequest that names
	// the fields it refuses. It needs no tenant.
	ValidateParams(p TrainParams) error
	// Submit puts a unit's approved change on the queue.
	Submit(ctx context.Context, req SubmitRequest) (SubmitResult, error)
	// Update changes the urgency, priority and dependencies of an entry.
	Update(ctx context.Context, req UpdateRequest) (TrainOutcome, error)
	// Answer answers a train report.
	Answer(ctx context.Context, req AnswerRequest) (TrainOutcome, error)
	// Alight takes a unit's entry off the train.
	Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (TrainOutcome, error)
	// Hold keeps a unit's entry from boarding.
	Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (TrainOutcome, error)
	// Release lifts a hold.
	Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (TrainOutcome, error)
	// Pause stops a project's train from building.
	Pause(ctx context.Context, project ids.ProjectID) error
	// Resume lets a paused train build again.
	Resume(ctx context.Context, project ids.ProjectID) error

	// Events returns up to limit events after the sequence number after.
	Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]TrainEvent, error)
	// TargetBranches returns the state of every target branch train knows.
	TargetBranches(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TargetBranchState, error)
	// Entry returns a unit's entry, or ErrUnitNotSubmitted when it never had one.
	Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (TrainEntry, error)
	// Params returns the current parameters of a project's train, train's
	// defaults before the first SetParams.
	Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (TrainParams, error)
}
