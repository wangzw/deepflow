package train

import "github.com/wangzw/deepflow/internal/base/ids"

// Commit is a full Git object name: 40 or 64 lowercase hexadecimal characters.
type Commit string

// CommitRange is a unit's own approved commits, From excluded and To included.
type CommitRange struct {
	From, To Commit
}

// Priority is a boarding entry's priority.
type Priority string

// Priorities.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

// Step is a point in another unit's life that a boarding dependency can wait for.
type Step string

// Steps a dependency may wait for.
const (
	StepBoarded Step = "boarded"
	StepLanded  Step = "landed"
)

// Dependency is a boarding dependency on another unit of the same project.
type Dependency struct {
	Unit  ids.ItemID
	Until Step
}

// ReportNumber is a train report's number: positive, unique within a project
// and strictly increasing in the order reports are issued.
type ReportNumber int64

// SegmentID identifies a segment; train generates it and callers treat it as opaque.
type SegmentID string

// EntryState is a boarding entry's state.
type EntryState string

// Boarding entry states.
const (
	EntryQueued         EntryState = "queued"
	EntryBuilding       EntryState = "building"
	EntryOnTrain        EntryState = "on-train"
	EntryAwaitingAnswer EntryState = "awaiting-answer"
	EntryLanded         EntryState = "landed"
	EntryAlighted       EntryState = "alighted"
)

// SegmentState is a segment's state.
type SegmentState string

// Segment states.
const (
	SegmentAwaitingCheck SegmentState = "awaiting-check"
	SegmentChecking      SegmentState = "checking"
	SegmentPassed        SegmentState = "passed"
	SegmentFailed        SegmentState = "failed"
	SegmentLanded        SegmentState = "landed"
	SegmentVoided        SegmentState = "voided"
)

// Outcome is the result of an operation that was not rejected.
type Outcome string

// Operation outcomes.
const (
	// OutcomeApplied means the operation changed state.
	OutcomeApplied Outcome = "applied"
	// OutcomeUnchanged means the state already was as requested.
	OutcomeUnchanged Outcome = "unchanged"
	// OutcomeLanded means the boarding entry had already landed and nothing changed.
	OutcomeLanded Outcome = "landed"
	// OutcomeAlighted means the entry had already ended by alighting and nothing changed.
	OutcomeAlighted Outcome = "alighted"
	// OutcomeAsRebuild means a retry, waive or wait-for-ahead answer was recorded
	// and will be carried out as a rebuild because the segment was voided after the report.
	OutcomeAsRebuild Outcome = "as-rebuild"
)

// ReportKind tells who a train report needs.
type ReportKind string

// Report kinds.
const (
	ReportNeedsAuthor    ReportKind = "needs-author"
	ReportNeedsJudgement ReportKind = "needs-judgement"
)

// ReportReason is why a train report was issued.
type ReportReason string

// Report reasons. The first three need the author, the rest need judgement.
const (
	ReasonReplayConflict     ReportReason = "replay-conflict"
	ReasonBasicCheckFailed   ReportReason = "basic-check-failed"
	ReasonCheckFailedRelated ReportReason = "check-failed-related"

	ReasonCheckFailedUnrelated ReportReason = "check-failed-unrelated"
	ReasonCheckNotRetryable    ReportReason = "check-not-retryable"
	ReasonRetryLimit           ReportReason = "retry-limit"
	ReasonLandingRejected      ReportReason = "landing-rejected"
	ReasonContentOnBase        ReportReason = "content-on-base"
	ReasonLocalStepFailures    ReportReason = "local-step-failures"
	ReasonCheckRequestClosed   ReportReason = "check-request-closed"
	ReasonTargetMissing        ReportReason = "target-missing"
)

// VoidReason is why a segment was voided.
type VoidReason string

// Void reasons.
const (
	VoidCascaded              VoidReason = "cascaded"
	VoidDisplacedByUrgent     VoidReason = "displaced-by-urgent"
	VoidYieldedToPriority     VoidReason = "yielded-to-priority"
	VoidTargetChanged         VoidReason = "target-changed"
	VoidBranchChanged         VoidReason = "branch-changed"
	VoidWaivedLandingRejected VoidReason = "waived-landing-rejected"
	VoidDependencyUnmet       VoidReason = "dependency-unmet"
	VoidUrgentRebuild         VoidReason = "urgent-rebuild"
	VoidAnswered              VoidReason = "answered"
	VoidFailureDeadline       VoidReason = "failure-deadline"
	VoidCheckRequestClosed    VoidReason = "check-request-closed"
	VoidTargetMissing         VoidReason = "target-missing"
	VoidAlighted              VoidReason = "alighted"
)

// FailureClass classifies why a check failed.
type FailureClass string

// Failure classes.
const (
	FailureTestOrCode FailureClass = "test-or-code"
	FailureCancelled  FailureClass = "cancelled"
	FailureTimeout    FailureClass = "timeout"
	FailureNotStarted FailureClass = "not-started"
)

// AnswerKind is the kind of an answer to a train report.
type AnswerKind string

// Answer kinds.
const (
	AnswerFix          AnswerKind = "fix"
	AnswerRetry        AnswerKind = "retry"
	AnswerWaive        AnswerKind = "waive"
	AnswerWaitAhead    AnswerKind = "wait-ahead"
	AnswerRebuild      AnswerKind = "rebuild"
	AnswerLandAsLanded AnswerKind = "land-as-landed"
)
