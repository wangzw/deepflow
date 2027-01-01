package port

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ErrInvalid is wrapped by the error of a port value that fails its own
// Validate or Parse, and by a request a port refuses as malformed.
var ErrInvalid = errors.New("port: invalid value")

// ItemKind is the kind of a ledger item.
type ItemKind string

// The values of ItemKind; each constant's text is the text the ledger uses.
const (
	ItemKindTask     ItemKind = "task"
	ItemKindUnit     ItemKind = "unit"
	ItemKindWorkItem ItemKind = "work-item"
)

var itemKinds = []ItemKind{
	ItemKindTask,
	ItemKindUnit,
	ItemKindWorkItem,
}

// Valid reports whether k is one of the listed values.
func (k ItemKind) Valid() bool { return validEnum(k, itemKinds) }

// String returns the text of k.
func (k ItemKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (ItemKind) Values() []ItemKind { return slices.Clone(itemKinds) }

// ParseItemKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseItemKind(s string) (ItemKind, error) { return parseEnum("item kind", s, itemKinds) }

// Status is the status of an item derived from its events.
type Status string

// The values of Status; each constant's text is the text the ledger uses.
const (
	StatusRegistered Status = "registered"
	StatusStarted    Status = "started"
	StatusLanded     Status = "landed"
	StatusCompleted  Status = "completed"
	StatusCancelled  Status = "cancelled"
)

var statuses = []Status{
	StatusRegistered,
	StatusStarted,
	StatusLanded,
	StatusCompleted,
	StatusCancelled,
}

// Valid reports whether k is one of the listed values.
func (k Status) Valid() bool { return validEnum(k, statuses) }

// String returns the text of k.
func (k Status) String() string { return string(k) }

// Values returns every value in its documented order.
func (Status) Values() []Status { return slices.Clone(statuses) }

// ParseStatus returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseStatus(s string) (Status, error) { return parseEnum("status", s, statuses) }

// EventKind is the kind of an event in an item's history.
type EventKind string

// The values of EventKind; each constant's text is the text the ledger uses.
const (
	EventCreated            EventKind = "created"
	EventIssueLinked        EventKind = "issue-linked"
	EventPlanRegistered     EventKind = "plan-registered"
	EventPlanActivated      EventKind = "plan-activated"
	EventPlanFailed         EventKind = "plan-failed"
	EventPlanInvalidated    EventKind = "plan-invalidated"
	EventDependencyArranged EventKind = "dependency-arranged"
	EventStarted            EventKind = "started"
	EventSubmitted          EventKind = "submitted"
	EventReturned           EventKind = "returned"
	EventApproved           EventKind = "approved"
	EventReworked           EventKind = "reworked"
	EventBoarded            EventKind = "boarded"
	EventVoided             EventKind = "voided"
	EventUnboarded          EventKind = "unboarded"
	EventLanded             EventKind = "landed"
	EventCompleted          EventKind = "completed"
	EventCancelled          EventKind = "cancelled"
	EventReopened           EventKind = "reopened"
	EventNoMoreUnits        EventKind = "no-more-units"
	EventVerificationPassed EventKind = "verification-passed"
	EventVerificationFailed EventKind = "verification-failed"
)

var eventKinds = []EventKind{
	EventCreated,
	EventIssueLinked,
	EventPlanRegistered,
	EventPlanActivated,
	EventPlanFailed,
	EventPlanInvalidated,
	EventDependencyArranged,
	EventStarted,
	EventSubmitted,
	EventReturned,
	EventApproved,
	EventReworked,
	EventBoarded,
	EventVoided,
	EventUnboarded,
	EventLanded,
	EventCompleted,
	EventCancelled,
	EventReopened,
	EventNoMoreUnits,
	EventVerificationPassed,
	EventVerificationFailed,
}

// Valid reports whether k is one of the listed values.
func (k EventKind) Valid() bool { return validEnum(k, eventKinds) }

// String returns the text of k.
func (k EventKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (EventKind) Values() []EventKind { return slices.Clone(eventKinds) }

// ParseEventKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEventKind(s string) (EventKind, error) { return parseEnum("event kind", s, eventKinds) }

// Until is the step of a counterpart that satisfies a dependency.
type Until string

// The values of Until; each constant's text is the text the ledger uses.
const (
	UntilStarted   Until = "started"
	UntilSubmitted Until = "submitted"
	UntilApproved  Until = "approved"
	UntilBoarded   Until = "boarded"
	UntilLanded    Until = "landed"
	UntilCompleted Until = "completed"
)

var untils = []Until{
	UntilStarted,
	UntilSubmitted,
	UntilApproved,
	UntilBoarded,
	UntilLanded,
	UntilCompleted,
}

// Valid reports whether k is one of the listed values.
func (k Until) Valid() bool { return validEnum(k, untils) }

// String returns the text of k.
func (k Until) String() string { return string(k) }

// Values returns every value in its documented order.
func (Until) Values() []Until { return slices.Clone(untils) }

// ParseUntil returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseUntil(s string) (Until, error) { return parseEnum("until", s, untils) }

// Blocks is the step of the waiting item that a dependency blocks.
type Blocks string

// The values of Blocks; each constant's text is the text the ledger uses.
const (
	BlocksPlan  Blocks = "plan"
	BlocksStart Blocks = "start"
	BlocksBoard Blocks = "board"
)

var blocksSteps = []Blocks{
	BlocksPlan,
	BlocksStart,
	BlocksBoard,
}

// Valid reports whether k is one of the listed values.
func (k Blocks) Valid() bool { return validEnum(k, blocksSteps) }

// String returns the text of k.
func (k Blocks) String() string { return string(k) }

// Values returns every value in its documented order.
func (Blocks) Values() []Blocks { return slices.Clone(blocksSteps) }

// ParseBlocks returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseBlocks(s string) (Blocks, error) { return parseEnum("blocks", s, blocksSteps) }

// ConstraintKind is whether an ordering requirement is a dependency or a wait.
type ConstraintKind string

// The values of ConstraintKind; each constant's text is the text the ledger uses.
const (
	ConstraintKindDependency ConstraintKind = "dependency"
	ConstraintKindWait       ConstraintKind = "wait"
)

var constraintKinds = []ConstraintKind{
	ConstraintKindDependency,
	ConstraintKindWait,
}

// Valid reports whether k is one of the listed values.
func (k ConstraintKind) Valid() bool { return validEnum(k, constraintKinds) }

// String returns the text of k.
func (k ConstraintKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (ConstraintKind) Values() []ConstraintKind { return slices.Clone(constraintKinds) }

// ParseConstraintKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseConstraintKind(s string) (ConstraintKind, error) {
	return parseEnum("constraint kind", s, constraintKinds)
}

// ConstraintValue is whether an ordering requirement is satisfied.
type ConstraintValue string

// The values of ConstraintValue; each constant's text is the text the ledger uses.
const (
	ConstraintValueMet      ConstraintValue = "met"
	ConstraintValueNotMet   ConstraintValue = "not-met"
	ConstraintValueNeverMet ConstraintValue = "never-met"
)

var constraintValues = []ConstraintValue{
	ConstraintValueMet,
	ConstraintValueNotMet,
	ConstraintValueNeverMet,
}

// Valid reports whether k is one of the listed values.
func (k ConstraintValue) Valid() bool { return validEnum(k, constraintValues) }

// String returns the text of k.
func (k ConstraintValue) String() string { return string(k) }

// Values returns every value in its documented order.
func (ConstraintValue) Values() []ConstraintValue { return slices.Clone(constraintValues) }

// ParseConstraintValue returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseConstraintValue(s string) (ConstraintValue, error) {
	return parseEnum("constraint value", s, constraintValues)
}

// Priority is the priority of a unit; the train port uses the same type.
type Priority string

// The values of Priority; each constant's text is the text the ledger uses.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

var priorities = []Priority{
	PriorityHigh,
	PriorityNormal,
}

// Valid reports whether k is one of the listed values.
func (k Priority) Valid() bool { return validEnum(k, priorities) }

// String returns the text of k.
func (k Priority) String() string { return string(k) }

// Values returns every value in its documented order.
func (Priority) Values() []Priority { return slices.Clone(priorities) }

// ParsePriority returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePriority(s string) (Priority, error) { return parseEnum("priority", s, priorities) }

// LedgerChangeKind is the kind of a change in the ledger's change stream.
type LedgerChangeKind string

// The values of LedgerChangeKind; each constant's text is the text the ledger uses.
const (
	LedgerChangeEvent              LedgerChangeKind = "event"
	LedgerChangeEventCorrected     LedgerChangeKind = "event-corrected"
	LedgerChangeEventDeleted       LedgerChangeKind = "event-deleted"
	LedgerChangeEventSized         LedgerChangeKind = "event-sized"
	LedgerChangeItemUpdated        LedgerChangeKind = "item-updated"
	LedgerChangeSubmissionUpdated  LedgerChangeKind = "submission-updated"
	LedgerChangeWaitStarted        LedgerChangeKind = "wait-started"
	LedgerChangeWaitCancelled      LedgerChangeKind = "wait-cancelled"
	LedgerChangeHoldPlaced         LedgerChangeKind = "hold-placed"
	LedgerChangeHoldUpdated        LedgerChangeKind = "hold-updated"
	LedgerChangeHoldReleased       LedgerChangeKind = "hold-released"
	LedgerChangeDecisionRecorded   LedgerChangeKind = "decision-recorded"
	LedgerChangeDecisionCorrected  LedgerChangeKind = "decision-corrected"
	LedgerChangePendingRaised      LedgerChangeKind = "pending-raised"
	LedgerChangePendingAnswered    LedgerChangeKind = "pending-answered"
	LedgerChangePendingWithdrawn   LedgerChangeKind = "pending-withdrawn"
	LedgerChangePendingNoted       LedgerChangeKind = "pending-noted"
	LedgerChangeConstraintMet      LedgerChangeKind = "constraint-met"
	LedgerChangeConstraintUnmet    LedgerChangeKind = "constraint-unmet"
	LedgerChangeConstraintNeverMet LedgerChangeKind = "constraint-never-met"
	LedgerChangeHoldItemEnded      LedgerChangeKind = "hold-item-ended"
	LedgerChangeUnitsEnded         LedgerChangeKind = "units-ended"
)

var ledgerChangeKinds = []LedgerChangeKind{
	LedgerChangeEvent,
	LedgerChangeEventCorrected,
	LedgerChangeEventDeleted,
	LedgerChangeEventSized,
	LedgerChangeItemUpdated,
	LedgerChangeSubmissionUpdated,
	LedgerChangeWaitStarted,
	LedgerChangeWaitCancelled,
	LedgerChangeHoldPlaced,
	LedgerChangeHoldUpdated,
	LedgerChangeHoldReleased,
	LedgerChangeDecisionRecorded,
	LedgerChangeDecisionCorrected,
	LedgerChangePendingRaised,
	LedgerChangePendingAnswered,
	LedgerChangePendingWithdrawn,
	LedgerChangePendingNoted,
	LedgerChangeConstraintMet,
	LedgerChangeConstraintUnmet,
	LedgerChangeConstraintNeverMet,
	LedgerChangeHoldItemEnded,
	LedgerChangeUnitsEnded,
}

// Valid reports whether k is one of the listed values.
func (k LedgerChangeKind) Valid() bool { return validEnum(k, ledgerChangeKinds) }

// String returns the text of k.
func (k LedgerChangeKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (LedgerChangeKind) Values() []LedgerChangeKind { return slices.Clone(ledgerChangeKinds) }

// ParseLedgerChangeKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseLedgerChangeKind(s string) (LedgerChangeKind, error) {
	return parseEnum("ledger change kind", s, ledgerChangeKinds)
}

// PendingKind is whether a pending item asks for a decision or reports a blocker.
type PendingKind string

// The values of PendingKind; each constant's text is the text the ledger uses.
const (
	PendingKindDecision PendingKind = "decision"
	PendingKindBlocker  PendingKind = "blocker"
)

var pendingKinds = []PendingKind{
	PendingKindDecision,
	PendingKindBlocker,
}

// Valid reports whether k is one of the listed values.
func (k PendingKind) Valid() bool { return validEnum(k, pendingKinds) }

// String returns the text of k.
func (k PendingKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (PendingKind) Values() []PendingKind { return slices.Clone(pendingKinds) }

// ParsePendingKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePendingKind(s string) (PendingKind, error) {
	return parseEnum("pending kind", s, pendingKinds)
}

// PendingStops is what a pending item stops.
type PendingStops string

// The values of PendingStops; each constant's text is the text the ledger uses.
const (
	PendingStopsAction PendingStops = "action"
	PendingStopsItem   PendingStops = "item"
)

var pendingStops = []PendingStops{
	PendingStopsAction,
	PendingStopsItem,
}

// Valid reports whether k is one of the listed values.
func (k PendingStops) Valid() bool { return validEnum(k, pendingStops) }

// String returns the text of k.
func (k PendingStops) String() string { return string(k) }

// Values returns every value in its documented order.
func (PendingStops) Values() []PendingStops { return slices.Clone(pendingStops) }

// ParsePendingStops returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePendingStops(s string) (PendingStops, error) {
	return parseEnum("pending stops", s, pendingStops)
}

// DecisionSource is who made a decision.
type DecisionSource string

// The values of DecisionSource; each constant's text is the text the ledger uses.
const (
	DecisionSourceSession DecisionSource = "session"
	DecisionSourceUser    DecisionSource = "user"
)

var decisionSources = []DecisionSource{
	DecisionSourceSession,
	DecisionSourceUser,
}

// Valid reports whether k is one of the listed values.
func (k DecisionSource) Valid() bool { return validEnum(k, decisionSources) }

// String returns the text of k.
func (k DecisionSource) String() string { return string(k) }

// Values returns every value in its documented order.
func (DecisionSource) Values() []DecisionSource { return slices.Clone(decisionSources) }

// ParseDecisionSource returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseDecisionSource(s string) (DecisionSource, error) {
	return parseEnum("decision source", s, decisionSources)
}

// ReturnKind is whether a return follows a first review or a later one.
type ReturnKind string

// The values of ReturnKind; each constant's text is the text the ledger uses.
const (
	ReturnKindReview   ReturnKind = "review"
	ReturnKindReReview ReturnKind = "re-review"
)

var returnKinds = []ReturnKind{
	ReturnKindReview,
	ReturnKindReReview,
}

// Valid reports whether k is one of the listed values.
func (k ReturnKind) Valid() bool { return validEnum(k, returnKinds) }

// String returns the text of k.
func (k ReturnKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (ReturnKind) Values() []ReturnKind { return slices.Clone(returnKinds) }

// ParseReturnKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseReturnKind(s string) (ReturnKind, error) { return parseEnum("return kind", s, returnKinds) }

// UnboardReason is why a unit left the merge train.
type UnboardReason string

// The values of UnboardReason; each constant's text is the text the ledger uses.
const (
	UnboardReasonRework UnboardReason = "rework"
	UnboardReasonWait   UnboardReason = "wait"
	UnboardReasonCancel UnboardReason = "cancel"
)

var unboardReasons = []UnboardReason{
	UnboardReasonRework,
	UnboardReasonWait,
	UnboardReasonCancel,
}

// Valid reports whether k is one of the listed values.
func (k UnboardReason) Valid() bool { return validEnum(k, unboardReasons) }

// String returns the text of k.
func (k UnboardReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (UnboardReason) Values() []UnboardReason { return slices.Clone(unboardReasons) }

// ParseUnboardReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseUnboardReason(s string) (UnboardReason, error) {
	return parseEnum("unboard reason", s, unboardReasons)
}

// PlanFailure is how a plan version failed.
type PlanFailure string

// The values of PlanFailure; each constant's text is the text the ledger uses.
const (
	PlanFailureValidation PlanFailure = "validation"
	PlanFailureComparison PlanFailure = "comparison"
)

var planFailures = []PlanFailure{
	PlanFailureValidation,
	PlanFailureComparison,
}

// Valid reports whether k is one of the listed values.
func (k PlanFailure) Valid() bool { return validEnum(k, planFailures) }

// String returns the text of k.
func (k PlanFailure) String() string { return string(k) }

// Values returns every value in its documented order.
func (PlanFailure) Values() []PlanFailure { return slices.Clone(planFailures) }

// ParsePlanFailure returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePlanFailure(s string) (PlanFailure, error) {
	return parseEnum("plan failure", s, planFailures)
}

// PlanInvalidation is how a plan version was invalidated.
type PlanInvalidation string

// The values of PlanInvalidation; each constant's text is the text the ledger uses.
const (
	PlanInvalidationWithdrawn         PlanInvalidation = "withdrawn"
	PlanInvalidationContinueAsPlanned PlanInvalidation = "continue-as-planned"
)

var planInvalidations = []PlanInvalidation{
	PlanInvalidationWithdrawn,
	PlanInvalidationContinueAsPlanned,
}

// Valid reports whether k is one of the listed values.
func (k PlanInvalidation) Valid() bool { return validEnum(k, planInvalidations) }

// String returns the text of k.
func (k PlanInvalidation) String() string { return string(k) }

// Values returns every value in its documented order.
func (PlanInvalidation) Values() []PlanInvalidation { return slices.Clone(planInvalidations) }

// ParsePlanInvalidation returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePlanInvalidation(s string) (PlanInvalidation, error) {
	return parseEnum("plan invalidation", s, planInvalidations)
}

// PlanVersionState is the state of a plan version.
type PlanVersionState string

// The values of PlanVersionState; each constant's text is the text the ledger uses.
const (
	PlanVersionStatePending     PlanVersionState = "pending"
	PlanVersionStateCurrent     PlanVersionState = "current"
	PlanVersionStateFailed      PlanVersionState = "failed"
	PlanVersionStateInvalidated PlanVersionState = "invalidated"
)

var planVersionStates = []PlanVersionState{
	PlanVersionStatePending,
	PlanVersionStateCurrent,
	PlanVersionStateFailed,
	PlanVersionStateInvalidated,
}

// Valid reports whether k is one of the listed values.
func (k PlanVersionState) Valid() bool { return validEnum(k, planVersionStates) }

// String returns the text of k.
func (k PlanVersionState) String() string { return string(k) }

// Values returns every value in its documented order.
func (PlanVersionState) Values() []PlanVersionState { return slices.Clone(planVersionStates) }

// ParsePlanVersionState returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePlanVersionState(s string) (PlanVersionState, error) {
	return parseEnum("plan version state", s, planVersionStates)
}

// IssueOwner is who owns a review issue.
type IssueOwner string

// The values of IssueOwner; each constant's text is the text the ledger uses.
const (
	IssueOwnerImplementation IssueOwner = "implementation"
	IssueOwnerPlan           IssueOwner = "plan"
	IssueOwnerOtherUnits     IssueOwner = "other_units"
)

var issueOwners = []IssueOwner{
	IssueOwnerImplementation,
	IssueOwnerPlan,
	IssueOwnerOtherUnits,
}

// Valid reports whether k is one of the listed values.
func (k IssueOwner) Valid() bool { return validEnum(k, issueOwners) }

// String returns the text of k.
func (k IssueOwner) String() string { return string(k) }

// Values returns every value in its documented order.
func (IssueOwner) Values() []IssueOwner { return slices.Clone(issueOwners) }

// ParseIssueOwner returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseIssueOwner(s string) (IssueOwner, error) { return parseEnum("issue owner", s, issueOwners) }

// RegistrantKind is who registers a ledger write.
type RegistrantKind string

// The values of RegistrantKind; each constant's text is the text the ledger uses.
const (
	RegistrantKindEngine  RegistrantKind = "engine"
	RegistrantKindRun     RegistrantKind = "run"
	RegistrantKindControl RegistrantKind = "control"
)

var registrantKinds = []RegistrantKind{
	RegistrantKindEngine,
	RegistrantKindRun,
	RegistrantKindControl,
}

// Valid reports whether k is one of the listed values.
func (k RegistrantKind) Valid() bool { return validEnum(k, registrantKinds) }

// String returns the text of k.
func (k RegistrantKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (RegistrantKind) Values() []RegistrantKind { return slices.Clone(registrantKinds) }

// ParseRegistrantKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseRegistrantKind(s string) (RegistrantKind, error) {
	return parseEnum("registrant kind", s, registrantKinds)
}

// CauseKind is what caused a ledger write.
type CauseKind string

// The values of CauseKind; each constant's text is the text the ledger uses.
const (
	CauseKindEvent       CauseKind = "event"
	CauseKindDecision    CauseKind = "decision"
	CauseKindPending     CauseKind = "pending"
	CauseKindRun         CauseKind = "run"
	CauseKindTrainReport CauseKind = "train-report"
	CauseKindControl     CauseKind = "control"
)

var causeKinds = []CauseKind{
	CauseKindEvent,
	CauseKindDecision,
	CauseKindPending,
	CauseKindRun,
	CauseKindTrainReport,
	CauseKindControl,
}

// Valid reports whether k is one of the listed values.
func (k CauseKind) Valid() bool { return validEnum(k, causeKinds) }

// String returns the text of k.
func (k CauseKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (CauseKind) Values() []CauseKind { return slices.Clone(causeKinds) }

// ParseCauseKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCauseKind(s string) (CauseKind, error) { return parseEnum("cause kind", s, causeKinds) }

// RecordKind is the kind of a ledger record.
type RecordKind string

// The values of RecordKind; each constant's text is the text the ledger uses.
const (
	RecordKindProject     RecordKind = "project"
	RecordKindItem        RecordKind = "item"
	RecordKindEvent       RecordKind = "event"
	RecordKindConstraint  RecordKind = "constraint"
	RecordKindHold        RecordKind = "hold"
	RecordKindPlanVersion RecordKind = "plan-version"
	RecordKindSubmission  RecordKind = "submission"
	RecordKindApproval    RecordKind = "approval"
	RecordKindDecision    RecordKind = "decision"
	RecordKindPending     RecordKind = "pending"
	RecordKindChange      RecordKind = "change"
)

var recordKinds = []RecordKind{
	RecordKindProject,
	RecordKindItem,
	RecordKindEvent,
	RecordKindConstraint,
	RecordKindHold,
	RecordKindPlanVersion,
	RecordKindSubmission,
	RecordKindApproval,
	RecordKindDecision,
	RecordKindPending,
	RecordKindChange,
}

// Valid reports whether k is one of the listed values.
func (k RecordKind) Valid() bool { return validEnum(k, recordKinds) }

// String returns the text of k.
func (k RecordKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (RecordKind) Values() []RecordKind { return slices.Clone(recordKinds) }

// ParseRecordKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseRecordKind(s string) (RecordKind, error) { return parseEnum("record kind", s, recordKinds) }

// Ended reports whether the status is one of the three that end an item.
func (k Status) Ended() bool {
	return k == StatusLanded || k == StatusCompleted || k == StatusCancelled
}

// Reconsider reports whether the engine reconsiders the item after reading a
// change of this kind (design-ledger "账的变化", column 引擎读到之后).
func (k LedgerChangeKind) Reconsider() bool {
	switch k {
	case LedgerChangeEventCorrected, LedgerChangeEventSized, LedgerChangeDecisionCorrected, LedgerChangePendingNoted:
		return false
	}
	return true
}

// HoldID is the ledger's identifier of a hold. It is opaque to flow and is
// converted by text until the ledger provides its own identifier type.
type HoldID string

// Registrant says who registers a write: Run is set exactly for the run
// kind, Control exactly for the control kind.
type Registrant struct {
	Kind    RegistrantKind
	Run     ids.RunID
	Control string
}

// Cause names what caused a write; exactly the field of its kind is set and
// the zero value means none. Report is a train report number.
type Cause struct {
	Kind     CauseKind
	Event    ids.EventID
	Decision ids.DecisionID
	Pending  ids.PendingID
	Run      ids.RunID
	Report   int64
	Control  string
}

// By is who registers a write, what caused it and its one-line reason.
type By struct {
	Registrant Registrant
	Cause      Cause
	Reason     string
}

// Commit is a commit identifier.
type Commit string

// CommitRange is the commits of a submission: Base is excluded, Tip included.
type CommitRange struct {
	Base, Tip Commit
}

// Artifact is a file registered with the ledger and its digest.
type Artifact struct {
	Path, Digest string
}

// IssueRef is an opaque reference to an issue on the code hosting platform.
type IssueRef struct {
	Ref, URL string
}

// ChangeSize counts changed lines by class.
type ChangeSize struct {
	Files                            int
	CodeAdded, CodeDeleted           int
	TestAdded, TestDeleted           int
	DocAdded, DocDeleted             int
	GeneratedAdded, GeneratedDeleted int
}

// ReviewIssue is one issue of a review return.
type ReviewIssue struct {
	ID    string
	Owner IssueOwner
	Text  string
}

// IntroducedBy names the units that introduced a fix's defect, or says they
// are unknown; exactly one of the two is set.
type IntroducedBy struct {
	Units   []ids.ItemID
	Unknown string
}

// Origin is where a task came from; exactly one field is set.
type Origin struct {
	Requirement ids.RequirementID
	Report      ids.ReportID
}

// Basis is what a decision rests on; exactly one field is set.
type Basis struct {
	Grant   string
	Pending ids.PendingID
}

// DecisionValue is a decision as the query "决策" gives it. Basis is nil when
// the decision has none; RejectedIssues are the ids of the review issues it
// rejects; At is when it was registered.
type DecisionValue struct {
	ID             ids.DecisionID
	Project        ids.ProjectID
	Item           ids.ItemID
	Source         DecisionSource
	Question       string
	Options        []string
	Choice         string
	Rationale      string
	Undo           string
	Basis          *Basis
	RejectedIssues []string
	At             time.Time
}

// HoldAwaiting is what a hold waits for: a pending item, or a change that
// flow names. Both are empty when it waits for nothing.
type HoldAwaiting struct {
	Pending ids.PendingID
	Change  string
}

// Dependency is a dependency or a wait named by its parts; it has no
// identifier of its own (design-ledger "依赖的写法"). A dependency carries
// Until and Blocks; a wait carries neither.
type Dependency struct {
	Kind        ConstraintKind
	Waiting     ids.ItemID
	Counterpart ids.ItemID
	Until       Until
	Blocks      Blocks
}

// Validate checks the dependency against the rules of design-ledger
// "依赖的写法"; a failure wraps ErrInvalid and names the field.
func (d Dependency) Validate() error {
	if !d.Kind.Valid() {
		return fmt.Errorf("%w: dependency kind %q", ErrInvalid, d.Kind)
	}
	if d.Waiting == "" {
		return fmt.Errorf("%w: dependency waiting item is empty", ErrInvalid)
	}
	if d.Counterpart == "" {
		return fmt.Errorf("%w: dependency counterpart is empty", ErrInvalid)
	}
	if d.Waiting == d.Counterpart {
		return fmt.Errorf("%w: dependency waiting item and counterpart are both %s", ErrInvalid, d.Waiting)
	}
	if d.Kind == ConstraintKindWait {
		if d.Until != "" {
			return fmt.Errorf("%w: a wait has no until, got %q", ErrInvalid, d.Until)
		}
		if d.Blocks != "" {
			return fmt.Errorf("%w: a wait has no blocks, got %q", ErrInvalid, d.Blocks)
		}
		return nil
	}
	if !d.Until.Valid() {
		return fmt.Errorf("%w: dependency until %q", ErrInvalid, d.Until)
	}
	if !d.Blocks.Valid() {
		return fmt.Errorf("%w: dependency blocks %q", ErrInvalid, d.Blocks)
	}
	return nil
}

// DependencySpec is a dependency of a known item as an item update adds or
// removes it.
type DependencySpec struct {
	On     ids.ItemID
	Until  Until
	Blocks Blocks
	Reason string
}
