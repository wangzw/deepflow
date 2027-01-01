package ledger

import "slices"

// ItemKind is the kind of an item: a task, a unit or a work item.
type ItemKind string

// The item kinds.
const (
	ItemTask     ItemKind = "task"
	ItemUnit     ItemKind = "unit"
	ItemWorkItem ItemKind = "work-item"
)

var itemKinds = []ItemKind{ItemTask, ItemUnit, ItemWorkItem}

// Valid reports whether k is one of the item kinds.
func (k ItemKind) Valid() bool { return slices.Contains(itemKinds, k) }

// Values returns the item kinds in the order listed.
func (ItemKind) Values() []ItemKind { return slices.Clone(itemKinds) }

// Status is the current status of an item, derived from its latest
// status-changing event.
type Status string

// The statuses.
const (
	StatusRegistered Status = "registered"
	StatusStarted    Status = "started"
	StatusLanded     Status = "landed"
	StatusCompleted  Status = "completed"
	StatusCancelled  Status = "cancelled"
)

var statuses = []Status{StatusRegistered, StatusStarted, StatusLanded, StatusCompleted, StatusCancelled}

// Valid reports whether s is one of the statuses.
func (s Status) Valid() bool { return slices.Contains(statuses, s) }

// Values returns the statuses in the order listed.
func (Status) Values() []Status { return slices.Clone(statuses) }

// Ended reports whether s is a status in which the item has ended: landed,
// completed or cancelled.
func (s Status) Ended() bool {
	return s == StatusLanded || s == StatusCompleted || s == StatusCancelled
}

// EventKind is the kind of an event on the ledger.
type EventKind string

// The event kinds.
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
	EventCreated, EventIssueLinked, EventPlanRegistered, EventPlanActivated, EventPlanFailed,
	EventPlanInvalidated, EventDependencyArranged, EventStarted, EventSubmitted, EventReturned,
	EventApproved, EventReworked, EventBoarded, EventVoided, EventUnboarded, EventLanded,
	EventCompleted, EventCancelled, EventReopened, EventNoMoreUnits, EventVerificationPassed,
	EventVerificationFailed,
}

var (
	plannedItems = []ItemKind{ItemTask, ItemUnit}
	unitOnly     = []ItemKind{ItemUnit}
	taskOnly     = []ItemKind{ItemTask}
)

var eventItems = map[EventKind][]ItemKind{
	EventCreated:            itemKinds,
	EventIssueLinked:        plannedItems,
	EventPlanRegistered:     plannedItems,
	EventPlanActivated:      plannedItems,
	EventPlanFailed:         plannedItems,
	EventPlanInvalidated:    plannedItems,
	EventDependencyArranged: unitOnly,
	EventStarted:            {ItemUnit, ItemWorkItem},
	EventSubmitted:          unitOnly,
	EventReturned:           unitOnly,
	EventApproved:           unitOnly,
	EventReworked:           unitOnly,
	EventBoarded:            unitOnly,
	EventVoided:             unitOnly,
	EventUnboarded:          unitOnly,
	EventLanded:             unitOnly,
	EventCompleted:          itemKinds,
	EventCancelled:          itemKinds,
	EventReopened:           taskOnly,
	EventNoMoreUnits:        taskOnly,
	EventVerificationPassed: taskOnly,
	EventVerificationFailed: taskOnly,
}

// Valid reports whether e is one of the event kinds.
func (e EventKind) Valid() bool { return slices.Contains(eventKinds, e) }

// Values returns the event kinds in the order listed.
func (EventKind) Values() []EventKind { return slices.Clone(eventKinds) }

// AppliesTo reports whether an event of kind e may be registered on an item of
// kind k. EventCompleted on a unit means the unit completed without commits.
func (e EventKind) AppliesTo(k ItemKind) bool { return slices.Contains(eventItems[e], k) }

// ChangesStatus reports whether an event of kind e sets the status of its
// item: created, started, landed, completed, cancelled and reopened do.
func (e EventKind) ChangesStatus() bool {
	switch e {
	case EventCreated, EventStarted, EventLanded, EventCompleted, EventCancelled, EventReopened:
		return true
	}
	return false
}

// Deletable reports whether an event of kind e on an item of kind k may be
// deleted. Creation, a unit's start and landing may not; neither may an
// invalid kind.
func (e EventKind) Deletable(k ItemKind) bool {
	switch e {
	case EventCreated, EventLanded:
		return false
	case EventStarted:
		return k != ItemUnit
	}
	return e.Valid()
}

// Recordable reports whether an event of kind e is registered through
// Writer.RecordEvent. Created, plan-registered and submitted are not: only
// CreateItems, RegisterPlanVersion and RegisterSubmission write them. An
// invalid kind is not recordable either.
func (e EventKind) Recordable() bool {
	switch e {
	case EventCreated, EventPlanRegistered, EventSubmitted:
		return false
	}
	return e.Valid()
}

// Until is the step of the counterpart that a dependency waits for. Each value
// is the identifier of the event that marks the step. The texts equal agent's
// result kinds, which flow passes to the ledger unchanged.
type Until string

// The steps a dependency may wait for.
const (
	UntilStarted   Until = "started"
	UntilSubmitted Until = "submitted"
	UntilApproved  Until = "approved"
	UntilBoarded   Until = "boarded"
	UntilLanded    Until = "landed"
	UntilCompleted Until = "completed"
)

var untils = []Until{UntilStarted, UntilSubmitted, UntilApproved, UntilBoarded, UntilLanded, UntilCompleted}

var untilsByCounterpart = map[ItemKind][]Until{
	ItemTask:     {UntilCompleted},
	ItemUnit:     untils,
	ItemWorkItem: {UntilStarted, UntilCompleted},
}

// Valid reports whether u is one of the steps.
func (u Until) Valid() bool { return slices.Contains(untils, u) }

// Values returns the steps in the order listed.
func (Until) Values() []Until { return slices.Clone(untils) }

// ValidUntil reports whether a dependency on a counterpart of kind counterpart
// may wait for step u: a task only for completed, a unit for every step, a
// work item for started and completed.
func ValidUntil(counterpart ItemKind, u Until) bool {
	return slices.Contains(untilsByCounterpart[counterpart], u)
}

// Blocks is the step of the waiting item that a dependency holds back. The
// texts equal agent's result kinds, which flow passes to the ledger unchanged.
type Blocks string

// The steps a dependency may hold back.
const (
	BlocksPlan  Blocks = "plan"
	BlocksStart Blocks = "start"
	BlocksBoard Blocks = "board"
)

var blocks = []Blocks{BlocksPlan, BlocksStart, BlocksBoard}

var blocksByWaiting = map[ItemKind][]Blocks{
	ItemUnit:     blocks,
	ItemWorkItem: {BlocksStart},
}

// Valid reports whether b is one of the steps.
func (b Blocks) Valid() bool { return slices.Contains(blocks, b) }

// Values returns the steps in the order listed.
func (Blocks) Values() []Blocks { return slices.Clone(blocks) }

// ValidBlocks reports whether a dependency carried by an item of kind waiting
// may hold back step b: a unit every step, a work item only start, a task
// none, since tasks carry no dependency.
func ValidBlocks(waiting ItemKind, b Blocks) bool {
	return slices.Contains(blocksByWaiting[waiting], b)
}

// ConstraintKind tells a dependency from a wait.
type ConstraintKind string

// The constraint kinds.
const (
	ConstraintDependency ConstraintKind = "dependency"
	ConstraintWait       ConstraintKind = "wait"
)

var constraintKinds = []ConstraintKind{ConstraintDependency, ConstraintWait}

// Valid reports whether k is one of the constraint kinds.
func (k ConstraintKind) Valid() bool { return slices.Contains(constraintKinds, k) }

// Values returns the constraint kinds in the order listed.
func (ConstraintKind) Values() []ConstraintKind { return slices.Clone(constraintKinds) }

// ConstraintValue is the derived value of a dependency or wait.
type ConstraintValue string

// The constraint values.
const (
	Met      ConstraintValue = "met"
	NotMet   ConstraintValue = "not-met"
	NeverMet ConstraintValue = "never-met"
)

var constraintValues = []ConstraintValue{Met, NotMet, NeverMet}

// Valid reports whether v is one of the constraint values.
func (v ConstraintValue) Valid() bool { return slices.Contains(constraintValues, v) }

// Values returns the constraint values in the order listed.
func (ConstraintValue) Values() []ConstraintValue { return slices.Clone(constraintValues) }

// Priority is the priority of a unit. An empty priority given when a unit is
// created means PriorityHigh for a fix unit and PriorityNormal for any other.
// The texts equal agent's result kinds and train's priorities.
type Priority string

// The priorities.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

var priorities = []Priority{PriorityHigh, PriorityNormal}

// Valid reports whether p is one of the priorities.
func (p Priority) Valid() bool { return slices.Contains(priorities, p) }

// Values returns the priorities in the order listed.
func (Priority) Values() []Priority { return slices.Clone(priorities) }

// ChangeKind is the kind of a change in the ledger's change log.
type ChangeKind string

// The change kinds.
const (
	ChangeEvent              ChangeKind = "event"
	ChangeEventCorrected     ChangeKind = "event-corrected"
	ChangeEventDeleted       ChangeKind = "event-deleted"
	ChangeEventSized         ChangeKind = "event-sized"
	ChangeItemUpdated        ChangeKind = "item-updated"
	ChangeSubmissionUpdated  ChangeKind = "submission-updated"
	ChangeWaitStarted        ChangeKind = "wait-started"
	ChangeWaitCancelled      ChangeKind = "wait-cancelled"
	ChangeHoldPlaced         ChangeKind = "hold-placed"
	ChangeHoldUpdated        ChangeKind = "hold-updated"
	ChangeHoldReleased       ChangeKind = "hold-released"
	ChangeDecisionRecorded   ChangeKind = "decision-recorded"
	ChangeDecisionCorrected  ChangeKind = "decision-corrected"
	ChangePendingRaised      ChangeKind = "pending-raised"
	ChangePendingAnswered    ChangeKind = "pending-answered"
	ChangePendingWithdrawn   ChangeKind = "pending-withdrawn"
	ChangePendingNoted       ChangeKind = "pending-noted"
	ChangeConstraintMet      ChangeKind = "constraint-met"
	ChangeConstraintUnmet    ChangeKind = "constraint-unmet"
	ChangeConstraintNeverMet ChangeKind = "constraint-never-met"
	ChangeHoldItemEnded      ChangeKind = "hold-item-ended"
	ChangeUnitsEnded         ChangeKind = "units-ended"
)

var changeKinds = []ChangeKind{
	ChangeEvent, ChangeEventCorrected, ChangeEventDeleted, ChangeEventSized, ChangeItemUpdated,
	ChangeSubmissionUpdated, ChangeWaitStarted, ChangeWaitCancelled, ChangeHoldPlaced,
	ChangeHoldUpdated, ChangeHoldReleased, ChangeDecisionRecorded, ChangeDecisionCorrected,
	ChangePendingRaised, ChangePendingAnswered, ChangePendingWithdrawn, ChangePendingNoted,
	ChangeConstraintMet, ChangeConstraintUnmet, ChangeConstraintNeverMet, ChangeHoldItemEnded,
	ChangeUnitsEnded,
}

// Valid reports whether k is one of the change kinds.
func (k ChangeKind) Valid() bool { return slices.Contains(changeKinds, k) }

// Values returns the change kinds in the order listed.
func (ChangeKind) Values() []ChangeKind { return slices.Clone(changeKinds) }

// Reconsider reports whether the engine judges its items again after reading a
// change of kind k. It is false for event-corrected, event-sized,
// decision-corrected and pending-noted, and for an invalid kind.
func (k ChangeKind) Reconsider() bool {
	switch k {
	case ChangeEventCorrected, ChangeEventSized, ChangeDecisionCorrected, ChangePendingNoted:
		return false
	}
	return k.Valid()
}

// PendingKind tells whether a pending item asks the user for a decision or
// reports a blocker only the user can clear. The texts equal agent's result
// kinds, which flow passes to the ledger unchanged.
type PendingKind string

// The pending kinds.
const (
	PendingKindDecision PendingKind = "decision"
	PendingKindBlocker  PendingKind = "blocker"
)

var pendingKinds = []PendingKind{PendingKindDecision, PendingKindBlocker}

// Valid reports whether k is one of the pending kinds.
func (k PendingKind) Valid() bool { return slices.Contains(pendingKinds, k) }

// Values returns the pending kinds in the order listed.
func (PendingKind) Values() []PendingKind { return slices.Clone(pendingKinds) }

// PendingStops tells whether a pending item stops one action or the whole
// item. The texts equal agent's result kinds, which flow passes to the ledger
// unchanged.
type PendingStops string

// What a pending item can stop.
const (
	PendingStopsAction PendingStops = "action"
	PendingStopsItem   PendingStops = "item"
)

var pendingStops = []PendingStops{PendingStopsAction, PendingStopsItem}

// Valid reports whether s is one of the values.
func (s PendingStops) Valid() bool { return slices.Contains(pendingStops, s) }

// Values returns the values in the order listed.
func (PendingStops) Values() []PendingStops { return slices.Clone(pendingStops) }

// DecisionSource tells whether a session or the user made a decision.
type DecisionSource string

// The decision sources.
const (
	DecisionSourceSession DecisionSource = "session"
	DecisionSourceUser    DecisionSource = "user"
)

var decisionSources = []DecisionSource{DecisionSourceSession, DecisionSourceUser}

// Valid reports whether s is one of the decision sources.
func (s DecisionSource) Valid() bool { return slices.Contains(decisionSources, s) }

// Values returns the decision sources in the order listed.
func (DecisionSource) Values() []DecisionSource { return slices.Clone(decisionSources) }

// ReturnKind tells whether a review or a re-review returned a submission.
type ReturnKind string

// The return kinds.
const (
	ReturnKindReview   ReturnKind = "review"
	ReturnKindReReview ReturnKind = "re-review"
)

var returnKinds = []ReturnKind{ReturnKindReview, ReturnKindReReview}

// Valid reports whether k is one of the return kinds.
func (k ReturnKind) Valid() bool { return slices.Contains(returnKinds, k) }

// Values returns the return kinds in the order listed.
func (ReturnKind) Values() []ReturnKind { return slices.Clone(returnKinds) }

// UnboardReason tells why a unit left the merge train: to be reworked, to
// wait, or because it is cancelled.
type UnboardReason string

// The reasons for leaving the train.
const (
	UnboardReasonRework UnboardReason = "rework"
	UnboardReasonWait   UnboardReason = "wait"
	UnboardReasonCancel UnboardReason = "cancel"
)

var unboardReasons = []UnboardReason{UnboardReasonRework, UnboardReasonWait, UnboardReasonCancel}

// Valid reports whether r is one of the reasons.
func (r UnboardReason) Valid() bool { return slices.Contains(unboardReasons, r) }

// Values returns the reasons in the order listed.
func (UnboardReason) Values() []UnboardReason { return slices.Clone(unboardReasons) }

// PlanFailure tells whether a plan version failed validation or comparison.
type PlanFailure string

// The plan failures.
const (
	PlanFailureValidation PlanFailure = "validation"
	PlanFailureComparison PlanFailure = "comparison"
)

var planFailures = []PlanFailure{PlanFailureValidation, PlanFailureComparison}

// Valid reports whether f is one of the plan failures.
func (f PlanFailure) Valid() bool { return slices.Contains(planFailures, f) }

// Values returns the plan failures in the order listed.
func (PlanFailure) Values() []PlanFailure { return slices.Clone(planFailures) }

// PlanInvalidation tells why a plan version can no longer take effect: it was
// withdrawn, or the work continues as the earlier plan says.
type PlanInvalidation string

// The plan invalidations.
const (
	PlanInvalidationWithdrawn         PlanInvalidation = "withdrawn"
	PlanInvalidationContinueAsPlanned PlanInvalidation = "continue-as-planned"
)

var planInvalidations = []PlanInvalidation{PlanInvalidationWithdrawn, PlanInvalidationContinueAsPlanned}

// Valid reports whether i is one of the plan invalidations.
func (i PlanInvalidation) Valid() bool { return slices.Contains(planInvalidations, i) }

// Values returns the plan invalidations in the order listed.
func (PlanInvalidation) Values() []PlanInvalidation { return slices.Clone(planInvalidations) }

// PlanVersionState is the derived state of a plan version.
type PlanVersionState string

// The plan version states.
const (
	PlanVersionStatePending     PlanVersionState = "pending"
	PlanVersionStateCurrent     PlanVersionState = "current"
	PlanVersionStateFailed      PlanVersionState = "failed"
	PlanVersionStateInvalidated PlanVersionState = "invalidated"
)

var planVersionStates = []PlanVersionState{
	PlanVersionStatePending, PlanVersionStateCurrent, PlanVersionStateFailed, PlanVersionStateInvalidated,
}

// Valid reports whether s is one of the plan version states.
func (s PlanVersionState) Valid() bool { return slices.Contains(planVersionStates, s) }

// Values returns the plan version states in the order listed.
func (PlanVersionState) Values() []PlanVersionState { return slices.Clone(planVersionStates) }

// IssueOwner tells whose problem a review issue is. The texts equal agent's
// result kinds, which flow passes to the ledger unchanged; other_units keeps
// its underscore for that reason.
type IssueOwner string

// The owners of a review issue.
const (
	IssueOwnerImplementation IssueOwner = "implementation"
	IssueOwnerPlan           IssueOwner = "plan"
	IssueOwnerOtherUnits     IssueOwner = "other_units"
)

var issueOwners = []IssueOwner{IssueOwnerImplementation, IssueOwnerPlan, IssueOwnerOtherUnits}

// Valid reports whether o is one of the owners.
func (o IssueOwner) Valid() bool { return slices.Contains(issueOwners, o) }

// Values returns the owners in the order listed.
func (IssueOwner) Values() []IssueOwner { return slices.Clone(issueOwners) }

// RegistrantKind tells whether the engine, a run or a user's control
// registered a record.
type RegistrantKind string

// The registrant kinds.
const (
	RegistrantKindEngine  RegistrantKind = "engine"
	RegistrantKindRun     RegistrantKind = "run"
	RegistrantKindControl RegistrantKind = "control"
)

var registrantKinds = []RegistrantKind{RegistrantKindEngine, RegistrantKindRun, RegistrantKindControl}

// Valid reports whether k is one of the registrant kinds.
func (k RegistrantKind) Valid() bool { return slices.Contains(registrantKinds, k) }

// Values returns the registrant kinds in the order listed.
func (RegistrantKind) Values() []RegistrantKind { return slices.Clone(registrantKinds) }

// CauseKind tells what caused a registration by the engine: an event, a
// decision or a pending item on the ledger, a run, a train report or a user's
// control.
type CauseKind string

// The cause kinds.
const (
	CauseKindEvent       CauseKind = "event"
	CauseKindDecision    CauseKind = "decision"
	CauseKindPending     CauseKind = "pending"
	CauseKindRun         CauseKind = "run"
	CauseKindTrainReport CauseKind = "train-report"
	CauseKindControl     CauseKind = "control"
)

var causeKinds = []CauseKind{
	CauseKindEvent, CauseKindDecision, CauseKindPending, CauseKindRun, CauseKindTrainReport, CauseKindControl,
}

// Valid reports whether k is one of the cause kinds.
func (k CauseKind) Valid() bool { return slices.Contains(causeKinds, k) }

// Values returns the cause kinds in the order listed.
func (CauseKind) Values() []CauseKind { return slices.Clone(causeKinds) }

// RecordKind names a kind of record that an error or a change refers to.
type RecordKind string

// The record kinds.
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
	RecordKindProject, RecordKindItem, RecordKindEvent, RecordKindConstraint, RecordKindHold,
	RecordKindPlanVersion, RecordKindSubmission, RecordKindApproval, RecordKindDecision,
	RecordKindPending, RecordKindChange,
}

// Valid reports whether k is one of the record kinds.
func (k RecordKind) Valid() bool { return slices.Contains(recordKinds, k) }

// Values returns the record kinds in the order listed.
func (RecordKind) Values() []RecordKind { return slices.Clone(recordKinds) }
