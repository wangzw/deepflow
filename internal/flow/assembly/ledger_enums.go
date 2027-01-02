package assembly

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// portEnum is an enum of the ledger port.
type portEnum interface {
	~string
	Valid() bool
}

// enumEntry pairs a port value with the ledger value of the same meaning.
type enumEntry[P portEnum, L ~string] struct {
	port   P
	ledger L
}

func pair[P portEnum, L ~string](p P, l L) enumEntry[P, L] {
	return enumEntry[P, L]{port: p, ledger: l}
}

// enumTable converts one enum of the ledger port to the ledger's enum and
// back. It is built once and only read afterwards.
type enumTable[P portEnum, L ~string] struct {
	name     string
	toLedger map[P]L
	toPort   map[L]P
}

func newTable[P portEnum, L ~string](name string, entries ...enumEntry[P, L]) enumTable[P, L] {
	t := enumTable[P, L]{name: name, toLedger: make(map[P]L, len(entries)), toPort: make(map[L]P, len(entries))}
	for _, e := range entries {
		t.toLedger[e.port] = e.ledger
		t.toPort[e.ledger] = e.port
	}
	return t
}

// ledgerOf returns the ledger value of v. A v outside the port's enum fails
// with port.ErrInvalid and without its text, which comes from the caller; a
// port value missing from the table fails naming it.
func (t enumTable[P, L]) ledgerOf(v P) (L, error) {
	if l, ok := t.toLedger[v]; ok {
		return l, nil
	}
	if !v.Valid() {
		return "", fmt.Errorf("%w: %s is not one of its values", port.ErrInvalid, t.name)
	}
	return "", fmt.Errorf("port %s %q has no ledger value", t.name, v)
}

// portOf returns the port value of v, or an error naming a v missing from the
// table.
func (t enumTable[P, L]) portOf(v L) (P, error) {
	if p, ok := t.toPort[v]; ok {
		return p, nil
	}
	return "", fmt.Errorf("ledger %s %q has no port value", t.name, v)
}

// ledgerOptional is ledgerOf for a field whose empty value means none.
func (t enumTable[P, L]) ledgerOptional(v P) (L, error) {
	if v == "" {
		return "", nil
	}
	return t.ledgerOf(v)
}

// portOptional is portOf for a field whose empty value means none.
func (t enumTable[P, L]) portOptional(v L) (P, error) {
	if v == "" {
		return "", nil
	}
	return t.portOf(v)
}

var itemKindTable = newTable("item kind",
	pair(port.ItemKindTask, ledger.ItemTask),
	pair(port.ItemKindUnit, ledger.ItemUnit),
	pair(port.ItemKindWorkItem, ledger.ItemWorkItem),
)

var statusTable = newTable("status",
	pair(port.StatusRegistered, ledger.StatusRegistered),
	pair(port.StatusStarted, ledger.StatusStarted),
	pair(port.StatusLanded, ledger.StatusLanded),
	pair(port.StatusCompleted, ledger.StatusCompleted),
	pair(port.StatusCancelled, ledger.StatusCancelled),
)

var eventKindTable = newTable("event kind",
	pair(port.EventCreated, ledger.EventCreated),
	pair(port.EventIssueLinked, ledger.EventIssueLinked),
	pair(port.EventPlanRegistered, ledger.EventPlanRegistered),
	pair(port.EventPlanActivated, ledger.EventPlanActivated),
	pair(port.EventPlanFailed, ledger.EventPlanFailed),
	pair(port.EventPlanInvalidated, ledger.EventPlanInvalidated),
	pair(port.EventDependencyArranged, ledger.EventDependencyArranged),
	pair(port.EventStarted, ledger.EventStarted),
	pair(port.EventSubmitted, ledger.EventSubmitted),
	pair(port.EventReturned, ledger.EventReturned),
	pair(port.EventApproved, ledger.EventApproved),
	pair(port.EventReworked, ledger.EventReworked),
	pair(port.EventBoarded, ledger.EventBoarded),
	pair(port.EventVoided, ledger.EventVoided),
	pair(port.EventUnboarded, ledger.EventUnboarded),
	pair(port.EventLanded, ledger.EventLanded),
	pair(port.EventCompleted, ledger.EventCompleted),
	pair(port.EventCancelled, ledger.EventCancelled),
	pair(port.EventReopened, ledger.EventReopened),
	pair(port.EventNoMoreUnits, ledger.EventNoMoreUnits),
	pair(port.EventVerificationPassed, ledger.EventVerificationPassed),
	pair(port.EventVerificationFailed, ledger.EventVerificationFailed),
)

var untilTable = newTable("until",
	pair(port.UntilStarted, ledger.UntilStarted),
	pair(port.UntilSubmitted, ledger.UntilSubmitted),
	pair(port.UntilApproved, ledger.UntilApproved),
	pair(port.UntilBoarded, ledger.UntilBoarded),
	pair(port.UntilLanded, ledger.UntilLanded),
	pair(port.UntilCompleted, ledger.UntilCompleted),
)

var blocksTable = newTable("blocks",
	pair(port.BlocksPlan, ledger.BlocksPlan),
	pair(port.BlocksStart, ledger.BlocksStart),
	pair(port.BlocksBoard, ledger.BlocksBoard),
)

var constraintKindTable = newTable("constraint kind",
	pair(port.ConstraintKindDependency, ledger.ConstraintDependency),
	pair(port.ConstraintKindWait, ledger.ConstraintWait),
)

var constraintValueTable = newTable("constraint value",
	pair(port.ConstraintValueMet, ledger.Met),
	pair(port.ConstraintValueNotMet, ledger.NotMet),
	pair(port.ConstraintValueNeverMet, ledger.NeverMet),
)

var priorityTable = newTable("priority",
	pair(port.PriorityHigh, ledger.PriorityHigh),
	pair(port.PriorityNormal, ledger.PriorityNormal),
)

var changeKindTable = newTable("change kind",
	pair(port.LedgerChangeEvent, ledger.ChangeEvent),
	pair(port.LedgerChangeEventCorrected, ledger.ChangeEventCorrected),
	pair(port.LedgerChangeEventDeleted, ledger.ChangeEventDeleted),
	pair(port.LedgerChangeEventSized, ledger.ChangeEventSized),
	pair(port.LedgerChangeItemUpdated, ledger.ChangeItemUpdated),
	pair(port.LedgerChangeSubmissionUpdated, ledger.ChangeSubmissionUpdated),
	pair(port.LedgerChangeWaitStarted, ledger.ChangeWaitStarted),
	pair(port.LedgerChangeWaitCancelled, ledger.ChangeWaitCancelled),
	pair(port.LedgerChangeHoldPlaced, ledger.ChangeHoldPlaced),
	pair(port.LedgerChangeHoldUpdated, ledger.ChangeHoldUpdated),
	pair(port.LedgerChangeHoldReleased, ledger.ChangeHoldReleased),
	pair(port.LedgerChangeDecisionRecorded, ledger.ChangeDecisionRecorded),
	pair(port.LedgerChangeDecisionCorrected, ledger.ChangeDecisionCorrected),
	pair(port.LedgerChangePendingRaised, ledger.ChangePendingRaised),
	pair(port.LedgerChangePendingAnswered, ledger.ChangePendingAnswered),
	pair(port.LedgerChangePendingWithdrawn, ledger.ChangePendingWithdrawn),
	pair(port.LedgerChangePendingNoted, ledger.ChangePendingNoted),
	pair(port.LedgerChangeConstraintMet, ledger.ChangeConstraintMet),
	pair(port.LedgerChangeConstraintUnmet, ledger.ChangeConstraintUnmet),
	pair(port.LedgerChangeConstraintNeverMet, ledger.ChangeConstraintNeverMet),
	pair(port.LedgerChangeHoldItemEnded, ledger.ChangeHoldItemEnded),
	pair(port.LedgerChangeUnitsEnded, ledger.ChangeUnitsEnded),
)

var pendingKindTable = newTable("pending kind",
	pair(port.PendingKindDecision, ledger.PendingKindDecision),
	pair(port.PendingKindBlocker, ledger.PendingKindBlocker),
)

var pendingStopsTable = newTable("pending stops",
	pair(port.PendingStopsAction, ledger.PendingStopsAction),
	pair(port.PendingStopsItem, ledger.PendingStopsItem),
)

var decisionSourceTable = newTable("decision source",
	pair(port.DecisionSourceSession, ledger.DecisionSourceSession),
	pair(port.DecisionSourceUser, ledger.DecisionSourceUser),
)

var returnKindTable = newTable("return kind",
	pair(port.ReturnKindReview, ledger.ReturnKindReview),
	pair(port.ReturnKindReReview, ledger.ReturnKindReReview),
)

var unboardReasonTable = newTable("unboard reason",
	pair(port.UnboardReasonRework, ledger.UnboardReasonRework),
	pair(port.UnboardReasonWait, ledger.UnboardReasonWait),
	pair(port.UnboardReasonCancel, ledger.UnboardReasonCancel),
)

var planFailureTable = newTable("plan failure",
	pair(port.PlanFailureValidation, ledger.PlanFailureValidation),
	pair(port.PlanFailureComparison, ledger.PlanFailureComparison),
)

var planInvalidationTable = newTable("plan invalidation",
	pair(port.PlanInvalidationWithdrawn, ledger.PlanInvalidationWithdrawn),
	pair(port.PlanInvalidationContinueAsPlanned, ledger.PlanInvalidationContinueAsPlanned),
)

var planVersionStateTable = newTable("plan version state",
	pair(port.PlanVersionStatePending, ledger.PlanVersionStatePending),
	pair(port.PlanVersionStateCurrent, ledger.PlanVersionStateCurrent),
	pair(port.PlanVersionStateFailed, ledger.PlanVersionStateFailed),
	pair(port.PlanVersionStateInvalidated, ledger.PlanVersionStateInvalidated),
)

var issueOwnerTable = newTable("issue owner",
	pair(port.IssueOwnerImplementation, ledger.IssueOwnerImplementation),
	pair(port.IssueOwnerPlan, ledger.IssueOwnerPlan),
	pair(port.IssueOwnerOtherUnits, ledger.IssueOwnerOtherUnits),
)

var registrantKindTable = newTable("registrant kind",
	pair(port.RegistrantKindEngine, ledger.RegistrantKindEngine),
	pair(port.RegistrantKindRun, ledger.RegistrantKindRun),
	pair(port.RegistrantKindControl, ledger.RegistrantKindControl),
)

var causeKindTable = newTable("cause kind",
	pair(port.CauseKindEvent, ledger.CauseKindEvent),
	pair(port.CauseKindDecision, ledger.CauseKindDecision),
	pair(port.CauseKindPending, ledger.CauseKindPending),
	pair(port.CauseKindRun, ledger.CauseKindRun),
	pair(port.CauseKindTrainReport, ledger.CauseKindTrainReport),
	pair(port.CauseKindControl, ledger.CauseKindControl),
)

var recordKindTable = newTable("record kind",
	pair(port.RecordKindProject, ledger.RecordKindProject),
	pair(port.RecordKindItem, ledger.RecordKindItem),
	pair(port.RecordKindEvent, ledger.RecordKindEvent),
	pair(port.RecordKindConstraint, ledger.RecordKindConstraint),
	pair(port.RecordKindHold, ledger.RecordKindHold),
	pair(port.RecordKindPlanVersion, ledger.RecordKindPlanVersion),
	pair(port.RecordKindSubmission, ledger.RecordKindSubmission),
	pair(port.RecordKindApproval, ledger.RecordKindApproval),
	pair(port.RecordKindDecision, ledger.RecordKindDecision),
	pair(port.RecordKindPending, ledger.RecordKindPending),
	pair(port.RecordKindChange, ledger.RecordKindChange),
)

var targetRoleTable = newTable("target role",
	pair(port.TargetRoleCounterpart, ledger.TargetRoleCounterpart),
	pair(port.TargetRoleIntroducedBy, ledger.TargetRoleIntroducedBy),
	pair(port.TargetRoleCause, ledger.TargetRoleCause),
	pair(port.TargetRoleBasis, ledger.TargetRoleBasis),
)

var textProblemTable = newTable("text problem",
	pair(port.TextProblemTooLong, ledger.TextProblemTooLong),
	pair(port.TextProblemTooManyItems, ledger.TextProblemTooManyItems),
	pair(port.TextProblemNotOneLine, ledger.TextProblemNotOneLine),
	pair(port.TextProblemNotOneParagraph, ledger.TextProblemNotOneParagraph),
	pair(port.TextProblemNotAllowed, ledger.TextProblemNotAllowed),
	pair(port.TextProblemWebLinkOnly, ledger.TextProblemWebLinkOnly),
	pair(port.TextProblemReadAsMarkup, ledger.TextProblemReadAsMarkup),
)

var deleteRefusalTable = newTable("delete refusal",
	pair(port.DeleteRefusalCreation, ledger.DeleteRefusalCreation),
	pair(port.DeleteRefusalUnitStart, ledger.DeleteRefusalUnitStart),
	pair(port.DeleteRefusalLanding, ledger.DeleteRefusalLanding),
)
