package port

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// LedgerWriter performs flow's writes to the ledger (design-ledger "写入").
type LedgerWriter interface {
	// Write applies w inside tx, flow's write transaction, which must not be
	// nil. A write is all or nothing: after an error for which IsRecoverable
	// is true it wrote nothing and tx stays usable; after any other error the
	// caller must not commit.
	Write(ctx context.Context, tx *gorm.DB, w LedgerWrite) (WriteResult, error)
}

// LedgerWrite is one ledger write operation. It is implemented only by the
// operation types of this package, one per WriteOp.
type LedgerWrite interface {
	// Op returns the operation the write performs.
	Op() WriteOp
	ledgerWrite()
}

// WriteOp names a ledger write operation.
type WriteOp string

// The values of WriteOp, one per LedgerWrite implementation.
const (
	WriteOpCreateItems         WriteOp = "create-items"
	WriteOpRecordEvent         WriteOp = "record-event"
	WriteOpUpdateItem          WriteOp = "update-item"
	WriteOpStartWait           WriteOp = "start-wait"
	WriteOpCancelWait          WriteOp = "cancel-wait"
	WriteOpPlaceHold           WriteOp = "place-hold"
	WriteOpUpdateHold          WriteOp = "update-hold"
	WriteOpReleaseHold         WriteOp = "release-hold"
	WriteOpRegisterPlanVersion WriteOp = "register-plan-version"
	WriteOpRegisterSubmission  WriteOp = "register-submission"
	WriteOpRepointSubmission   WriteOp = "repoint-submission"
	WriteOpRecordSize          WriteOp = "record-size"
	WriteOpRecordDecision      WriteOp = "record-decision"
	WriteOpRaisePending        WriteOp = "raise-pending"
	WriteOpNotePending         WriteOp = "note-pending"
	WriteOpAnswerPending       WriteOp = "answer-pending"
	WriteOpWithdrawPending     WriteOp = "withdraw-pending"
	WriteOpCorrect             WriteOp = "correct"
	WriteOpDeleteEvent         WriteOp = "delete-event"
)

var writeOps = []WriteOp{
	WriteOpCreateItems,
	WriteOpRecordEvent,
	WriteOpUpdateItem,
	WriteOpStartWait,
	WriteOpCancelWait,
	WriteOpPlaceHold,
	WriteOpUpdateHold,
	WriteOpReleaseHold,
	WriteOpRegisterPlanVersion,
	WriteOpRegisterSubmission,
	WriteOpRepointSubmission,
	WriteOpRecordSize,
	WriteOpRecordDecision,
	WriteOpRaisePending,
	WriteOpNotePending,
	WriteOpAnswerPending,
	WriteOpWithdrawPending,
	WriteOpCorrect,
	WriteOpDeleteEvent,
}

// Valid reports whether k is one of the listed values.
func (k WriteOp) Valid() bool { return validEnum(k, writeOps) }

// String returns the text of k.
func (k WriteOp) String() string { return string(k) }

// Values returns every value in its documented order.
func (WriteOp) Values() []WriteOp { return slices.Clone(writeOps) }

// ParseWriteOp returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseWriteOp(s string) (WriteOp, error) { return parseEnum("write operation", s, writeOps) }

// WriteResult is what a ledger write returns. The fields after Duplicate are
// set only by the operations named on them.
type WriteResult struct {
	// Changed holds the ids of the items whose records the write changed, in
	// the order the ledger found them.
	Changed []ids.ItemID
	// Applied is false when the write changed nothing and appended no change.
	Applied bool
	// Duplicate is true when the ledger found the write already registered
	// and returned the earlier registration.
	Duplicate bool
	// Items maps the Ref of each item CreateItems created to its id.
	Items map[string]ids.ItemID
	// Event is the event RecordEvent recorded, the plan-registered event of
	// RegisterPlanVersion or the submitted event of RegisterSubmission.
	Event ids.EventID
	// Approval is the approval the ledger assigned to an approved event.
	Approval ids.ApprovalID
	// Hold is the hold PlaceHold placed.
	Hold HoldID
	// Version is the version number RegisterPlanVersion assigned, counted
	// from 1 per item.
	Version int
	// Submission is the submission RegisterSubmission registered.
	Submission ids.SubmissionID
	// Decision is the decision RecordDecision recorded.
	Decision ids.DecisionID
	// Pending is the pending item RaisePending raised.
	Pending ids.PendingID
}

// ItemRef names an item in CreateItems: an existing item by ID, or an item
// the same call creates by its Ref. Exactly one of the two is set.
type ItemRef struct {
	ID  ids.ItemID
	Ref string
}

// CreateItems creates tasks, units, work items and the dependencies among
// them in one call; every new item has a Ref unique within the call. It is
// not deduplicated.
type CreateItems struct {
	Project      ids.ProjectID
	Tasks        []NewTask
	Units        []NewUnit
	WorkItems    []NewWorkItem
	Dependencies []NewDependency
	By           By
}

// NewTask is a task that CreateItems creates.
type NewTask struct {
	Ref          string
	Title        string
	Origin       Origin
	Scope        string
	DoneCriteria string
	TargetBranch string
	Interfaces   string
}

// NewUnit is a unit that CreateItems creates under Task. IntroducedBy is nil
// when the unit names no introducing units.
type NewUnit struct {
	Ref          string
	Task         ItemRef
	Title        string
	Priority     Priority
	Urgent       bool
	Theme        bool
	Fix          bool
	IntroducedBy *IntroducedBy
}

// NewWorkItem is a work item that CreateItems creates under Unit; Number is
// its number in the unit's plan.
type NewWorkItem struct {
	Ref    string
	Unit   ItemRef
	Number string
	Title  string
}

// NewDependency is a dependency that CreateItems creates: Waiting's Blocks
// step waits until On reaches Until.
type NewDependency struct {
	Waiting ItemRef
	On      ItemRef
	Until   Until
	Blocks  Blocks
	Reason  string
}

// RecordEvent records an event on Item. Payload is one that PayloadFor gives
// a value for. It is not deduplicated.
type RecordEvent struct {
	Item    ids.ItemID
	Payload EventPayload
	By      By
}

// UpdateItem changes an item's attributes and dependencies; a nil or empty
// field leaves that part unchanged. A removal names the dependency by On,
// Until and Blocks and carries the reason for removing it in Reason; adding a
// live dependency again only updates its reason.
type UpdateItem struct {
	Item               ids.ItemID
	Title              *string
	Scope              *string
	DoneCriteria       *string
	Priority           *Priority
	Urgent             *bool
	Theme              *bool
	IntroducedBy       *IntroducedBy
	AddDependencies    []DependencySpec
	RemoveDependencies []DependencySpec
	By                 By
}

// StartWait registers a wait of Unit on On, with its reason in By.Reason;
// starting a live wait again only updates its reason.
type StartWait struct {
	Unit ids.ItemID
	On   ids.ItemID
	By   By
}

// CancelWait cancels the wait of Unit on On, with the reason in By.Reason; a
// wait already cancelled succeeds with Applied false.
type CancelWait struct {
	Unit ids.ItemID
	On   ids.ItemID
	By   By
}

// PlaceHold places a hold on a unit or a task. Reason is flow's reason
// identifier, opaque to the ledger; Counterpart is empty when the hold names
// no item.
type PlaceHold struct {
	Item        ids.ItemID
	Reason      string
	Detail      string
	Counterpart ids.ItemID
	Awaiting    HoldAwaiting
	By          By
}

// UpdateHold changes what a hold waits for.
type UpdateHold struct {
	Hold     HoldID
	Awaiting HoldAwaiting
	By       By
}

// ReleaseHold releases a hold, with the reason in By.Reason; a hold already
// released succeeds with Applied false.
type ReleaseHold struct {
	Hold HoldID
	By   By
}

// RegisterPlanVersion registers a version of a unit's plan or of a task's
// interface list. Credentials are credential names. It is not deduplicated.
type RegisterPlanVersion struct {
	Item          ids.ItemID
	CopyPath      string
	Digest        string
	NeedsWorktree bool
	ChangesCode   bool
	Credentials   []string
	By            By
}

// RegisterSubmission registers a submission of Unit for PlanVersion. Commits
// is nil for a submission without commits.
type RegisterSubmission struct {
	Unit        ids.ItemID
	PlanVersion int
	Commits     *CommitRange
	Evidence    *Artifact
	Report      *Artifact
	Export      *Artifact
	Size        *ChangeSize
	By          By
}

// RepointSubmission makes a submission correspond to PlanVersion.
type RepointSubmission struct {
	Submission  ids.SubmissionID
	PlanVersion int
	By          By
}

// RecordSize adds the change size to a landed event. The same size again
// succeeds with Applied false; a different one fails with ErrForm.
type RecordSize struct {
	Event ids.EventID
	Size  ChangeSize
	By    By
}

// RecordDecision records a decision of Project, about Item when Item is set.
// Basis is nil when the decision needs none; RejectedIssues are the ids of
// the review issues the decision rejects.
type RecordDecision struct {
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
	By             By
}

// RaisePending raises a pending item about Subject. Raiser is empty when the
// engine raises it.
type RaisePending struct {
	Subject        PendingSubject
	Kind           PendingKind
	Raiser         ids.RunID
	Stops          PendingStops
	Question       string
	Background     string
	Options        []string
	Recommendation string
	By             By
}

// PendingSubject is what a pending item is about: Item, or the project with
// at most one of TargetBranch, Credential (a credential name) and Report
// describing it.
type PendingSubject struct {
	Project      ids.ProjectID
	Item         ids.ItemID
	TargetBranch string
	Credential   string
	Report       ids.ReportID
}

// NotePending adds the engine's note to a pending item.
type NotePending struct {
	Pending ids.PendingID
	Text    string
	By      By
}

// AnswerPending records the user's answer to a pending item as given. The
// same answer again succeeds with Applied false; a different one fails with
// *AnsweredError.
type AnswerPending struct {
	Pending ids.PendingID
	Text    string
	By      By
}

// WithdrawPending withdraws a pending item, with the reason in By.Reason.
type WithdrawPending struct {
	Pending ids.PendingID
	By      By
}

// Correct changes the correctable fields of one event or one decision: either
// Event and EventFix or Decision and DecisionFix are set, and the reason is
// in By.Reason. Values equal to the current ones succeed with Applied false.
type Correct struct {
	Event       ids.EventID
	Decision    ids.DecisionID
	EventFix    *EventFix
	DecisionFix *DecisionFix
	By          By
}

// EventFix holds the correctable fields of an event; a nil field is
// unchanged. IssueTexts holds new texts of returned issues by issue id.
type EventFix struct {
	Reason     *string
	Cause      *Cause
	IssueTexts map[string]string
}

// DecisionFix holds the correctable fields of a decision; a nil field is
// unchanged.
type DecisionFix struct {
	Question  *string
	Options   []string
	Choice    *string
	Rationale *string
	Undo      *string
	Basis     *Basis
}

// DeleteEvent marks an event deleted, with the reason in By.Reason. An event
// already deleted succeeds with Applied false and keeps its first reason; a
// created event, a unit's started event and a landed event fail with
// *DeleteRefusedError.
type DeleteEvent struct {
	Event ids.EventID
	By    By
}

// Op returns WriteOpCreateItems.
func (CreateItems) Op() WriteOp { return WriteOpCreateItems }

// Op returns WriteOpRecordEvent.
func (RecordEvent) Op() WriteOp { return WriteOpRecordEvent }

// Op returns WriteOpUpdateItem.
func (UpdateItem) Op() WriteOp { return WriteOpUpdateItem }

// Op returns WriteOpStartWait.
func (StartWait) Op() WriteOp { return WriteOpStartWait }

// Op returns WriteOpCancelWait.
func (CancelWait) Op() WriteOp { return WriteOpCancelWait }

// Op returns WriteOpPlaceHold.
func (PlaceHold) Op() WriteOp { return WriteOpPlaceHold }

// Op returns WriteOpUpdateHold.
func (UpdateHold) Op() WriteOp { return WriteOpUpdateHold }

// Op returns WriteOpReleaseHold.
func (ReleaseHold) Op() WriteOp { return WriteOpReleaseHold }

// Op returns WriteOpRegisterPlanVersion.
func (RegisterPlanVersion) Op() WriteOp { return WriteOpRegisterPlanVersion }

// Op returns WriteOpRegisterSubmission.
func (RegisterSubmission) Op() WriteOp { return WriteOpRegisterSubmission }

// Op returns WriteOpRepointSubmission.
func (RepointSubmission) Op() WriteOp { return WriteOpRepointSubmission }

// Op returns WriteOpRecordSize.
func (RecordSize) Op() WriteOp { return WriteOpRecordSize }

// Op returns WriteOpRecordDecision.
func (RecordDecision) Op() WriteOp { return WriteOpRecordDecision }

// Op returns WriteOpRaisePending.
func (RaisePending) Op() WriteOp { return WriteOpRaisePending }

// Op returns WriteOpNotePending.
func (NotePending) Op() WriteOp { return WriteOpNotePending }

// Op returns WriteOpAnswerPending.
func (AnswerPending) Op() WriteOp { return WriteOpAnswerPending }

// Op returns WriteOpWithdrawPending.
func (WithdrawPending) Op() WriteOp { return WriteOpWithdrawPending }

// Op returns WriteOpCorrect.
func (Correct) Op() WriteOp { return WriteOpCorrect }

// Op returns WriteOpDeleteEvent.
func (DeleteEvent) Op() WriteOp { return WriteOpDeleteEvent }

func (CreateItems) ledgerWrite()         {}
func (RecordEvent) ledgerWrite()         {}
func (UpdateItem) ledgerWrite()          {}
func (StartWait) ledgerWrite()           {}
func (CancelWait) ledgerWrite()          {}
func (PlaceHold) ledgerWrite()           {}
func (UpdateHold) ledgerWrite()          {}
func (ReleaseHold) ledgerWrite()         {}
func (RegisterPlanVersion) ledgerWrite() {}
func (RegisterSubmission) ledgerWrite()  {}
func (RepointSubmission) ledgerWrite()   {}
func (RecordSize) ledgerWrite()          {}
func (RecordDecision) ledgerWrite()      {}
func (RaisePending) ledgerWrite()        {}
func (NotePending) ledgerWrite()         {}
func (AnswerPending) ledgerWrite()       {}
func (WithdrawPending) ledgerWrite()     {}
func (Correct) ledgerWrite()             {}
func (DeleteEvent) ledgerWrite()         {}

// EventPayload is the content of an event that RecordEvent records. It is
// implemented only by the payload types of this package, one per EventKind
// except created, plan-registered and submitted, which CreateItems,
// RegisterPlanVersion and RegisterSubmission record.
type EventPayload interface {
	// Kind returns the kind of the event the payload belongs to.
	Kind() EventKind
	eventPayload()
}

// IssueLinked is the content of an issue-linked event.
type IssueLinked struct {
	Issue IssueRef
}

// PlanActivated is the content of a plan-activated event.
type PlanActivated struct {
	Version int
}

// PlanFailed is the content of a plan-failed event: which check the version
// failed and why.
type PlanFailed struct {
	Version int
	Failure PlanFailure
	Reason  string
}

// PlanInvalidated is the content of a plan-invalidated event.
type PlanInvalidated struct {
	Version      int
	Invalidation PlanInvalidation
}

// DependencyArranged is the content of a dependency-arranged event: the
// dependency whose counterpart's change in another project was arranged.
type DependencyArranged struct {
	Dependency Dependency
}

// Started is the content of a started event, which has none.
type Started struct{}

// Returned is the content of a returned event: the submission returned, by
// review or re-review, and its issues.
type Returned struct {
	Submission ids.SubmissionID
	ReturnKind ReturnKind
	Issues     []ReviewIssue
}

// Approved is the content of an approved event; the ledger assigns the
// approval and returns it in WriteResult.Approval.
type Approved struct {
	Submission ids.SubmissionID
}

// Reworked is the content of a reworked event; Report is the number of the
// train report that caused it, 0 when none did.
type Reworked struct {
	Report int64
}

// Boarded is the content of a boarded event: the target branch and the
// merge segment with its base and tip.
type Boarded struct {
	TargetBranch string
	Segment      string
	Base, Tip    Commit
}

// Voided is the content of a voided event: the merge segment and why.
type Voided struct {
	Segment string
	Reason  string
}

// Unboarded is the content of an unboarded event.
type Unboarded struct {
	Reason UnboardReason
}

// Landed is the content of a landed event. ByOtherCommits is true when other
// commits brought the content into the target branch; Size is nil when it is
// recorded later.
type Landed struct {
	Base, Tip      Commit
	ByOtherCommits bool
	Size           *ChangeSize
}

// Completed is the content of a completed event, which has none.
type Completed struct{}

// Cancelled is the content of a cancelled event, which has none.
type Cancelled struct{}

// Reopened is the content of a reopened event, which has none.
type Reopened struct{}

// NoMoreUnits is the content of a no-more-units event, which has none.
type NoMoreUnits struct{}

// VerificationPassed is the content of a verification-passed event.
type VerificationPassed struct {
	Grounds string
}

// VerificationFailed is the content of a verification-failed event.
type VerificationFailed struct {
	Grounds string
}

// Kind returns EventIssueLinked.
func (IssueLinked) Kind() EventKind { return EventIssueLinked }

// Kind returns EventPlanActivated.
func (PlanActivated) Kind() EventKind { return EventPlanActivated }

// Kind returns EventPlanFailed.
func (PlanFailed) Kind() EventKind { return EventPlanFailed }

// Kind returns EventPlanInvalidated.
func (PlanInvalidated) Kind() EventKind { return EventPlanInvalidated }

// Kind returns EventDependencyArranged.
func (DependencyArranged) Kind() EventKind { return EventDependencyArranged }

// Kind returns EventStarted.
func (Started) Kind() EventKind { return EventStarted }

// Kind returns EventReturned.
func (Returned) Kind() EventKind { return EventReturned }

// Kind returns EventApproved.
func (Approved) Kind() EventKind { return EventApproved }

// Kind returns EventReworked.
func (Reworked) Kind() EventKind { return EventReworked }

// Kind returns EventBoarded.
func (Boarded) Kind() EventKind { return EventBoarded }

// Kind returns EventVoided.
func (Voided) Kind() EventKind { return EventVoided }

// Kind returns EventUnboarded.
func (Unboarded) Kind() EventKind { return EventUnboarded }

// Kind returns EventLanded.
func (Landed) Kind() EventKind { return EventLanded }

// Kind returns EventCompleted.
func (Completed) Kind() EventKind { return EventCompleted }

// Kind returns EventCancelled.
func (Cancelled) Kind() EventKind { return EventCancelled }

// Kind returns EventReopened.
func (Reopened) Kind() EventKind { return EventReopened }

// Kind returns EventNoMoreUnits.
func (NoMoreUnits) Kind() EventKind { return EventNoMoreUnits }

// Kind returns EventVerificationPassed.
func (VerificationPassed) Kind() EventKind { return EventVerificationPassed }

// Kind returns EventVerificationFailed.
func (VerificationFailed) Kind() EventKind { return EventVerificationFailed }

func (IssueLinked) eventPayload()        {}
func (PlanActivated) eventPayload()      {}
func (PlanFailed) eventPayload()         {}
func (PlanInvalidated) eventPayload()    {}
func (DependencyArranged) eventPayload() {}
func (Started) eventPayload()            {}
func (Returned) eventPayload()           {}
func (Approved) eventPayload()           {}
func (Reworked) eventPayload()           {}
func (Boarded) eventPayload()            {}
func (Voided) eventPayload()             {}
func (Unboarded) eventPayload()          {}
func (Landed) eventPayload()             {}
func (Completed) eventPayload()          {}
func (Cancelled) eventPayload()          {}
func (Reopened) eventPayload()           {}
func (NoMoreUnits) eventPayload()        {}
func (VerificationPassed) eventPayload() {}
func (VerificationFailed) eventPayload() {}

var payloads = map[EventKind]EventPayload{
	EventIssueLinked:        IssueLinked{},
	EventPlanActivated:      PlanActivated{},
	EventPlanFailed:         PlanFailed{},
	EventPlanInvalidated:    PlanInvalidated{},
	EventDependencyArranged: DependencyArranged{},
	EventStarted:            Started{},
	EventReturned:           Returned{},
	EventApproved:           Approved{},
	EventReworked:           Reworked{},
	EventBoarded:            Boarded{},
	EventVoided:             Voided{},
	EventUnboarded:          Unboarded{},
	EventLanded:             Landed{},
	EventCompleted:          Completed{},
	EventCancelled:          Cancelled{},
	EventReopened:           Reopened{},
	EventNoMoreUnits:        NoMoreUnits{},
	EventVerificationPassed: VerificationPassed{},
	EventVerificationFailed: VerificationFailed{},
}

// PayloadFor returns the zero value of the payload type of k, or nil when
// RecordEvent does not carry k (created, plan-registered, submitted) or k is
// not valid.
func PayloadFor(k EventKind) EventPayload { return payloads[k] }
