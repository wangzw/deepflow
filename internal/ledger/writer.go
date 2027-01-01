package ledger

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Writer registers records on the ledger, one method per write operation.
// Registration times come from the ledger's clock, never from the input. Every
// result carries Changed, the items whose records the call changed, empty when
// it changed none.
//
// Besides the errors a method names, every method fails with *NotFoundError
// when the item, record or project the call is about does not exist, with
// ErrEnded when an ended item does not take the change, and with ErrForm,
// wrapped with the problem, when the input breaks a form rule. The recoverable
// errors any method may return are *TargetNotFoundError, when a record the
// input refers to does not exist (role cause for By.Cause), *CycleError, when
// the dependencies or waits it adds would close a cycle, and *TextError, when a
// text breaks the format of the ledger's texts.
type Writer interface {
	// CreateItems creates tasks, units and work items with their
	// dependencies, each item with its created event. Parents and dependencies
	// may name an item of the same call by its Ref. Calls are not
	// deduplicated.
	CreateItems(ctx context.Context, tx *gorm.DB, in CreateInput) (CreateResult, error)

	// RecordEvent registers an event on an item. Only kinds whose Recordable
	// is true are accepted; any other kind fails with ErrForm. Calls are not
	// deduplicated.
	RecordEvent(ctx context.Context, tx *gorm.DB, in EventInput) (EventResult, error)

	// ReportWorkItem registers the start or completion of a work item that a
	// run reports. A report of the same kind as the work item's latest
	// status-changing event returns that event with Duplicate set and changes
	// nothing.
	ReportWorkItem(ctx context.Context, tx *gorm.DB, in WorkItemInput) (EventResult, error)

	// UpdateItem changes an item's attributes and adds or removes its
	// dependencies. Values equal to the current ones change nothing; adding a
	// live dependency again only updates its reason.
	UpdateItem(ctx context.Context, tx *gorm.DB, in UpdateInput) (Outcome, error)

	// StartWait registers a unit's wait on another item. A unit has at most
	// one live wait per counterpart; starting it again only updates the
	// reason.
	StartWait(ctx context.Context, tx *gorm.DB, in WaitInput) (Outcome, error)

	// CancelWait cancels a unit's wait on another item. Cancelling a wait
	// already cancelled succeeds and changes nothing.
	CancelWait(ctx context.Context, tx *gorm.DB, in WaitInput) (Outcome, error)

	// PlaceHold places a hold on a unit or task and returns its identifier.
	// Calls are not deduplicated.
	PlaceHold(ctx context.Context, tx *gorm.DB, in HoldInput) (HoldResult, error)

	// UpdateHold changes what a hold waits for.
	UpdateHold(ctx context.Context, tx *gorm.DB, in HoldUpdateInput) (Outcome, error)

	// ReleaseHold releases a hold. Releasing a hold already released succeeds
	// and changes nothing.
	ReleaseHold(ctx context.Context, tx *gorm.DB, in HoldReleaseInput) (Outcome, error)

	// RegisterPlanVersion registers the next version of a unit's plan or of a
	// task's interface list, with its plan-registered event. Calls are not
	// deduplicated.
	RegisterPlanVersion(ctx context.Context, tx *gorm.DB, in PlanVersionInput) (PlanVersionResult, error)

	// RegisterSubmission registers a submission of a unit, with its submitted
	// event. Calls are not deduplicated.
	RegisterSubmission(ctx context.Context, tx *gorm.DB, in SubmissionInput) (SubmissionResult, error)

	// RepointSubmission points a submission at another plan version of its
	// unit. Pointing it at the version it has changes nothing.
	RepointSubmission(ctx context.Context, tx *gorm.DB, in RepointInput) (Outcome, error)

	// RecordSize records the change size of a landed event. The size already
	// recorded changes nothing; a different one fails with ErrForm.
	RecordSize(ctx context.Context, tx *gorm.DB, in SizeInput) (Outcome, error)

	// RecordDecision registers a decision, whether or not its item has ended.
	// When the registrant is a run, a decision whose content equals one that
	// a run of SessionRuns registered, a corrected one compared by its first
	// content, returns that decision with Duplicate set and changes nothing.
	RecordDecision(ctx context.Context, tx *gorm.DB, in DecisionInput) (DecisionResult, error)

	// RaisePending raises a pending item and returns its identifier. Calls are
	// not deduplicated.
	RaisePending(ctx context.Context, tx *gorm.DB, in PendingInput) (PendingResult, error)

	// NotePending adds the engine's note to a pending item.
	NotePending(ctx context.Context, tx *gorm.DB, in PendingNoteInput) (Outcome, error)

	// AnswerPending records the user's answer to a pending item. The same
	// answer again changes nothing; a different one fails with *AnsweredError
	// and the first answer stays.
	AnswerPending(ctx context.Context, tx *gorm.DB, in PendingAnswerInput) (Outcome, error)

	// WithdrawPending withdraws a pending item.
	WithdrawPending(ctx context.Context, tx *gorm.DB, in PendingWithdrawInput) (Outcome, error)

	// Correct corrects the correctable fields of one event or one decision
	// and keeps the values it replaced in the record's corrections. Values
	// equal to the current ones change nothing.
	Correct(ctx context.Context, tx *gorm.DB, in CorrectionInput) (Outcome, error)

	// DeleteEvent marks an event deleted. Deleting an event already deleted
	// succeeds, changes nothing and keeps the first reason. A creation, a
	// unit's start and a landing fail with *DeleteRefusedError.
	DeleteEvent(ctx context.Context, tx *gorm.DB, in DeleteInput) (Outcome, error)
}

// SessionWriter is the part of Writer that agent calls for runs.
type SessionWriter interface {
	// ReportWorkItem is Writer.ReportWorkItem.
	ReportWorkItem(ctx context.Context, tx *gorm.DB, in WorkItemInput) (EventResult, error)
	// RecordDecision is Writer.RecordDecision.
	RecordDecision(ctx context.Context, tx *gorm.DB, in DecisionInput) (DecisionResult, error)
	// Correct is Writer.Correct.
	Correct(ctx context.Context, tx *gorm.DB, in CorrectionInput) (Outcome, error)
}

var _ SessionWriter = Writer(nil)

// Outcome is the result of a write that assigns no identifier. Applied is
// false when the call changed nothing and appended no change; Changed is then
// empty.
type Outcome struct {
	Applied bool
	Changed []ids.ItemID
}

// CreateInput is what CreateItems creates in Project. Every new item has a Ref
// unique within the call.
type CreateInput struct {
	Project      ids.ProjectID
	Tasks        []NewTask
	Units        []NewUnit
	WorkItems    []NewWorkItem
	Dependencies []NewDependency
	By           By
}

// ItemRef names an item: an existing one by ID, or a new one of the same call
// by Ref. Exactly one field is set.
type ItemRef struct {
	ID  ids.ItemID
	Ref string
}

// NewTask is a task to create.
type NewTask struct {
	Ref          string
	Title        string
	Origin       Origin
	Scope        string
	DoneCriteria string
	TargetBranch string
	Interfaces   string
}

// NewUnit is a unit to create under Task. An empty Priority means
// PriorityHigh for a fix unit and PriorityNormal for any other.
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

// NewWorkItem is a work item to create under Unit.
type NewWorkItem struct {
	Ref  string
	Unit ItemRef
	// Number is the work item's number in its unit's plan.
	Number string
	Title  string
}

// NewDependency is a dependency of Waiting on On, either of which may be a new
// item of the same call.
type NewDependency struct {
	Waiting ItemRef
	On      ItemRef
	Until   Until
	Blocks  Blocks
	Reason  string
}

// CreateResult is the result of CreateItems. Items maps the Ref of each new
// item to the identifier it was given.
type CreateResult struct {
	Items   map[string]ids.ItemID
	Changed []ids.ItemID
}

// EventInput is an event to register on Item; the payload's kind is the
// event's kind.
type EventInput struct {
	Item    ids.ItemID
	Payload Payload
	By      By
}

// EventResult is the result of RecordEvent and ReportWorkItem. Approval is set
// for an approved event. Duplicate marks a report that repeats the latest
// one; Event then names the event registered before.
type EventResult struct {
	Event     ids.EventID
	Approval  ids.ApprovalID
	Duplicate bool
	Changed   []ids.ItemID
}

// WorkItemInput is the start or completion of the work item Item that Run
// reports; Run is the registrant. Kind is EventStarted or EventCompleted.
type WorkItemInput struct {
	Item ids.ItemID
	Kind EventKind
	Run  ids.RunID
}

// UpdateInput changes the item Item; a nil or empty field leaves its value as
// it is. A removal names the dependency by On, Until and Blocks and gives the
// reason for removing it in Reason.
type UpdateInput struct {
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

// WaitInput names the wait of Unit on On; the reason for starting or
// cancelling it is By.Reason.
type WaitInput struct {
	Unit ids.ItemID
	On   ids.ItemID
	By   By
}

// HoldInput is a hold to place on the unit or task Item.
type HoldInput struct {
	Item ids.ItemID
	// Reason is flow's identifier of the reason, opaque to the ledger.
	Reason string
	Detail string
	// Counterpart is the item the hold names, zero when none.
	Counterpart ids.ItemID
	Awaiting    HoldAwaiting
	By          By
}

// HoldResult is the result of PlaceHold.
type HoldResult struct {
	Hold    ids.HoldID
	Changed []ids.ItemID
}

// HoldUpdateInput sets what the hold Hold waits for.
type HoldUpdateInput struct {
	Hold     ids.HoldID
	Awaiting HoldAwaiting
	By       By
}

// HoldReleaseInput releases the hold Hold; the reason is By.Reason.
type HoldReleaseInput struct {
	Hold ids.HoldID
	By   By
}

// PlanVersionInput is a version of the plan of the unit Item or of the
// interface list of the task Item.
type PlanVersionInput struct {
	Item          ids.ItemID
	CopyPath      string
	Digest        string
	NeedsWorktree bool
	ChangesCode   bool
	// Credentials are the names of the credentials the plan names.
	Credentials []string
	By          By
}

// PlanVersionResult is the result of RegisterPlanVersion: the version number
// given and the plan-registered event.
type PlanVersionResult struct {
	Version int
	Event   ids.EventID
	Changed []ids.ItemID
}

// SubmissionInput is a submission of Unit against its plan version
// PlanVersion. Commits is nil for a submission without commits.
type SubmissionInput struct {
	Unit        ids.ItemID
	PlanVersion int
	Commits     *CommitRange
	Evidence    *Artifact
	Report      *Artifact
	Export      *Artifact
	Size        *ChangeSize
	By          By
}

// SubmissionResult is the result of RegisterSubmission: the submission's
// identifier and its submitted event.
type SubmissionResult struct {
	Submission ids.SubmissionID
	Event      ids.EventID
	Changed    []ids.ItemID
}

// RepointInput points the submission Submission at the plan version
// PlanVersion of its unit.
type RepointInput struct {
	Submission  ids.SubmissionID
	PlanVersion int
	By          By
}

// SizeInput is the change size of the landed event Event.
type SizeInput struct {
	Event ids.EventID
	Size  ChangeSize
	By    By
}

// DecisionInput is a decision to register. Item is zero for a decision that
// belongs to the project only. When the registrant is a run, SessionRuns lists
// every run of its session.
type DecisionInput struct {
	Project   ids.ProjectID
	Item      ids.ItemID
	Source    DecisionSource
	Question  string
	Options   []string
	Choice    string
	Rationale string
	Undo      string
	Basis     *Basis
	// RejectedIssues are the IDs of the review issues the decision rejects.
	RejectedIssues []string
	SessionRuns    []ids.RunID
	By             By
}

// DecisionResult is the result of RecordDecision. Duplicate marks a decision
// whose content equals one the session registered before; Decision then names
// that one.
type DecisionResult struct {
	Decision  ids.DecisionID
	Duplicate bool
	Changed   []ids.ItemID
}

// PendingInput is a pending item to raise. Raiser is zero when the engine
// raises it.
type PendingInput struct {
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

// PendingResult is the result of RaisePending.
type PendingResult struct {
	Pending ids.PendingID
	Changed []ids.ItemID
}

// PendingNoteInput is a note the engine adds to the pending item Pending.
type PendingNoteInput struct {
	Pending ids.PendingID
	Text    string
	By      By
}

// PendingAnswerInput is the user's answer to the pending item Pending, in the
// user's words as given.
type PendingAnswerInput struct {
	Pending ids.PendingID
	Text    string
	By      By
}

// PendingWithdrawInput withdraws the pending item Pending; the reason is
// By.Reason.
type PendingWithdrawInput struct {
	Pending ids.PendingID
	By      By
}

// CorrectionInput corrects one event or one decision: exactly one of Event
// with EventFix and Decision with DecisionFix is set. The reason is By.Reason.
type CorrectionInput struct {
	Event       ids.EventID
	Decision    ids.DecisionID
	EventFix    *EventFix
	DecisionFix *DecisionFix
	By          By
}

// DeleteInput deletes the event Event; the reason is By.Reason.
type DeleteInput struct {
	Event ids.EventID
	By    By
}
