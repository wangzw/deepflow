package ledger

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Item is an item with its derived state.
type Item struct {
	ItemRecord
	// Task is the task the item belongs to, the item itself for a task.
	Task ids.ItemID
	// Status is the current status; StatusSince is when it began, for an
	// ended item when the item ended.
	Status      Status
	StatusSince time.Time
	// Reopened reports whether the item was ever reopened.
	Reopened bool
	// Issue is the issue of the latest issue-linked event, nil when none.
	Issue *IssueRef
}

// ItemAttributes are the attributes of an item that UpdateItem changes, as an
// item-updated change shows them before and after. The unit fields are empty
// for a task, Scope and DoneCriteria for a unit.
type ItemAttributes struct {
	Title        string
	Scope        string
	DoneCriteria string
	Priority     Priority
	Urgent       bool
	Theme        bool
	IntroducedBy *IntroducedBy
	// Dependencies are the item's live dependencies, in the order of
	// Reader.Constraints: by waiting item, counterpart, kind, until and
	// blocks, then by registration time.
	Dependencies []DependencySpec
}

// ItemPlans are the plan versions and submissions of a unit, or the interface
// list versions of a task, with their derived state. For a task only Versions
// and Current are set.
type ItemPlans struct {
	Item     ids.ItemID
	Versions []PlanVersion
	// Current is the current version, 0 when none.
	Current     int
	Submissions []Submission
	// ValidSubmission is the valid submission, zero when none. ValidApproval
	// is the latest approval with no rework or withdrawal after it, nil when
	// none, whose Submission may differ from ValidSubmission in orders the
	// checks allow but the engine does not produce.
	ValidSubmission ids.SubmissionID
	ValidApproval   *Approval
	// ReviewReturns counts the review returns.
	ReviewReturns int
	// OpenIssues are the review issues still in force.
	OpenIssues []ReviewIssue
	// OnTrain reports whether the unit's merge segment is on the train.
	OnTrain bool
	// UnboardedTip is the Tip of the latest boarded event before the unit's
	// latest unboarded event, neither deleted; empty when the unit has no such
	// pair, and for a task.
	UnboardedTip Commit
}

// PlanVersion is a plan version with its derived state.
type PlanVersion struct {
	PlanVersionRecord
	State PlanVersionState
}

// Submission is a submission with the returns and approvals aimed at it.
type Submission struct {
	SubmissionRecord
	// Deleted reports whether its submitted event was deleted.
	Deleted bool
	// Returns and Approvals leave out deleted returned and approved events.
	Returns   []Return
	Approvals []Approval
}

// Return is a returned event aimed at a submission.
type Return struct {
	Event  ids.EventID
	At     time.Time
	Kind   ReturnKind
	Issues []ReviewIssue
}

// Approval is an approved event aimed at a submission.
type Approval struct {
	ID         ids.ApprovalID
	Submission ids.SubmissionID
	At         time.Time
}

// TaskVerdict is what a task's events say about its end.
type TaskVerdict struct {
	Task ids.ItemID
	// NoMoreUnits reports whether a no-more-units declaration is in force.
	NoMoreUnits bool
	// Verification is the conclusion of the latest verification, nil when
	// there is none.
	Verification *bool
	// UnitsEnded reports whether the task has units and all of them ended.
	UnitsEnded bool
}

// Constraint is a dependency or wait with its derived value, empty for a
// removed dependency or a cancelled wait.
type Constraint struct {
	ConstraintRecord
	Value ConstraintValue
}

// ItemFilter selects items for ListItems. Zero fields do not filter; the
// fields that are set must all hold. EndedFrom and EndedTo select items that
// ended at or after EndedFrom and before EndedTo, a zero bound being open;
// either one being set selects ended items only.
type ItemFilter struct {
	Project     ids.ProjectID
	Kinds       []ItemKind
	Parent      ids.ItemID
	Requirement ids.RequirementID
	Report      ids.ReportID
	// Statuses selects items whose current status is one of these; empty does
	// not filter.
	Statuses  []Status
	Ended     *bool
	EndedFrom time.Time
	EndedTo   time.Time
	Cursor    string
	Limit     int
}

// ItemPage is a page of items. Total counts every item the filter selects;
// Next is the cursor of the following page, empty on the last one.
type ItemPage struct {
	Items []Item
	Total int
	Next  string
}

// ConstraintFilter selects dependencies and waits for Constraints. The fields
// that are set must all hold; the zero filter selects every live constraint of
// the tenant. OpenWaiting keeps those whose waiting item has not ended;
// IncludeRemoved adds removed dependencies and cancelled waits.
type ConstraintFilter struct {
	Waiting        []ids.ItemID
	Counterparts   []ids.ItemID
	Project        ids.ProjectID
	OpenWaiting    bool
	IncludeRemoved bool
}

// HoldFilter selects holds for Holds. The fields that are set must all hold;
// the zero filter selects every hold of the tenant not released.
// IncludeReleased adds released holds.
type HoldFilter struct {
	Items           []ids.ItemID
	Project         ids.ProjectID
	IncludeReleased bool
}

// DecisionFilter selects decisions for Decisions. Zero fields do not filter;
// the fields that are set must all hold.
type DecisionFilter struct {
	IDs     []ids.DecisionID
	Item    ids.ItemID
	Project ids.ProjectID
	Source  DecisionSource
	Cursor  string
	Limit   int
}

// DecisionPage is a page of decisions, with Total and Next as in ItemPage.
type DecisionPage struct {
	Decisions []DecisionRecord
	Total     int
	Next      string
}

// PendingFilter selects pending items for Pendings. Zero fields do not
// filter; the fields that are set must all hold. Project selects the pending
// items of the project, those about its items included.
type PendingFilter struct {
	IDs       []ids.PendingID
	Item      ids.ItemID
	Project   ids.ProjectID
	Answered  *bool
	Withdrawn *bool
	Cursor    string
	Limit     int
}

// PendingPage is a page of pending items, with Total and Next as in ItemPage.
type PendingPage struct {
	Pendings []PendingRecord
	Total    int
	Next     string
}

// CycleProposal is what a caller intends to add: new items and the
// dependencies and waits among them and existing items. Every new item has a
// Ref unique within the proposal.
type CycleProposal struct {
	Items       []ProposedItem
	Constraints []ProposedConstraint
}

// ProposedItem is a new item of a CycleProposal under Parent, zero for a task.
type ProposedItem struct {
	Ref    string
	Kind   ItemKind
	Parent ItemRef
}

// ProposedConstraint is a dependency or wait of a CycleProposal. A wait has
// Until and Blocks empty.
type ProposedConstraint struct {
	Kind        ConstraintKind
	Waiting     ItemRef
	Counterpart ItemRef
	Until       Until
	Blocks      Blocks
}

// CycleResult tells whether a CycleProposal would close a cycle. When it
// would, Items are the existing items on the cycle and Refs the new ones.
type CycleResult struct {
	Cycle bool
	Items []ids.ItemID
	Refs  []string
}
