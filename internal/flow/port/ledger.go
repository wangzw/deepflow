package port

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Ledger is flow's port to the ledger: its reads and its writes.
type Ledger interface {
	LedgerReader
	LedgerWriter
}

// LedgerReader is what flow reads from the ledger (design-ledger "查询"). The
// embedded Waiter is the ledger's change sequence, which wakes flow's lines.
// Besides the errors named on a method, a read returns the adapter's other
// errors wrapped.
type LedgerReader interface {
	changeseq.Waiter

	// Items returns the given items.
	Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ItemInfo, error)

	// OpenItems returns the units and tasks of project that have not ended.
	OpenItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ItemInfo, error)

	// Units returns one UnitValues per given unit, in the order given; a unit
	// of another project is answered as well. An unknown id fails with
	// *NotFoundError.
	Units(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]UnitValues, error)

	// Decisions returns the decisions about the given items, in no
	// particular order; a decision about no item is not returned. An item
	// without decisions adds none.
	Decisions(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]DecisionValue, error)

	// Tasks returns one TaskValues per given task, in the order given; a task
	// of another project is answered as well. An unknown id fails with
	// *NotFoundError.
	Tasks(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]TaskValues, error)

	// Waiters maps each given item to the items of any project that wait on
	// it or on one of its work items through a live dependency or an
	// uncancelled wait; a given task maps to the items waiting on the task.
	// Each list is sorted.
	Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)

	// HoldsNaming maps each given item to the items that carry an unreleased
	// hold naming it as counterpart. Each list is sorted.
	HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)

	// ProjectPendings returns the pending items whose subject is project
	// itself, with no item, answered and withdrawn ones included, in no
	// particular order.
	ProjectPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]PendingValue, error)

	// Pending returns the pending item id with its subject, whether or not
	// it is answered or withdrawn; one of another project is answered as
	// well. An unknown id fails with *NotFoundError of kind
	// RecordKindPending.
	Pending(ctx context.Context, tx *gorm.DB, id ids.PendingID) (PendingValue, error)

	// EventItem returns the item the event id happened to, a deleted event
	// included. An unknown id fails with *NotFoundError of kind
	// RecordKindEvent.
	EventItem(ctx context.Context, tx *gorm.DB, id ids.EventID) (ItemInfo, error)

	// DecisionSubject returns the project and the item of the decision id;
	// the item is empty for a decision about the project itself. An unknown
	// id fails with *NotFoundError of kind RecordKindDecision.
	DecisionSubject(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (ids.ProjectID, ids.ItemID, error)

	// OriginTasks returns the tasks whose origin is origin, ended ones
	// included, in ascending order of id; none when no task has it. An
	// origin that sets neither or both of its fields fails with ErrInvalid.
	OriginTasks(ctx context.Context, tx *gorm.DB, origin Origin) ([]ItemInfo, error)

	// CheckCycle reports whether adding p would make items of any project
	// wait on each other (design-ledger "检查成环"). It writes nothing.
	CheckCycle(ctx context.Context, tx *gorm.DB, p CycleProposal) (CycleResult, error)

	// Changes returns at most limit changes of project numbered above after,
	// in ascending order. A limit outside 1 to 1000 fails with ErrInvalid.
	Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]LedgerChange, error)

	// Change returns the change numbered number. When there is none it fails
	// with *NotFoundError of kind RecordKindChange.
	Change(ctx context.Context, tx *gorm.DB, number int64) (LedgerChange, error)

	// LatestChange returns the number of project's latest change, 0 when
	// there is none.
	LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error)
}

// ItemInfo is an item as the query "条目" gives it. Task is the item's task,
// the item itself for a task. Unit is the item itself for a unit, its unit for
// a work item and empty for a task.
type ItemInfo struct {
	ID      ids.ItemID
	Kind    ItemKind
	Project ids.ProjectID
	Parent  ids.ItemID
	Task    ids.ItemID
	Unit    ids.ItemID
	Status  Status
}

// UnitValues is the ledger's values of one unit that flow's rows read. The
// parenthesis ending each field's comment names the row of design-ledger
// "查询" the field comes from.
type UnitValues struct {
	// ID is the unit (条目).
	ID ids.ItemID
	// Project is the unit's project (条目).
	Project ids.ProjectID
	// Task is the unit's task (条目).
	Task ids.ItemID
	// Title is the unit's title (条目).
	Title string
	// Priority is the unit's priority (条目).
	Priority Priority
	// Urgent, Theme and Fix are the unit's markers (条目).
	Urgent, Theme, Fix bool
	// IntroducedBy is what introduced a fix's defect, nil when not given
	// (条目).
	IntroducedBy *IntroducedBy
	// Status is the unit's current status (条目).
	Status Status
	// StatusSince is when the current status began (条目).
	StatusSince time.Time
	// Issue is the issue last linked to the unit, nil when none (条目).
	Issue *IssueRef
	// Versions is every version of the unit's plan with its state
	// (单元的计划和送审).
	Versions []PlanVersion
	// Current is the current plan version, 0 when none (单元的计划和送审).
	Current int
	// Submissions is every submission of the unit, deleted ones marked
	// (单元的计划和送审).
	Submissions []Submission
	// ValidSubmission is the valid submission, empty when none
	// (单元的计划和送审).
	ValidSubmission ids.SubmissionID
	// ValidApproval is the valid approval, nil when none (单元的计划和送审).
	ValidApproval *Approval
	// OpenIssues is the review issues still in force (单元的计划和送审).
	OpenIssues []ReviewIssue
	// OnTrain reports whether the unit's segment is on the train
	// (单元的计划和送审).
	OnTrain bool
	// Returns is every return of every submission not deleted, ordered by
	// time (单元的计划和送审).
	Returns []Return
	// Holds is every hold on the unit, released ones included, in no
	// particular order (搁置).
	Holds []Hold
	// Dependencies is the unit's dependencies with their values, in no
	// particular order (先后要求).
	Dependencies []DependencyValue
	// Waits is the unit's waits with their values, in no particular order
	// (先后要求).
	Waits []DependencyValue
	// StartableAt is when the unit became startable, nil while it is not
	// (单元可以开工的时刻).
	StartableAt *time.Time
	// OpenWorkItems is the unit's work items that have not ended, in no
	// particular order (条目).
	OpenWorkItems []ids.ItemID
	// WorkItemDependencies is the dependencies of the open work items, each
	// with the work item as the waiting side, in no particular order
	// (先后要求).
	WorkItemDependencies []DependencyValue
	// Pendings is the pending items whose subject is the unit, in no
	// particular order (决策、待定事项).
	Pendings []PendingValue
}

// TaskValues is the ledger's values of one task that flow's rows read. The
// parenthesis ending each field's comment names the row of design-ledger
// "查询" the field comes from.
type TaskValues struct {
	// ID is the task (条目).
	ID ids.ItemID
	// Project is the task's project (条目).
	Project ids.ProjectID
	// Title is the task's title (条目).
	Title string
	// Status is the task's current status (条目).
	Status Status
	// StatusSince is when the current status began (条目).
	StatusSince time.Time
	// Reopened reports whether the task was ever reopened (条目).
	Reopened bool
	// Origin is where the task came from (条目).
	Origin Origin
	// Scope, DoneCriteria, TargetBranch and Interfaces are the task's
	// attributes (条目).
	Scope, DoneCriteria, TargetBranch, Interfaces string
	// Issue is the issue last linked to the task, nil when none (条目).
	Issue *IssueRef
	// Units is every unit of the task, ended ones included, in no particular
	// order (条目).
	Units []ItemInfo
	// Versions is every version of the task's interface list with its state
	// (单元的计划和送审).
	Versions []PlanVersion
	// Current is the current interface list version, 0 when none
	// (单元的计划和送审).
	Current int
	// NoMoreUnits reports whether the task's no-more-units statement is in
	// force (任务的声明和结论).
	NoMoreUnits bool
	// Verifications is every verification conclusion of the task, in order
	// (任务的声明和结论, 事件).
	Verifications []Verification
	// Verification is the verification conclusion in force: true for a pass,
	// false for a failure, nil when there is none (任务的声明和结论).
	Verification *bool
	// UnitsEnded reports whether the task has units and all of them have
	// ended (任务的声明和结论).
	UnitsEnded bool
	// Holds is every hold on the task, released ones included, in no
	// particular order (搁置).
	Holds []Hold
	// Pendings is the pending items whose subject is the task, in no
	// particular order (决策、待定事项).
	Pendings []PendingValue
}

// PlanVersion is one version of a unit's plan or of a task's interface list.
// Credentials are credential names; RegisteredAt is when it was registered.
type PlanVersion struct {
	Version       int
	CopyPath      string
	Digest        string
	NeedsWorktree bool
	ChangesCode   bool
	Credentials   []string
	State         PlanVersionState
	RegisteredAt  time.Time
}

// Submission is one submission of a unit with its approvals. Commits is nil
// for a submission without commits; Deleted marks a submission whose
// submitted event was deleted.
type Submission struct {
	ID           ids.SubmissionID
	PlanVersion  int
	Commits      *CommitRange
	Evidence     *Artifact
	Report       *Artifact
	Export       *Artifact
	Size         *ChangeSize
	RegisteredAt time.Time
	Deleted      bool
	Approvals    []Approval
}

// Approval is one approval of a submission.
type Approval struct {
	ID         ids.ApprovalID
	Submission ids.SubmissionID
	At         time.Time
}

// Return is one review return of a submission: Event is its returned event.
type Return struct {
	Event      ids.EventID
	Submission ids.SubmissionID
	At         time.Time
	Kind       ReturnKind
	Issues     []ReviewIssue
}

// Hold is one hold on an item. Reason is flow's reason identifier, opaque to
// the ledger; Counterpart is empty when the hold names no item; ReleasedAt is
// nil while the hold is not released, and ReleaseReason is the reason given
// when it was.
type Hold struct {
	ID            HoldID
	Item          ids.ItemID
	Reason        string
	Detail        string
	Counterpart   ids.ItemID
	Awaiting      HoldAwaiting
	PlacedAt      time.Time
	ReleasedAt    *time.Time
	ReleaseReason string
}

// DependencyValue is one dependency or wait with its value. CounterpartKind
// and CounterpartProject describe the counterpart; ArrangedAt is the time of
// the latest dependency-arranged event naming it, nil when there is none.
type DependencyValue struct {
	Dependency         Dependency
	Reason             string
	Value              ConstraintValue
	CounterpartKind    ItemKind
	CounterpartProject ids.ProjectID
	RegisteredAt       time.Time
	ArrangedAt         *time.Time
}

// PendingValue is one pending item. Raiser is empty when the engine raised
// it; AnsweredAt and Answer are set when it is answered.
type PendingValue struct {
	ID         ids.PendingID
	Subject    PendingSubject
	Kind       PendingKind
	Raiser     ids.RunID
	Stops      PendingStops
	RaisedAt   time.Time
	Answered   bool
	AnsweredAt *time.Time
	Answer     string
	Withdrawn  bool
}

// Verification is one verification conclusion of a task: Event is its
// verification-passed or verification-failed event.
type Verification struct {
	Event   ids.EventID
	At      time.Time
	Passed  bool
	Grounds string
}

// LedgerChange is one change of the ledger (design-ledger "账的变化").
// Number is global and increases in commit order from 1; Project and Item are
// those the change is recorded under; Records are the records it touches.
type LedgerChange struct {
	Number  int64
	Project ids.ProjectID
	Item    ids.ItemID
	Kind    LedgerChangeKind
	Records []RecordRef
	At      time.Time
	By      Registrant
	Detail  ChangeDetail
}

// RecordRef names a ledger record by its kind and id.
type RecordRef struct {
	Kind RecordKind
	ID   string
}

// ChangeDetail is what a change carries besides its common fields. Each field
// is set only for the change kinds named on it.
type ChangeDetail struct {
	// EventKind is the event's kind, for event and event-deleted.
	EventKind EventKind
	// Fields names the changed fields, for event-corrected, item-updated and
	// decision-corrected.
	Fields []string
	// PlanVersionBefore and PlanVersionAfter are the submission's plan
	// versions, for submission-updated.
	PlanVersionBefore, PlanVersionAfter int
	// Reason is the reason of a submission-updated change.
	Reason string
	// Counterpart is the wait's counterpart, for wait-started and
	// wait-cancelled.
	Counterpart ids.ItemID
	// HoldReason is the hold's reason, for hold-placed, hold-updated and
	// hold-released.
	HoldReason string
	// Hold is the hold whose counterpart ended, for hold-item-ended.
	Hold HoldID
	// Source is the decision's source, for decision-recorded.
	Source DecisionSource
	// Constraint is the dependency or wait, for constraint-met,
	// constraint-unmet and constraint-never-met.
	Constraint *Dependency
	// CausedBy is the event that changed the constraint, for the same kinds;
	// nil when adding or removing a constraint changed it.
	CausedBy *EventRef
	// CounterpartStatus is the status the counterpart ended in, for
	// hold-item-ended.
	CounterpartStatus Status
}

// EventRef names an event and the item it belongs to.
type EventRef struct {
	Item  ids.ItemID
	Event ids.EventID
}

// CycleProposal is the items and constraints CheckCycle tests as if they
// were added.
type CycleProposal struct {
	Items       []ProposedItem
	Constraints []ProposedConstraint
}

// ProposedItem is an item CycleProposal would create, named by Ref.
type ProposedItem struct {
	Ref    string
	Kind   ItemKind
	Parent ItemRef
}

// ProposedConstraint is a dependency or wait CycleProposal would add; a wait
// has neither Until nor Blocks.
type ProposedConstraint struct {
	Kind        ConstraintKind
	Waiting     ItemRef
	Counterpart ItemRef
	Until       Until
	Blocks      Blocks
}

// CycleResult says whether the proposal makes a cycle. When it does, Items
// are the existing items on the cycle and Refs the proposed ones.
type CycleResult struct {
	Cycle bool
	Items []ids.ItemID
	Refs  []string
}
