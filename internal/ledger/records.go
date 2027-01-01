package ledger

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Registrant is who registered a record: the engine, a run or a user's
// control. Run is set exactly for RegistrantKindRun and Control exactly for
// RegistrantKindControl; neither is set for RegistrantKindEngine.
type Registrant struct {
	Kind RegistrantKind
	Run  ids.RunID
	// Control is flow's identifier of the control, opaque to the ledger.
	Control string
}

// Cause is what caused a registration by the engine. Exactly the field of its
// Kind is set; the zero Cause means none.
type Cause struct {
	Kind     CauseKind
	Event    ids.EventID
	Decision ids.DecisionID
	Pending  ids.PendingID
	Run      ids.RunID
	// Report is a train report's number within the item's project.
	Report int64
	// Control is flow's identifier of the control, opaque to the ledger.
	Control string
}

// By says who registers, what caused it and the one-line reason of the
// operation. Every write input carries one.
type By struct {
	Registrant Registrant
	Cause      Cause
	Reason     string
}

// Commit is a Git commit, kept as given and never interpreted.
type Commit string

// CommitRange is a range of commits, Base excluded and Tip included.
type CommitRange struct {
	Base, Tip Commit
}

// Artifact is a file a submission refers to, by its path and the digest of its
// content.
type Artifact struct {
	Path, Digest string
}

// IssueRef is an opaque reference to an issue on the code hosting platform and
// its link.
type IssueRef struct {
	Ref, Link string
}

// ChangeSize is the size of a change: the files changed and the lines added and
// deleted in code, tests, documents and generated files.
type ChangeSize struct {
	Files                            int
	CodeAdded, CodeDeleted           int
	TestAdded, TestDeleted           int
	DocAdded, DocDeleted             int
	GeneratedAdded, GeneratedDeleted int
}

// ReviewIssue is one issue of a return. ID is unique within its return.
type ReviewIssue struct {
	ID    string
	Owner IssueOwner
	Text  string
}

// IntroducedBy names the units that introduced the defect a fix unit repairs,
// or says why they were not found. Exactly one of Units and Unknown is set.
type IntroducedBy struct {
	Units   []ids.ItemID
	Unknown string
}

// Origin is where a task comes from: a requirement or a cross-project report.
// Exactly one field is set.
type Origin struct {
	Requirement ids.RequirementID
	Report      ids.ReportID
}

// Basis is what a decision rests on: a grant flow recorded, opaque to the
// ledger, or the user's answer to a pending item. Exactly one field is set.
type Basis struct {
	Grant   string
	Pending ids.PendingID
}

// ConstraintKey names a dependency or a wait, which have no identifier of
// their own. A dependency is named by all five fields; a wait by Kind, Waiting
// and Counterpart, with Until and Blocks empty.
type ConstraintKey struct {
	Kind        ConstraintKind
	Waiting     ids.ItemID
	Counterpart ids.ItemID
	Until       Until
	Blocks      Blocks
}

// DependencySpec is a dependency of a known item on On, as it is added,
// removed and listed.
type DependencySpec struct {
	On     ids.ItemID
	Until  Until
	Blocks Blocks
	Reason string
}

// HoldAwaiting is what a hold waits for: a pending item, or a change flow names
// in its own terms. Both fields are empty when the hold waits for nothing.
type HoldAwaiting struct {
	Pending ids.PendingID
	Change  string
}

// ItemRecord is an item with its current attributes, as UpdateItem last changed
// them. Exactly the part of its Kind is set: Task for a task, Unit for a unit,
// WorkItem for a work item. Parent is zero for a task.
type ItemRecord struct {
	ID        ids.ItemID
	Kind      ItemKind
	Project   ids.ProjectID
	Parent    ids.ItemID
	Title     string
	CreatedAt time.Time
	CreatedBy Registrant
	Task      *TaskFields
	Unit      *UnitFields
	WorkItem  *WorkItemFields
}

// TaskFields are the fields only a task has.
type TaskFields struct {
	Origin       Origin
	Scope        string
	DoneCriteria string
	TargetBranch string
	Interfaces   string
}

// UnitFields are the fields only a unit has.
type UnitFields struct {
	Priority     Priority
	Urgent       bool
	Theme        bool
	Fix          bool
	IntroducedBy *IntroducedBy
}

// WorkItemFields are the fields only a work item has.
type WorkItemFields struct {
	// Number is the work item's number in its unit's plan.
	Number string
}

// EventRecord is an event as registered, with its corrections and, once
// deleted, its deletion.
type EventRecord struct {
	ID ids.EventID
	// Item is the item the event happened to.
	Item ids.ItemID
	// Seq is the event's order within its item, from 1.
	Seq     int
	Kind    EventKind
	Payload Payload
	By      By
	At      time.Time
	// CauseDeleted marks a cause that was deleted after this event was
	// registered. It is filled when the event is read and is not stored.
	CauseDeleted bool
	Deleted      *Deletion
	Corrections  []CorrectionRecord
}

// Deletion is when, by whom and why an event was deleted.
type Deletion struct {
	At     time.Time
	By     Registrant
	Reason string
}

// EventFix holds the correctable fields of an event: its reason, its cause and
// the texts of returned issues keyed by issue ID. A nil member is unchanged; a
// non-nil Cause that is the zero Cause clears the event's cause, and a non-zero
// one is accepted only for an event the engine registered.
type EventFix struct {
	Reason     *string
	Cause      *Cause
	IssueTexts map[string]string
}

// DecisionFix holds the correctable fields of a decision, its texts. A nil
// member is unchanged. Rejected issues and the source are not correctable. A
// non-nil Basis that is the zero Basis clears the basis, and non-nil Options,
// even empty, replace the options.
type DecisionFix struct {
	Question  *string
	Options   []string
	Choice    *string
	Rationale *string
	Undo      *string
	Basis     *Basis
}

// CorrectionRecord is one correction of an event or a decision. Event or
// Decision holds the values the correction replaced, for the fields it
// changed.
type CorrectionRecord struct {
	At       time.Time
	By       Registrant
	Reason   string
	Event    *EventFix
	Decision *DecisionFix
}

// ConstraintRecord is a dependency or a wait as registered, with its removal
// or cancellation.
type ConstraintRecord struct {
	Key          ConstraintKey
	Reason       string
	RegisteredAt time.Time
	RegisteredBy Registrant
	Removed      *Removal
}

// Removal is when, by whom and why a dependency was removed, a wait cancelled,
// a hold released or a pending item withdrawn.
type Removal struct {
	At     time.Time
	By     Registrant
	Reason string
}

// HoldRecord is a hold on a unit or task as placed, with its release.
type HoldRecord struct {
	ID   ids.HoldID
	Item ids.ItemID
	// Reason is flow's identifier of the reason, opaque to the ledger.
	Reason string
	Detail string
	// Counterpart is the item the hold names, zero when none.
	Counterpart ids.ItemID
	Awaiting    HoldAwaiting
	PlacedAt    time.Time
	PlacedBy    Registrant
	Released    *Removal
}

// PlanVersionRecord is one version of a unit's plan or of a task's interface
// list. Versions count from 1 per item.
type PlanVersionRecord struct {
	Item          ids.ItemID
	Version       int
	CopyPath      string
	Digest        string
	NeedsWorktree bool
	ChangesCode   bool
	// Credentials are the names of the credentials the plan names.
	Credentials  []string
	RegisteredAt time.Time
	RegisteredBy Registrant
}

// SubmissionRecord is a submission of a unit for review.
type SubmissionRecord struct {
	ID          ids.SubmissionID
	Unit        ids.ItemID
	PlanVersion int
	// Commits is nil for a submission without commits.
	Commits      *CommitRange
	Evidence     *Artifact
	Report       *Artifact
	Export       *Artifact
	Size         *ChangeSize
	RegisteredAt time.Time
	RegisteredBy Registrant
}

// DecisionRecord is a decision as registered, with its corrections.
type DecisionRecord struct {
	ID      ids.DecisionID
	Project ids.ProjectID
	// Item is zero for a decision that belongs to the project only.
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
	RegisteredAt   time.Time
	By             By
	Corrections    []CorrectionRecord
}

// PendingRecord is a pending item as raised, with its notes, its answer or its
// withdrawal.
type PendingRecord struct {
	ID      ids.PendingID
	Subject PendingSubject
	Kind    PendingKind
	// Raiser is the run that raised the item, zero when the engine did.
	Raiser         ids.RunID
	Stops          PendingStops
	Question       string
	Background     string
	Options        []string
	Recommendation string
	Notes          []PendingNote
	Answer         *PendingAnswer
	Withdrawn      *Removal
	RaisedAt       time.Time
	By             By
}

// PendingSubject is what a pending item is about: an item, or the project with
// at most one of TargetBranch, Credential and Report describing it.
type PendingSubject struct {
	Project      ids.ProjectID
	Item         ids.ItemID
	TargetBranch string
	// Credential is the name of a credential, never its value.
	Credential string
	Report     ids.ReportID
}

// PendingNote is a note the engine added to a pending item.
type PendingNote struct {
	At   time.Time
	Text string
}

// PendingAnswer is the user's answer to a pending item, in the user's words as
// given.
type PendingAnswer struct {
	At   time.Time
	Text string
	By   Registrant
}
