// Package model is the contract among the ledger's own units: the records a
// write reads (Book, selected by a Scope), the rows it produces (Writes), the
// pure Mutation that turns one into the other and the Runner that wraps it in a
// write pipeline.
//
// The derivation, the cycle check and the write rules build on Book and Writes;
// the tables implement Store. Fields and methods may be added to Book, Scope,
// Writes, Applied and Store by the units that build on them; renaming or
// removing one needs the architect. The root package does not import this one.
package model

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// Book holds the records a Scope names, deleted, removed and released ones
// included. Records are those of the root package, not copies of them.
type Book struct {
	Items        map[ids.ItemID]ledger.ItemRecord
	Events       map[ids.ItemID][]ledger.EventRecord
	Constraints  []ledger.ConstraintRecord
	Holds        map[ids.HoldID]ledger.HoldRecord
	PlanVersions map[ids.ItemID][]ledger.PlanVersionRecord
	Submissions  map[ids.SubmissionID]ledger.SubmissionRecord
	Decisions    map[ids.DecisionID]ledger.DecisionRecord
	Pendings     map[ids.PendingID]ledger.PendingRecord
	Projects     map[ids.ProjectID]bool
}

// Scope names what a Mutation needs in its Book.
type Scope struct {
	Items []ids.ItemID
	// Closure adds the objects every write reads besides those named.
	Closure bool
	// OpenGraph adds every open item and live constraint of the tenant, for
	// the cycle check.
	OpenGraph   bool
	Events      []ids.EventID
	Holds       []ids.HoldID
	Submissions []ids.SubmissionID
	Decisions   []ids.DecisionID
	Pendings    []ids.PendingID
	Projects    []ids.ProjectID
	// SessionRuns adds the decisions those runs registered, for
	// deduplication.
	SessionRuns []ids.RunID
}

// Writes are the rows a mutation inserts or updates. Each update names its
// target and carries the new value and, where a change shows it, the old one.
type Writes struct {
	// By is the registrant, cause and reason of the whole write: the input's
	// By, or the reporting run for ReportWorkItem. Run gives every change it
	// appends By.Registrant.
	By          ledger.By
	Items       []ledger.ItemRecord
	ItemUpdates []ItemUpdate
	Events      []ledger.EventRecord
	Deletions   []EventDeletion
	Sizes       []SizeWrite
	// Constraints are new dependencies and waits only; registering again one
	// whose key matches an unremoved record is a ConstraintReason.
	Constraints        []ledger.ConstraintRecord
	ConstraintReasons  []ConstraintReason
	ConstraintRemovals []ConstraintRemoval
	Holds              []ledger.HoldRecord
	HoldUpdates        []HoldUpdate
	HoldReleases       []HoldRelease
	PlanVersions       []ledger.PlanVersionRecord
	Submissions        []ledger.SubmissionRecord
	Repoints           []Repoint
	Decisions          []ledger.DecisionRecord
	Corrections        []CorrectionWrite
	Pendings           []ledger.PendingRecord
	PendingNotes       []PendingNoteWrite
	PendingAnswers     []PendingAnswerWrite
	PendingWithdrawals []PendingWithdrawal
	// Duplicate is set when the call repeats an existing registration and
	// writes nothing.
	Duplicate ledger.RecordRef
}

// ItemUpdate replaces an item's record, its attributes only.
type ItemUpdate struct {
	Old, New ledger.ItemRecord
}

// EventDeletion marks an event deleted.
type EventDeletion struct {
	Event    ids.EventID
	Deletion ledger.Deletion
}

// SizeWrite records the change size of a landed event that has none.
type SizeWrite struct {
	Event ids.EventID
	New   ledger.ChangeSize
}

// ConstraintReason replaces the reason of an unremoved dependency or wait, the
// only thing that registering it again changes.
type ConstraintReason struct {
	Key      ledger.ConstraintKey
	Old, New string
}

// ConstraintRemoval removes a dependency or cancels a wait.
type ConstraintRemoval struct {
	Key     ledger.ConstraintKey
	Removal ledger.Removal
}

// HoldUpdate changes what a hold waits for.
type HoldUpdate struct {
	Hold     ids.HoldID
	Old, New ledger.HoldAwaiting
}

// HoldRelease releases a hold.
type HoldRelease struct {
	Hold    ids.HoldID
	Removal ledger.Removal
}

// Repoint points a submission at another plan version of its unit. Reason is
// why, as the submission-updated change shows it.
type Repoint struct {
	Submission ids.SubmissionID
	Old, New   int
	Reason     string
}

// CorrectionWrite appends a correction to an event or a decision, exactly one
// of Event and Decision. Record holds the replaced values, NewEvent or
// NewDecision the values that replace them.
type CorrectionWrite struct {
	Event       ids.EventID
	Decision    ids.DecisionID
	Record      ledger.CorrectionRecord
	NewEvent    *ledger.EventFix
	NewDecision *ledger.DecisionFix
}

// PendingNoteWrite adds a note to a pending item.
type PendingNoteWrite struct {
	Pending ids.PendingID
	Note    ledger.PendingNote
}

// PendingAnswerWrite records the answer to a pending item.
type PendingAnswerWrite struct {
	Pending ids.PendingID
	Answer  ledger.PendingAnswer
}

// PendingWithdrawal withdraws a pending item.
type PendingWithdrawal struct {
	Pending ids.PendingID
	Removal ledger.Removal
}

// Env is what a mutation may not read from anywhere else: the time of the write
// and the source of new identifiers.
type Env struct {
	Now time.Time
	IDs IDSource
}

// IDSource gives new identifiers.
type IDSource interface {
	ItemID() ids.ItemID
	EventID() ids.EventID
	HoldID() ids.HoldID
	SubmissionID() ids.SubmissionID
	ApprovalID() ids.ApprovalID
	DecisionID() ids.DecisionID
	PendingID() ids.PendingID
}

// Mutation is one write rule. It is pure: Apply reads Book and Env only, runs
// the ledger's registration checks and returns the writes, or an error of
// ledger's error contract and nothing to write.
type Mutation interface {
	// Scope says what Apply reads.
	Scope() Scope
	Apply(b *Book, env Env) (Writes, error)
}

// Applied is what Run did: the writes and the changes appended to the change
// log, in the order the log defines.
type Applied struct {
	Writes  Writes
	Changes []ledger.Change
	// Changed are the items whose records the write changed, each once, in
	// ascending order of identifier; empty when it changed none. The Runner
	// fills it from the derivation's ChangedItems.
	Changed []ids.ItemID
}

// Runner is the write pipeline. Run loads the mutation's scope, derives the
// state before, applies the mutation, persists its writes, derives the state
// after and appends the changes, all in tx. On any error nothing is written.
type Runner interface {
	Run(ctx context.Context, tx *gorm.DB, m Mutation) (Applied, error)
}
