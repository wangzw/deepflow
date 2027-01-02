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
// included. Records are those of the root package, not copies of them. A
// record the scope does not reach is absent, so a missing record says nothing
// about the ledger; a record the scope reaches twice is held once. An open
// item a Book holds only because of Scope.OpenGraph comes with only its latest
// state-changing event that is not deleted.
type Book struct {
	Items        map[ids.ItemID]ledger.ItemRecord
	Events       map[ids.ItemID][]ledger.EventRecord
	Constraints  []ledger.ConstraintRecord
	Holds        map[ids.HoldID]ledger.HoldRecord
	PlanVersions map[ids.ItemID][]ledger.PlanVersionRecord
	Submissions  map[ids.SubmissionID]ledger.SubmissionRecord
	Decisions    map[ids.DecisionID]ledger.DecisionRecord
	Pendings     map[ids.PendingID]ledger.PendingRecord
	// Projects says, for each project of Scope.Projects, whether it was ever
	// registered. The Runner fills it; Store.Load leaves it nil.
	Projects map[ids.ProjectID]bool
}

// Scope names what a Mutation needs in its Book. A record named by its
// identifier brings more than itself: a named event its item, a named hold its
// item and its counterpart, a named submission its unit, a named decision its
// item, and a named pending item its subject item, each such item with what an
// item of Items comes with. The decisions of SessionRuns come without their
// items.
type Scope struct {
	Items []ids.ItemID
	// Closure adds the objects a write can affect (design-ledger "一次写入",
	// step 2), in two tiers. Tier 1 are the affected items: the items the
	// scope names, directly or through a named record (S0); the unit of each
	// work item of S0, and the task of each unit of S0 and of those units
	// (the tasks T); the items with a constraint that is not removed on an
	// item of S0, on a work item under one or on a task of T; and the items
	// with an unreleased hold naming an item of S0. Tier 1 items come with
	// what a named item comes with. Tier 2 is the context, each with its
	// record and its events only: the counterparts of the constraints that
	// tier 1 items wait with, the unit of each such counterpart that is a
	// work item, and every unit of a task of T.
	Closure bool
	// OpenGraph adds, for the cycle check (design-ledger "检查成环"), every
	// open item that S0 reaches, going between open items along the graph
	// of steps: from an item to the counterparts of its constraints that
	// are not removed, from a task to its units, from a unit to its work
	// items and from a work item to its unit; and every constraint that is
	// not removed from a reached item to an open one. An item is open when its
	// latest state-changing event that is not deleted is not landed,
	// completed or cancelled. An open item comes with that one event, unless
	// the scope reaches it otherwise.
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
