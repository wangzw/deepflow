package ledger

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Reader reads the ledger. A method that takes a slice of identifiers fails
// with *NotFoundError when one of them is unknown, and with an error wrapping
// ErrInvalidQuery when one names an item of a kind the method does not take. A
// paged list takes a Limit from 1 to 1000 and a Cursor, empty for the first
// page; another limit, or a cursor the method did not issue, fails with an
// error wrapping ErrInvalidQuery, and so does a limit out of that range in
// ChangeQuery or RecentQuery.
//
// The embedded Waiter's sequence grows after every committed transaction that
// wrote the ledger.
type Reader interface {
	changeseq.Waiter

	// Items returns the given items, one per identifier in the order given.
	Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]Item, error)

	// ListItems returns a page of the items f selects, in ascending order of
	// identifier.
	ListItems(ctx context.Context, tx *gorm.DB, f ItemFilter) (ItemPage, error)

	// Plans returns the plan versions and submissions of the given units and
	// tasks, one per identifier in the order given.
	Plans(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ItemPlans, error)

	// StartableAt returns, for each given unit whose conditions to start all
	// hold, the time they last came to hold. A unit whose conditions do not
	// all hold is absent.
	StartableAt(ctx context.Context, tx *gorm.DB, units []ids.ItemID) (map[ids.ItemID]time.Time, error)

	// TaskVerdicts returns the verdicts of the given tasks, one per
	// identifier in the order given.
	TaskVerdicts(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]TaskVerdict, error)

	// Constraints returns the dependencies and waits f selects, with their
	// values, in ascending order of Key.Waiting, Key.Counterpart, Key.Kind,
	// Key.Until, Key.Blocks and then RegisteredAt.
	Constraints(ctx context.Context, tx *gorm.DB, f ConstraintFilter) ([]Constraint, error)

	// Waiters returns, for each given item, the items that have a live
	// dependency or wait on it or on one of its work items, each once and
	// whatever their status, in ascending order of identifier. An item
	// nothing waits on is absent.
	Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)

	// Holds returns the holds f selects in ascending order of identifier.
	Holds(ctx context.Context, tx *gorm.DB, f HoldFilter) ([]HoldRecord, error)

	// HoldsNaming returns, for each given item, the holds not released that
	// name it as their counterpart, in ascending order of identifier. An item
	// no such hold names is absent.
	HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]HoldRecord, error)

	// Decisions returns a page of the decisions f selects, in ascending order
	// of identifier.
	Decisions(ctx context.Context, tx *gorm.DB, f DecisionFilter) (DecisionPage, error)

	// Pendings returns a page of the pending items f selects, in ascending
	// order of identifier.
	Pendings(ctx context.Context, tx *gorm.DB, f PendingFilter) (PendingPage, error)

	// Events returns every event of the given items, grouped by item in the
	// order given and by Seq within an item, deleted events included.
	Events(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]EventRecord, error)

	// Event returns the event with the given identifier as Events gives it,
	// deleted events included, or *NotFoundError with Kind RecordKindEvent
	// when there is none.
	Event(ctx context.Context, tx *gorm.DB, id ids.EventID) (EventRecord, error)

	// CheckCycle reports whether adding what p proposes would close a cycle
	// among the open items of the tenant's projects. It writes nothing. A
	// malformed p fails with an error wrapping ErrInvalidQuery.
	CheckCycle(ctx context.Context, tx *gorm.DB, p CycleProposal) (CycleResult, error)

	// Changes returns the changes q selects.
	Changes(ctx context.Context, tx *gorm.DB, q ChangeQuery) (ChangePage, error)

	// Change returns the change with the given number, or *NotFoundError with
	// Kind RecordKindChange when there is none.
	Change(ctx context.Context, tx *gorm.DB, number int64) (Change, error)

	// RecentChanges returns the latest changes q selects, newest first.
	RecentChanges(ctx context.Context, tx *gorm.DB, q RecentQuery) ([]Change, error)

	// LatestChange returns the number of the latest change of project, of
	// every project of the tenant when project is empty, and 0 when there is
	// none.
	LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error)
}

// Ledger is the ledger's whole upward contract.
type Ledger interface {
	Writer
	Reader
}
