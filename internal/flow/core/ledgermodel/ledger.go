// Package ledgermodel is an abstract ledger for the flow model checker: it
// keeps the ledger's records in memory and derives from them the values of
// units and tasks that flow reads, as the ledger does (design-ledger
// "从事件推导状态"). It is test support and does no I/O.
package ledgermodel

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Ledger is an abstract ledger holding the records of any number of
// projects. Use New to create one. It is not safe for concurrent use.
type Ledger struct {
	// Records are replaced, never changed in place: derived values share
	// their slices and pointers.
	items       map[ids.ItemID]item
	events      map[ids.ItemID][]event
	constraints []constraint
	holds       []port.Hold
	// versions keeps each item's plan versions without their State, which
	// is derived.
	versions map[ids.ItemID][]port.PlanVersion
	// submissions keeps each submission without Deleted and Approvals, which
	// are derived.
	submissions map[ids.SubmissionID]port.Submission
	decisions   []decision
	pendings    []port.PendingValue
	// seq is the number of the latest record registered; it orders records
	// across items, which the time cannot do for records registered at the
	// same instant.
	seq int64
}

// New returns an empty ledger.
func New() *Ledger {
	return &Ledger{
		items:       map[ids.ItemID]item{},
		events:      map[ids.ItemID][]event{},
		versions:    map[ids.ItemID][]port.PlanVersion{},
		submissions: map[ids.SubmissionID]port.Submission{},
	}
}

// next returns the number of the next record registered.
func (l *Ledger) next() int64 {
	l.seq++
	return l.seq
}

// item is the record of an item. The task fields are empty for the other
// kinds, the unit fields likewise.
type item struct {
	ID      ids.ItemID
	Kind    port.ItemKind
	Project ids.ProjectID
	Parent  ids.ItemID
	Title   string

	Origin                                        port.Origin
	Scope, DoneCriteria, TargetBranch, Interfaces string

	Priority           port.Priority
	Urgent, Theme, Fix bool
	IntroducedBy       *port.IntroducedBy
}

// event is one event of an item, numbered Seq among all records. Payload is
// nil for created, plan-registered and submitted events; the latter two carry
// Version and Submission instead. Approval is set for approved events.
type event struct {
	ID         ids.EventID
	Seq        int64
	At         time.Time
	Kind       port.EventKind
	Payload    port.EventPayload
	Version    int
	Submission ids.SubmissionID
	Approval   ids.ApprovalID
	Deleted    bool
}

// constraint is a dependency or a wait. RemovedSeq is 0 while it is live;
// otherwise it numbers the removal or cancellation among all records and
// RemovedAt is its time.
type constraint struct {
	Dependency   port.Dependency
	Reason       string
	RegisteredAt time.Time
	RemovedSeq   int64
	RemovedAt    time.Time
}

// decision is a decision; Item is empty for one about its project only.
type decision struct {
	Item           ids.ItemID
	RejectedIssues []string
}
