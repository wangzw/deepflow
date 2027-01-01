package ledger

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Change is one entry of the ledger's change log. Entries are appended and
// never modified.
type Change struct {
	// Number is global, from 1, increasing in commit order.
	Number int64
	// Project and Item are those the change is recorded under.
	Project ids.ProjectID
	Item    ids.ItemID
	Kind    ChangeKind
	// Records are the events, holds, submissions, approvals, decisions and
	// pending items the change touches.
	Records []RecordRef
	At      time.Time
	By      Registrant
	Detail  ChangeDetail
}

// RecordRef names a record by its kind and identifier.
type RecordRef struct {
	Kind RecordKind
	ID   string
}

// ChangeDetail is what a change carries besides its common fields. Each field
// is set only for the kinds listed with it and is zero otherwise; the kinds
// event-sized, pending-raised, pending-answered, pending-withdrawn,
// pending-noted and units-ended set none.
type ChangeDetail struct {
	// EventKind is the kind of the event, for event and event-deleted.
	EventKind EventKind
	// Fields names the fields changed, for event-corrected,
	// decision-corrected and item-updated.
	Fields []string
	// ItemBefore and ItemAfter are the attributes before and after, for
	// item-updated.
	ItemBefore *ItemAttributes
	ItemAfter  *ItemAttributes
	// PlanVersionBefore, PlanVersionAfter and Reason are the versions the
	// submission pointed at and why it changed, for submission-updated.
	PlanVersionBefore int
	PlanVersionAfter  int
	Reason            string
	// Counterpart is the item waited on, for wait-started and
	// wait-cancelled.
	Counterpart ids.ItemID
	// HoldReason is the hold's reason, for hold-placed, hold-updated and
	// hold-released.
	HoldReason string
	// AwaitingBefore and AwaitingAfter are what the hold waited for before
	// and after, for hold-updated.
	AwaitingBefore *HoldAwaiting
	AwaitingAfter  *HoldAwaiting
	// Source is the decision's source, for decision-recorded.
	Source DecisionSource
	// Constraint is the dependency or wait, and CausedBy the event that
	// changed its value, for constraint-met, constraint-unmet and
	// constraint-never-met. CausedBy is nil when adding or removing a
	// constraint changed the value.
	Constraint *ConstraintKey
	CausedBy   *EventRef
	// Hold is the hold and CounterpartStatus the status its counterpart
	// ended in, for hold-item-ended.
	Hold              ids.HoldID
	CounterpartStatus Status
}

// EventRef names an event and the item it happened to.
type EventRef struct {
	Item  ids.ItemID
	Event ids.EventID
}

// ChangeQuery selects the changes after After for Changes, at most Limit. An
// empty Project reads every project of the tenant.
type ChangeQuery struct {
	Project ids.ProjectID
	After   int64
	Limit   int
}

// ChangePage is a page of changes in ascending Number. Next is the After of
// the following read; More reports whether changes after Next existed when
// the page was read.
type ChangePage struct {
	Changes []Change
	Next    int64
	More    bool
}

// RecentQuery selects the latest changes for RecentChanges, at most Limit. An
// empty Project reads every project of the tenant; empty Kinds selects every
// kind. A change of kind event passes only when EventKinds is empty or holds
// its Detail.EventKind; changes of other kinds are not affected by EventKinds.
type RecentQuery struct {
	Project    ids.ProjectID
	Kinds      []ChangeKind
	EventKinds []EventKind
	Limit      int
}
