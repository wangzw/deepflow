package model

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// Lookup selects the ledger's records by their stored attributes, for the
// queries. It reads stored attributes only and derives nothing: a status, a
// value or anything else the events say is the derivation's, over a Book that
// Store.Load returns.
//
// Every method runs in tx, which is never nil, and returns only records of the
// tenant of ctx; a ctx without a tenant is an error matching
// tenant.ErrNoTenantInContext. In a query the fields that are set must all
// hold, a zero field or an empty list does not filter, a list selects the
// records that match any of its members, and an identifier that names nothing
// selects nothing.
type Lookup interface {
	// Items returns the identifiers of the items q selects, in ascending
	// order. A query with IDs only returns those of them that exist.
	Items(ctx context.Context, tx *gorm.DB, q ItemQuery) ([]ids.ItemID, error)

	// Children returns, for each given parent that has any, the identifiers
	// of its children in ascending order: the units of a task, the work items
	// of a unit. A parent without children is absent.
	Children(ctx context.Context, tx *gorm.DB, parents []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)

	// Constraints returns the dependencies and waits q selects, in no
	// particular order.
	Constraints(ctx context.Context, tx *gorm.DB, q ConstraintQuery) ([]ledger.ConstraintRecord, error)

	// Waiters returns, for each given item, the waiting items of the
	// dependencies and waits not removed or cancelled whose counterpart is
	// the item or one of its work items, each once, in ascending order. The
	// units of a task are not its work items. An item nothing waits on is
	// absent.
	Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)

	// Holds returns the holds q selects, in no particular order.
	Holds(ctx context.Context, tx *gorm.DB, q HoldQuery) ([]ledger.HoldRecord, error)

	// HoldsNaming returns, for each given item, the holds not released whose
	// Counterpart is the item, in ascending order of identifier. An item no
	// such hold names is absent.
	HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error)

	// Decisions returns the identifiers of the decisions q selects, in
	// ascending order.
	Decisions(ctx context.Context, tx *gorm.DB, q DecisionQuery) ([]ids.DecisionID, error)

	// Pendings returns the identifiers of the pending items q selects, in
	// ascending order.
	Pendings(ctx context.Context, tx *gorm.DB, q PendingQuery) ([]ids.PendingID, error)
}

// ItemQuery selects items for Lookup.Items.
type ItemQuery struct {
	IDs     []ids.ItemID
	Project ids.ProjectID
	Kinds   []ledger.ItemKind
	Parent  ids.ItemID
	// Requirement and Report select the tasks whose Origin they are.
	Requirement ids.RequirementID
	Report      ids.ReportID
	// LatestStateKinds selects the items whose latest status-changing event
	// not deleted is of one of these kinds.
	LatestStateKinds []ledger.EventKind
}

// ConstraintQuery selects dependencies and waits for Lookup.Constraints.
// Waiting and Counterparts match the ends of the constraint's key.
type ConstraintQuery struct {
	Waiting      []ids.ItemID
	Counterparts []ids.ItemID
	// Project selects the constraints whose waiting item is in the project.
	Project ids.ProjectID
	// IncludeRemoved adds removed dependencies and cancelled waits.
	IncludeRemoved bool
}

// HoldQuery selects holds for Lookup.Holds. Items match the item the hold is
// on.
type HoldQuery struct {
	Items []ids.ItemID
	// Project selects the holds on items of the project.
	Project ids.ProjectID
	// IncludeReleased adds released holds.
	IncludeReleased bool
}

// DecisionQuery selects decisions for Lookup.Decisions. Items match the item
// the decision is on and Project its stored project.
type DecisionQuery struct {
	IDs     []ids.DecisionID
	Items   []ids.ItemID
	Project ids.ProjectID
	Source  ledger.DecisionSource
}

// PendingQuery selects pending items for Lookup.Pendings. Item matches the
// subject's item and Project the subject's project, which for an item is the
// item's project. Answered and Withdrawn, when not nil, select by whether the
// pending item has an answer and whether it was withdrawn.
type PendingQuery struct {
	IDs       []ids.PendingID
	Item      ids.ItemID
	Project   ids.ProjectID
	Answered  *bool
	Withdrawn *bool
}
