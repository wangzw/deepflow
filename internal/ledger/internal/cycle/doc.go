// Package cycle decides whether a write call closes a cycle in the graph of
// steps over the ledger's open items, design-ledger "检查成环". It is pure: it
// reads only the book, the open predicate and the addition it is given, does no
// I/O and keeps nothing between calls. The ledger's write rules call it inside
// their write transaction, and its cycle query calls it for a proposal.
package cycle

import "github.com/wangzw/deepflow/internal/ledger"

// Addition is what one write call adds to the ledger and removes from it.
type Addition struct {
	// Items are the call's new items with the identifiers the call assigned.
	// They are open; a parent may be another new item. An identifier that the
	// book already holds, or that two new items share, is malformed.
	Items []ledger.ItemRecord
	// Constraints are the dependencies and waits the call adds, in the call's
	// order. One whose key equals a constraint of the book that is unremoved
	// and not in Removed brings nothing new; a repeated key counts once.
	Constraints []ledger.ConstraintKey
	// Removed are the keys of the book's constraints that the same call
	// removes; those constraints take no part.
	Removed []ledger.ConstraintKey
}
