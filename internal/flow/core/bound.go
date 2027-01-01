package core

import "github.com/wangzw/deepflow/internal/flow/port"

// BoundWrite is a ledger or flow write of a plan or a step that needs the
// result of a ledger write applied before it in the same plan or step, such
// as the pending item's id in the hold that waits for it, or that hold's id,
// placed by an earlier bound write, as the key of the hold's mark.
type BoundWrite struct {
	// After is the index, in the plan's or step's Ledger, of the write the
	// line applies the bound write after, following the bound writes listed
	// before it. Bound writes are listed in the order of their After, so the
	// line applies them in the order listed.
	After int
	// Exactly one of Ledger and Flow is set. Each is pure and builds the
	// write from results, the results of every ledger write applied before
	// the bound write, in the order applied: the Ledger writes up to and
	// including the one at After, and the bound ledger writes listed before
	// it; a flow write has no result. An error from it fails the input.
	Ledger func(results []port.WriteResult) (port.LedgerWrite, error)
	Flow   func(results []port.WriteResult) (FlowWrite, error)
}

func validBound(bound []BoundWrite, ledger int) error {
	for i, b := range bound {
		if (b.Ledger == nil) == (b.Flow == nil) {
			return invalid("bound write %d does not set exactly one of Ledger and Flow", i)
		}
		if b.After < 0 || b.After >= ledger {
			return invalid("bound write %d after ledger write %d of %d", i, b.After, ledger)
		}
		if i > 0 && b.After < bound[i-1].After {
			return invalid("bound write %d after ledger write %d, listed after one after ledger write %d", i, b.After, bound[i-1].After)
		}
	}
	return nil
}
