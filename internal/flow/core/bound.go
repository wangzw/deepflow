package core

import "github.com/wangzw/deepflow/internal/flow/port"

// BoundWrite is a ledger or flow write of a plan or a step that needs the
// result of an earlier ledger write of the same plan or step, such as the
// pending item's id in the hold that waits for it, or a hold's id as the key
// of its mark. Exactly one of Ledger and Flow is set; each is pure and
// builds the write from the result of the ledger write at After, and an
// error from it fails the input.
type BoundWrite struct {
	// After is the index, in the plan's or step's Ledger, of the write whose
	// result the bound write needs.
	After  int
	Ledger func(port.WriteResult) (port.LedgerWrite, error)
	Flow   func(port.WriteResult) (FlowWrite, error)
}

func validBound(bound []BoundWrite, ledger int) error {
	for i, b := range bound {
		if (b.Ledger == nil) == (b.Flow == nil) {
			return invalid("bound write %d does not set exactly one of Ledger and Flow", i)
		}
		if b.After < 0 || b.After >= ledger {
			return invalid("bound write %d after ledger write %d of %d", i, b.After, ledger)
		}
	}
	return nil
}
