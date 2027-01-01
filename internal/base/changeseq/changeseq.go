// Package changeseq defines the interfaces a module uses to let readers wait
// for a change instead of polling.
//
// A sequence is a counter of committed changes within one process. It carries
// no content and is not persisted, so its values mean nothing across restarts;
// the change records stay where each module's design puts them. New returns
// the implementation and BumpAfterCommit bumps after the caller's transaction
// commits. Another Waiter implementation, such as one ledger builds on the
// speed change log, keeps the contract of Waiter.
package changeseq

import "context"

// Waiter lets a reader wait until the sequence is greater than a value it has
// seen.
//
// Within one process the sequence never decreases. A change whose transaction
// commits after ChangeSeq returned s makes WaitChange(ctx, s) return. The same
// holds for the s that WaitChange returned. A reader therefore takes the
// sequence first and reads the data after.
type Waiter interface {
	// ChangeSeq returns the current sequence.
	ChangeSeq() uint64

	// WaitChange returns the current sequence as soon as it is greater than
	// seen, and at once when it already is, also when ctx has ended. It
	// returns ctx.Err() itself, not wrapped, when ctx ends first and no other
	// error.
	WaitChange(ctx context.Context, seen uint64) (uint64, error)
}

// Seq is a Waiter that the module owning the changes can advance.
type Seq interface {
	Waiter

	// Bump increments the sequence and wakes every waiter. Call it only after
	// the transaction that made the change has committed; a writer inside a
	// transaction uses BumpAfterCommit instead.
	Bump()
}
