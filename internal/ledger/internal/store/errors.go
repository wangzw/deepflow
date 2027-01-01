package store

import "errors"

// The store's errors belong to the class "not valid" of design-ledger
// "错误与失败语义": they report a defect of the mutation or of the caller, the
// caller must not commit, and none is a ledger error a caller recovers from.
// Load never returns ErrNotFound: a record that does not exist is absent from
// the Book.
var (
	// ErrInvalid is matched by the error for a record that the rows cannot
	// hold, such as an invalid enumeration, an empty required identifier, a
	// payload of another event kind or an item without its kind's part, and by
	// the error of New for an invalid Config.
	ErrInvalid = errors.New("ledger store: invalid record")
	// ErrNotFound is matched by the error for an update of a row that is not
	// there.
	ErrNotFound = errors.New("ledger store: row not found")
	// ErrConflict is matched by the error for a write that a row already
	// there excludes: a new row whose key a row already has (an identifier
	// used twice, a second event of one item and sequence number, a second
	// plan version of one item and number, a second live dependency or wait
	// of one key), a second size of a landed event, a second deletion of an
	// event, a second release of a hold, and a second answer or a second
	// withdrawal of a pending item.
	ErrConflict = errors.New("ledger store: conflicting row")
)
