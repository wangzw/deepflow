package store

import (
	"errors"
	"fmt"
)

// ErrStateConflict is matched by every *StateError.
var ErrStateConflict = errors.New("exec store: record in another state")

// StateError reports that a conditional change found the record in a state it
// does not change from, and changed nothing.
type StateError struct {
	// Record is the kind of record: "sandbox" or "command".
	Record string
	// State is the state the record is in.
	State string
}

// Error names the record kind and its state.
func (e *StateError) Error() string {
	return fmt.Sprintf("exec store: %s is %s", e.Record, e.State)
}

// Is reports whether target is ErrStateConflict.
func (e *StateError) Is(target error) bool {
	return target == ErrStateConflict
}
