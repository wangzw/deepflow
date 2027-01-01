package store

import "errors"

// The store's errors. Each is returned wrapped, matched with errors.Is.
var (
	// ErrInvalid reports a required field that is missing or a JSON field that
	// is not JSON; the message names the field.
	ErrInvalid = errors.New("flow store: invalid record")
	// ErrNotFound reports that the record a function names does not exist.
	ErrNotFound = errors.New("flow store: record not found")
	// ErrConflict reports a conflict, only from the functions that name it.
	ErrConflict = errors.New("flow store: conflict")
	// ErrOutsideTransact reports a write whose context did not come from this
	// store's Transact; no statement ran.
	ErrOutsideTransact = errors.New("flow store: write outside Transact")
)
