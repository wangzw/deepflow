package store

import "errors"

var (
	// ErrInvalid reports a record or argument the store refuses before it
	// runs a statement: a required field is missing, a JSON value is not
	// JSON, or train's contract refuses a value. The message names the field.
	ErrInvalid = errors.New("train store: invalid")
	// ErrNotFound reports that the record a function needs does not exist in
	// the tenant.
	ErrNotFound = errors.New("train store: not found")
	// ErrConflict reports a write that contradicts a stored record in a way
	// the function's comment names; nothing was changed.
	ErrConflict = errors.New("train store: conflict")
	// ErrOutsideTransact reports a write whose context does not come from this
	// store's Transact; no statement ran.
	ErrOutsideTransact = errors.New("train store: write outside Transact")
)
