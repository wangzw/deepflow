package flow

import (
	"errors"
	"fmt"
)

// The errors of the contract; callers match them with errors.Is. A control
// that is refused is a reply, not one of these errors.
var (
	// ErrInvalidRequest marks a request, query or payload that fails
	// validation; the message names the field.
	ErrInvalidRequest = errors.New("flow: invalid request")
	// ErrIDConflict marks a control identifier already used for a control of
	// another kind or target.
	ErrIDConflict = errors.New("flow: control identifier already used for another control")
	// ErrUnknownControl marks a control identifier that was never used.
	ErrUnknownControl = errors.New("flow: unknown control")
	// ErrUnknownProject marks a project that is not registered.
	ErrUnknownProject = errors.New("flow: unknown project")
	// ErrInvalidPosition marks a position beyond the last one given out.
	ErrInvalidPosition = errors.New("flow: position beyond the last one given out")
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidRequest, fmt.Sprintf(format, args...))
}
