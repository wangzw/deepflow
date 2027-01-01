package agent

import (
	"errors"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	// ErrInvalidRequest is wrapped by every validation failure; the message names the field.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrUnknownSession means no such session exists in the tenant.
	ErrUnknownSession = errors.New("unknown session")
	// ErrUnknownRun means no such run exists in the tenant.
	ErrUnknownRun = errors.New("unknown run")
	// ErrUnknownQuestion means no such question exists in the tenant.
	ErrUnknownQuestion = errors.New("unknown question")
	// ErrSessionRunning means the session has a run without an outcome.
	ErrSessionRunning = errors.New("session is running")
	// ErrSessionEnded means the session has ended and is not an architect.
	ErrSessionEnded = errors.New("session has ended")
	// ErrKindNotAllowed means the operation is not allowed for this session kind.
	ErrKindNotAllowed = errors.New("operation not allowed for this session kind")
	// ErrKeyConflict means the idempotency key is recorded for another session or operation.
	ErrKeyConflict = errors.New("idempotency key conflict")
	// ErrNotBackfillable means the run has a total or no outcome yet.
	ErrNotBackfillable = errors.New("run is not backfillable")
	// ErrNoCaller means the request carries no identified run.
	ErrNoCaller = errors.New("no caller identified")
	// ErrUsageDecreased means a cumulative usage figure went down.
	ErrUsageDecreased = errors.New("usage decreased")
	// ErrNotStarted is matched by *NotStartedError.
	ErrNotStarted = errors.New("command not started")
	// ErrNotDelivered means an interrupt request was not written to the run:
	// its stdin is closed, a write whose result is unknown is still
	// unconfirmed, no processing line follows the run, or exec did not write
	// it. The interrupt may already be recorded; calling Interrupt again
	// tries the write again.
	ErrNotDelivered = errors.New("interrupt request not delivered")
)

// NotStartedError reports that the command certainly did not start.
// The run record keeps the outcome not_started and the key is released.
type NotStartedError struct {
	Session            ids.SessionID
	Run                ids.RunID
	Reason             NotStartedReason
	MissingCredentials []string
	Detail             string
}

func (e *NotStartedError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v: %s", ErrNotStarted, e.Reason)
	if len(e.MissingCredentials) > 0 {
		fmt.Fprintf(&b, " (missing credentials: %s)", strings.Join(e.MissingCredentials, ", "))
	}
	if e.Detail != "" {
		fmt.Fprintf(&b, ": %s", e.Detail)
	}
	return b.String()
}

// Is reports whether target is ErrNotStarted.
func (e *NotStartedError) Is(target error) bool {
	return target == ErrNotStarted
}

// KeyConflictError reports that the idempotency key is recorded for another
// session or operation. Session and Run name what holds the key; Run is empty
// when no run holds it, as for a start key whose run did not start.
type KeyConflictError struct {
	Key     ids.IdempotencyKey
	Session ids.SessionID
	Run     ids.RunID
}

func (e *KeyConflictError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v: key %q is held", ErrKeyConflict, e.Key)
	if e.Session != "" {
		fmt.Fprintf(&b, " on session %s", e.Session)
	}
	if e.Run != "" {
		fmt.Fprintf(&b, " by run %s", e.Run)
	}
	return b.String()
}

// Is reports whether target is ErrKeyConflict.
func (e *KeyConflictError) Is(target error) bool {
	return target == ErrKeyConflict
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidRequest, fmt.Sprintf(format, args...))
}
