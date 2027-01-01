package port

import (
	"errors"
	"fmt"
	"time"
)

// Errors an External adapter produces.
var (
	ErrTokenInvalid  = errors.New("port: platform token invalid")
	ErrRateLimited   = errors.New("port: platform rate limited")
	ErrUnreachable   = errors.New("port: platform unreachable")
	ErrUnknownResult = errors.New("port: platform result unknown")
	ErrNotFound      = errors.New("port: not found")
	ErrRejected      = errors.New("port: platform rejected the request")
	ErrMismatch      = errors.New("port: platform state does not match")
	// ErrNotApplied means a retry of checks was resubmitted under a key whose
	// earlier send is known not to have taken effect; it was not sent again
	// and the retry needs a new key.
	ErrNotApplied = errors.New("port: retry not applied")
)

// Errors an Exec adapter produces.
var (
	ErrBackendUnreachable = errors.New("port: sandbox backend unreachable")
	ErrNoCapacity         = errors.New("port: no sandbox capacity")
	ErrSandboxSuspended   = errors.New("port: project sandbox suspended")
	ErrMountRejected      = errors.New("port: mount rejected")
	ErrCommandNotFound    = errors.New("port: command not found")
)

// RateLimitedError is ErrRateLimited with the time to retry; RetryAt is zero
// when the platform gave none.
type RateLimitedError struct {
	RetryAt time.Time
}

func (e *RateLimitedError) Error() string {
	if e.RetryAt.IsZero() {
		return ErrRateLimited.Error()
	}
	return fmt.Sprintf("%s: retry at %s", ErrRateLimited, e.RetryAt.Format(time.RFC3339))
}

func (e *RateLimitedError) Unwrap() error { return ErrRateLimited }

// RejectedError is ErrRejected with the platform's text.
type RejectedError struct {
	Text string
}

func (e *RejectedError) Error() string {
	return fmt.Sprintf("%s: %s", ErrRejected, e.Text)
}

func (e *RejectedError) Unwrap() error { return ErrRejected }

// MountRejectedError is ErrMountRejected with the directory refused.
type MountRejectedError struct {
	Directory string
}

func (e *MountRejectedError) Error() string {
	return fmt.Sprintf("%s: directory %s", ErrMountRejected, e.Directory)
}

func (e *MountRejectedError) Unwrap() error { return ErrMountRejected }
