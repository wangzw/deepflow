package external

import (
	"errors"
	"time"
)

// The failure reasons of the methods of this package's interfaces, matched with
// errors.Is. Error texts never contain a token.
var (
	// ErrInvalid means malformed arguments, such as a relative directory, an
	// empty branch, a non-positive interval or limit, an invalid key or an
	// unknown enum value; nothing was done.
	ErrInvalid = errors.New("external: invalid argument")
	// ErrProjectNotFound means no project under the id or name; a pending
	// first registration is found by id only.
	ErrProjectNotFound = errors.New("external: project not found")
	// ErrRegistrationRefused means the registration was refused; the error is
	// a *RegistrationError.
	ErrRegistrationRefused = errors.New("external: registration refused")
	// ErrUnknownForge means a forge URL that is not among Materials.Forges.
	ErrUnknownForge = errors.New("external: unknown forge")
	// ErrTokenInvalid means no token is obtainable or the forge does not
	// accept it; the request was not sent or did not take effect. A
	// *TokenError carries the failure.
	ErrTokenInvalid = errors.New("external: forge token invalid")
	// ErrRateLimited means the forge limits requests or the request gate is
	// paused. A *RateLimitError carries the expected resume time.
	ErrRateLimited = errors.New("external: rate limited")
	// ErrUnreachable means no connection, or a read got no reply.
	ErrUnreachable = errors.New("external: forge unreachable")
	// ErrUnknown means a write was sent and got no definite reply; the caller
	// resubmits with the same key.
	ErrUnknown = errors.New("external: write result unknown")
	// ErrNotFound means the issue, check request or branch no longer exists
	// on the forge.
	ErrNotFound = errors.New("external: not found on the forge")
	// ErrRejected means no permission, or content the forge refuses, a write
	// failing because the repository was renamed included. A *RejectedError
	// carries the forge's words.
	ErrRejected = errors.New("external: rejected by the forge")
	// ErrMismatch means the same key with different content, or an existing
	// check request whose head is not the commit to check.
	ErrMismatch = errors.New("external: content mismatch")
	// ErrNotApplied means Checks.RetryCheck or Checks.RetryBranchCheck was
	// resubmitted under a key whose earlier send is known not to have taken
	// effect; it was not sent again and a retry needs a new key.
	ErrNotApplied = errors.New("external: retry not applied")
)

// RegistrationError is a refused registration. It matches
// ErrRegistrationRefused and, when Cause is set, every error Cause matches.
type RegistrationError struct {
	// Reason is the kind of refusal.
	Reason RefusalReason
	// Text is the refusal's own words for the user; it contains no token.
	Text string
	// Cause is the failure that made the registration fail, such as an
	// ErrTokenInvalid or ErrRateLimited error; nil when there is none.
	Cause error
}

// Error returns the reason, Text and Cause's text.
func (e *RegistrationError) Error() string {
	s := ErrRegistrationRefused.Error() + ": " + string(e.Reason)
	if e.Text != "" {
		s += ": " + e.Text
	}
	if e.Cause != nil {
		s += ": " + e.Cause.Error()
	}
	return s
}

// Unwrap returns ErrRegistrationRefused and, when set, Cause.
func (e *RegistrationError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrRegistrationRefused}
	}
	return []error{ErrRegistrationRefused, e.Cause}
}

// RefusalReason is the kind of a registration refusal.
type RefusalReason string

// The kinds of registration refusal.
const (
	// RefusedNotRepositoryRoot means the directory is not a repository root.
	RefusedNotRepositoryRoot RefusalReason = "not-repository-root"
	// RefusedNoOrigin means the repository has no origin remote.
	RefusedNoOrigin RefusalReason = "no-origin"
	// RefusedCredentialsInRemote means the origin remote carries a password.
	RefusedCredentialsInRemote RefusalReason = "credentials-in-remote"
	// RefusedUnsupportedForge means the origin remote belongs to no supported
	// forge.
	RefusedUnsupportedForge RefusalReason = "unsupported-forge"
	// RefusedShallowClone means the main clone is shallow.
	RefusedShallowClone RefusalReason = "shallow-clone"
	// RefusedTokenUnobtainable means no forge token could be obtained.
	RefusedTokenUnobtainable RefusalReason = "token-unobtainable" //nolint:gosec // G101: refusal reason label, not a credential
	// RefusedRepositoryUnreadable means the repository could not be read on
	// the forge.
	RefusedRepositoryUnreadable RefusalReason = "repository-unreadable"
	// RefusedDirectoryMismatch means the repository is registered with
	// another directory.
	RefusedDirectoryMismatch RefusalReason = "directory-mismatch"
	// RefusedCredentialUpdate means the forge token credential could not be
	// updated.
	RefusedCredentialUpdate RefusalReason = "credential-update" //nolint:gosec // G101: refusal reason label, not a credential
	// RefusedDirectoryOverlap means the directory is another project's root,
	// lies inside one or contains one. First registrations not yet confirmed
	// count as projects.
	RefusedDirectoryOverlap RefusalReason = "directory-overlap"
	// RefusedOutsideProjectRoots means the directory does not lie strictly
	// inside any of the deployer's project roots.
	RefusedOutsideProjectRoots RefusalReason = "outside-project-roots"
)

// Valid reports whether r is one of the listed kinds.
func (r RefusalReason) Valid() bool {
	switch r {
	case RefusedNotRepositoryRoot, RefusedNoOrigin, RefusedCredentialsInRemote,
		RefusedUnsupportedForge, RefusedShallowClone, RefusedTokenUnobtainable,
		RefusedRepositoryUnreadable, RefusedDirectoryMismatch, RefusedCredentialUpdate,
		RefusedDirectoryOverlap, RefusedOutsideProjectRoots:
		return true
	}
	return false
}

// TokenError is a token failure. It matches ErrTokenInvalid.
type TokenError struct {
	// Failure is why no token is usable.
	Failure TokenFailure
	// Text describes the failure; it contains no token.
	Text string
}

// Error returns Failure and Text.
func (e *TokenError) Error() string {
	s := ErrTokenInvalid.Error() + ": " + string(e.Failure)
	if e.Text != "" {
		s += ": " + e.Text
	}
	return s
}

// Unwrap returns ErrTokenInvalid.
func (e *TokenError) Unwrap() error { return ErrTokenInvalid }

// RateLimitError is a rate limit. It matches ErrRateLimited.
type RateLimitError struct {
	// ResumeAt is when the forge is expected to answer again; always set.
	ResumeAt time.Time
}

// Error returns ResumeAt.
func (e *RateLimitError) Error() string {
	return ErrRateLimited.Error() + " until " + e.ResumeAt.Format(time.RFC3339)
}

// Unwrap returns ErrRateLimited.
func (e *RateLimitError) Unwrap() error { return ErrRateLimited }

// RejectedError is a refusal by the forge. It matches ErrRejected.
type RejectedError struct {
	// Text is the forge's words; it contains no token.
	Text string
}

// Error returns Text.
func (e *RejectedError) Error() string {
	if e.Text == "" {
		return ErrRejected.Error()
	}
	return ErrRejected.Error() + ": " + e.Text
}

// Unwrap returns ErrRejected.
func (e *RejectedError) Unwrap() error { return ErrRejected }

// Cause classifies a forge failure.
type Cause string

// The causes, one per forge failure sentinel, and CauseOther for the rest.
const (
	CauseTokenInvalid Cause = "token-invalid"
	CauseRateLimited  Cause = "rate-limited"
	CauseUnreachable  Cause = "unreachable"
	CauseUnknown      Cause = "unknown"
	CauseNotFound     Cause = "not-found"
	CauseRejected     Cause = "rejected"
	CauseMismatch     Cause = "mismatch"
	CauseNotApplied   Cause = "not-applied"
	CauseOther        Cause = "other"
)

// Valid reports whether c is one of the listed causes.
func (c Cause) Valid() bool {
	switch c {
	case CauseTokenInvalid, CauseRateLimited, CauseUnreachable, CauseUnknown,
		CauseNotFound, CauseRejected, CauseMismatch, CauseNotApplied, CauseOther:
		return true
	}
	return false
}

// CauseOf returns the cause of err: "" for nil; otherwise the cause of the
// first sentinel err matches in the order ErrTokenInvalid, ErrRateLimited,
// ErrUnreachable, ErrUnknown, ErrNotFound, ErrRejected, ErrMismatch,
// ErrNotApplied; CauseOther when it matches none of them.
func CauseOf(err error) Cause {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrTokenInvalid):
		return CauseTokenInvalid
	case errors.Is(err, ErrRateLimited):
		return CauseRateLimited
	case errors.Is(err, ErrUnreachable):
		return CauseUnreachable
	case errors.Is(err, ErrUnknown):
		return CauseUnknown
	case errors.Is(err, ErrNotFound):
		return CauseNotFound
	case errors.Is(err, ErrRejected):
		return CauseRejected
	case errors.Is(err, ErrMismatch):
		return CauseMismatch
	case errors.Is(err, ErrNotApplied):
		return CauseNotApplied
	default:
		return CauseOther
	}
}
