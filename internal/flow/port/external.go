package port

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ExternalChangeKind is the kind of an external change.
type ExternalChangeKind string

// The values of ExternalChangeKind; each constant's text is the text external uses.
const (
	ExternalChangeKindIssueCommented ExternalChangeKind = "issue-commented"
	ExternalChangeKindIssueClosed    ExternalChangeKind = "issue-closed"
	ExternalChangeKindIssueReopened  ExternalChangeKind = "issue-reopened"
	ExternalChangeKindBranchMoved    ExternalChangeKind = "branch-moved"
	ExternalChangeKindTokenInvalid   ExternalChangeKind = "token-invalid"
	ExternalChangeKindTokenRestored  ExternalChangeKind = "token-restored"
)

var externalChangeKindValues = []ExternalChangeKind{
	ExternalChangeKindIssueCommented,
	ExternalChangeKindIssueClosed,
	ExternalChangeKindIssueReopened,
	ExternalChangeKindBranchMoved,
	ExternalChangeKindTokenInvalid,
	ExternalChangeKindTokenRestored,
}

// Valid reports whether k is one of the listed values.
func (k ExternalChangeKind) Valid() bool { return validEnum(k, externalChangeKindValues) }

// String returns the text of k.
func (k ExternalChangeKind) String() string { return string(k) }

// Values returns every value in its documented order.
func (ExternalChangeKind) Values() []ExternalChangeKind {
	return slices.Clone(externalChangeKindValues)
}

// ParseExternalChangeKind returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseExternalChangeKind(s string) (ExternalChangeKind, error) {
	return parseEnum("external change kind", s, externalChangeKindValues)
}

// CloseReason is why an issue is closed.
type CloseReason string

// The values of CloseReason; each constant's text is the text external uses.
const (
	CloseReasonCompleted  CloseReason = "completed"
	CloseReasonNotPlanned CloseReason = "not-planned"
)

var closeReasonValues = []CloseReason{
	CloseReasonCompleted,
	CloseReasonNotPlanned,
}

// Valid reports whether k is one of the listed values.
func (k CloseReason) Valid() bool { return validEnum(k, closeReasonValues) }

// String returns the text of k.
func (k CloseReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (CloseReason) Values() []CloseReason { return slices.Clone(closeReasonValues) }

// ParseCloseReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCloseReason(s string) (CloseReason, error) {
	return parseEnum("close reason", s, closeReasonValues)
}

// TokenFailure is how the forge token failed.
type TokenFailure string

// The values of TokenFailure; each constant's text is the text external uses.
const (
	TokenFailureUnobtainable TokenFailure = "unobtainable"
	TokenFailureRejected     TokenFailure = "rejected"
)

var tokenFailureValues = []TokenFailure{
	TokenFailureUnobtainable,
	TokenFailureRejected,
}

// Valid reports whether k is one of the listed values.
func (k TokenFailure) Valid() bool { return validEnum(k, tokenFailureValues) }

// String returns the text of k.
func (k TokenFailure) String() string { return string(k) }

// Values returns every value in its documented order.
func (TokenFailure) Values() []TokenFailure { return slices.Clone(tokenFailureValues) }

// ParseTokenFailure returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTokenFailure(s string) (TokenFailure, error) {
	return parseEnum("token failure", s, tokenFailureValues)
}

// RefusalReason is why a registration was refused.
type RefusalReason string

// The values of RefusalReason; each constant's text is the text external uses.
const (
	RefusalReasonNotRepositoryRoot    RefusalReason = "not-repository-root"
	RefusalReasonNoOrigin             RefusalReason = "no-origin"
	RefusalReasonCredentialsInRemote  RefusalReason = "credentials-in-remote"
	RefusalReasonUnsupportedForge     RefusalReason = "unsupported-forge"
	RefusalReasonShallowClone         RefusalReason = "shallow-clone"
	RefusalReasonTokenUnobtainable    RefusalReason = "token-unobtainable" //nolint:gosec // G101: refusal reason label, not a credential
	RefusalReasonRepositoryUnreadable RefusalReason = "repository-unreadable"
	RefusalReasonDirectoryMismatch    RefusalReason = "directory-mismatch"
	RefusalReasonCredentialUpdate     RefusalReason = "credential-update" //nolint:gosec // G101: refusal reason label, not a credential
	RefusalReasonDirectoryOverlap     RefusalReason = "directory-overlap"
	RefusalReasonOutsideProjectRoots  RefusalReason = "outside-project-roots"
)

var refusalReasonValues = []RefusalReason{
	RefusalReasonNotRepositoryRoot,
	RefusalReasonNoOrigin,
	RefusalReasonCredentialsInRemote,
	RefusalReasonUnsupportedForge,
	RefusalReasonShallowClone,
	RefusalReasonTokenUnobtainable,
	RefusalReasonRepositoryUnreadable,
	RefusalReasonDirectoryMismatch,
	RefusalReasonCredentialUpdate,
	RefusalReasonDirectoryOverlap,
	RefusalReasonOutsideProjectRoots,
}

// Valid reports whether k is one of the listed values.
func (k RefusalReason) Valid() bool { return validEnum(k, refusalReasonValues) }

// String returns the text of k.
func (k RefusalReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (RefusalReason) Values() []RefusalReason { return slices.Clone(refusalReasonValues) }

// ParseRefusalReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseRefusalReason(s string) (RefusalReason, error) {
	return parseEnum("refusal reason", s, refusalReasonValues)
}

// Registration is the result of Register: the project found or created, with
// New true for a first registration.
type Registration struct {
	Project       ids.ProjectID
	Name          string
	RemoteURL     string
	DefaultBranch string
	New           bool
}

// ProjectInfo is what external knows of a project; Pending is true before the
// registration is confirmed.
type ProjectInfo struct {
	ID            ids.ProjectID
	Name          string
	Root          string
	MemoryDir     string
	DefaultBranch string
	Pending       bool
}

// Comment is a comment on an issue.
type Comment struct {
	ID, URL, Author string
	At              time.Time
}

// ExternalChange is a change observed on the platform, numbered in the order
// external appended it. The fields after Kind apply to the kinds that set them.
type ExternalChange struct {
	Number       int64
	Project      ids.ProjectID
	Kind         ExternalChangeKind
	At           time.Time
	Issue        IssueRef
	Comment      *Comment
	CloseReason  CloseReason
	Branch       string
	OldHead      string
	NewHead      string
	BranchGone   bool
	TokenFailure TokenFailure
}

// IssueState is the latest observation of an issue the service opened.
type IssueState struct {
	Item  ids.ItemID
	Issue IssueRef
	Open  bool
}

// The errors of External, with the meaning external gives them. Texts never
// contain a token.
var (
	ErrProjectNotFound     = errors.New("port: project not found")
	ErrRegistrationRefused = errors.New("port: registration refused")
	ErrTokenInvalid        = errors.New("port: forge token invalid")
	ErrRateLimited         = errors.New("port: rate limited")
	ErrUnreachable         = errors.New("port: forge unreachable")
	ErrUnknownResult       = errors.New("port: write result unknown")
	ErrIssueNotFound       = errors.New("port: issue not found on the platform")
	ErrRejected            = errors.New("port: rejected by the platform")
	ErrMismatch            = errors.New("port: platform state does not match")
)

// RegistrationError is ErrRegistrationRefused with the reason. Text is the
// refusal's words for the user and may name host paths, so Error leaves it
// out and it never goes into logs.
type RegistrationError struct {
	Reason RefusalReason
	Text   string
}

// Error names the reason.
func (e *RegistrationError) Error() string {
	return fmt.Sprintf("%s: %s", ErrRegistrationRefused, e.Reason)
}

// Unwrap returns ErrRegistrationRefused.
func (e *RegistrationError) Unwrap() error { return ErrRegistrationRefused }

// TokenError is ErrTokenInvalid with the failure. Text describes the failure
// for the user and may name host paths, so Error leaves it out and it never
// goes into logs.
type TokenError struct {
	Failure TokenFailure
	Text    string
}

// Error names the failure.
func (e *TokenError) Error() string {
	return fmt.Sprintf("%s: %s", ErrTokenInvalid, e.Failure)
}

// Unwrap returns ErrTokenInvalid.
func (e *TokenError) Unwrap() error { return ErrTokenInvalid }

// RateLimitError is ErrRateLimited with the time requests may resume.
type RateLimitError struct {
	ResumeAt time.Time
}

// Error names the resume time.
func (e *RateLimitError) Error() string {
	return fmt.Sprintf("%s: resume at %s", ErrRateLimited, e.ResumeAt.UTC().Format(time.RFC3339))
}

// Unwrap returns ErrRateLimited.
func (e *RateLimitError) Unwrap() error { return ErrRateLimited }

// RejectedError is ErrRejected with the platform's words. Text is for the
// user and may name paths, so Error leaves it out and it never goes into
// logs.
type RejectedError struct {
	Text string
}

// Error is the text of ErrRejected.
func (*RejectedError) Error() string { return ErrRejected.Error() }

// Unwrap returns ErrRejected.
func (e *RejectedError) Unwrap() error { return ErrRejected }

// External is what flow uses of the external module: registration, the
// observation interval, project lookup, external changes and the latest issue
// states, and the issue writes. Reads take the caller's transaction or nil.
type External interface {
	// Register reads the repository in dir and records a pending registration.
	Register(ctx context.Context, dir string) (Registration, error)
	// Confirm confirms a pending registration.
	Confirm(ctx context.Context, project ids.ProjectID) error
	// Withdraw withdraws a pending registration.
	Withdraw(ctx context.Context, project ids.ProjectID) error
	// SetObservation sets the interval at which the platform is observed.
	SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error

	// Project returns what is known of a project.
	Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (ProjectInfo, error)
	// RemoteURL returns the registered remote URL of a project.
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)

	// ChangesAppended wakes a waiter when changes are appended.
	ChangesAppended() changeseq.Waiter
	// Changes returns at most limit changes of a project numbered after after.
	Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]ExternalChange, error)
	// IssueStates returns the latest observation of the issues of a project.
	IssueStates(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]IssueState, error)

	// OpenIssue opens an issue for an item; the same key returns the same issue.
	OpenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (IssueRef, error)
	// CloseIssue closes an issue.
	CloseIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue IssueRef, reason CloseReason) error
	// ReopenIssue reopens an issue.
	ReopenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue IssueRef) error
	// LinkSubIssue makes child a sub-issue of parent.
	LinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child IssueRef) error
	// UnlinkSubIssue removes child from the sub-issues of parent.
	UnlinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child IssueRef) error
}
