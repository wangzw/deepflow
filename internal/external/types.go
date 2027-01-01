package external

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Project is a registered project as other modules see it. It carries neither
// the forge kind nor the repository's id on the forge.
type Project struct {
	// ID identifies the project.
	ID ids.ProjectID
	// Name is the repository name as the forge shows it; a re-registration
	// updates it.
	Name string
	// Root is the project root directory on the host.
	Root string
	// MemoryDir is the project's memory directory.
	MemoryDir string
	// DefaultBranch is the repository's default branch.
	DefaultBranch string
	// Pending is true for a first registration not yet confirmed.
	Pending bool
}

// PendingRegistration is what Register read and saved, effective after
// Confirm.
type PendingRegistration struct {
	// Project identifies the project the registration creates or updates.
	Project ids.ProjectID
	// Name, RemoteURL and DefaultBranch are the repository name as the forge
	// shows it, the origin remote and the default branch.
	Name, RemoteURL, DefaultBranch string
	// New is true for a first registration and false for an update of an
	// existing project.
	New bool
}

// IssueRef refers to an issue on the forge. Ref is the same text for the same
// issue, so refs may be compared for equality; it is never parsed. URL is the
// issue's web link.
type IssueRef struct {
	Ref, URL string
}

// CheckRequestRef refers to a check request on the forge. Ref is the same text
// for the same request, so refs may be compared for equality; it is never
// parsed. URL is the request's web link.
type CheckRequestRef struct {
	Ref, URL string
}

// Comment is a comment on an issue, without its body, which is read on the
// forge through URL.
type Comment struct {
	// ID is the forge's id of the comment, opaque; URL is its web link and
	// Author the forge account that wrote it.
	ID, URL, Author string
	// At is when the comment was written.
	At time.Time
}

// State is the latest observation of a project (外部情况).
type State struct {
	// Project identifies the observed project.
	Project ids.ProjectID
	// Issues are the issues the service opened for the project.
	Issues []IssueState
	// Branches are the target branches the project uses.
	Branches []BranchState
	// Since is when observation of the project began, its confirmation.
	Since time.Time
	// LastSuccess is when the latest successful round started; zero until the
	// first successful round.
	LastSuccess time.Time
	// LastRound is the latest round; zero before the first round.
	LastRound Round
}

// IssueState is an observed issue.
type IssueState struct {
	// Item is the unit or task the issue was opened for.
	Item ids.ItemID
	// Issue refers to the issue.
	Issue IssueRef
	// Open is whether the issue was open when last observed.
	Open bool
	// Comments are the issue's comments seen so far.
	Comments []Comment
}

// BranchState is an observed target branch.
type BranchState struct {
	// Branch is the branch name and Head its head commit.
	Branch, Head string
	// Exists is false when the branch is not on the forge.
	Exists bool
	// Check is the conclusion of the checks on Head.
	Check CheckSummary
}

// CheckSummary is the conclusion of the checks on a branch head and its link.
type CheckSummary struct {
	// State is the conclusion.
	State ConclusionState
	// URL links to the checks on the forge.
	URL string
}

// Round is the outcome of one observation round.
type Round struct {
	// Started is when the round started reading.
	Started time.Time
	// Succeeded is true when every kind of object was read.
	Succeeded bool
	// Failure is why the round did not succeed; nil when it did.
	Failure *RoundFailure
}

// RoundFailure is why an observation round did not succeed.
type RoundFailure struct {
	// Cause classifies the failure.
	Cause Cause
	// Text describes the failure and contains no token.
	Text string
	// ResumeAt is when the forge is expected to answer again; set only when
	// Cause is CauseRateLimited.
	ResumeAt time.Time
}

// Change is an external change of a project (外部变化).
//
// Number, Project, Kind and At are always set; the other fields are set by
// kind: Issue and Comment for ChangeIssueCommented, Issue and CloseReason for
// ChangeIssueClosed, Issue for ChangeIssueReopened, Branch, OldHead, NewHead
// and BranchGone for ChangeBranchMoved, TokenFailure for ChangeTokenInvalid,
// none for ChangeTokenRestored.
type Change struct {
	// Number is global across projects and increases in commit order.
	Number int64
	// Project identifies the changed project.
	Project ids.ProjectID
	// Kind is the kind of change.
	Kind ChangeKind
	// At is when external appended the change.
	At time.Time
	// Issue refers to the issue that changed.
	Issue IssueRef
	// Comment is the new comment.
	Comment *Comment
	// CloseReason is how the forge says the issue was closed.
	CloseReason CloseReason
	// Branch is the target branch that moved, from OldHead to NewHead.
	Branch, OldHead, NewHead string
	// BranchGone is true when the branch no longer exists.
	BranchGone bool
	// TokenFailure is why the forge token became invalid.
	TokenFailure TokenFailure
}

// ChangeKind is the kind of an external change.
type ChangeKind string

// The kinds of external change.
const (
	ChangeIssueCommented ChangeKind = "issue-commented"
	ChangeIssueClosed    ChangeKind = "issue-closed"
	ChangeIssueReopened  ChangeKind = "issue-reopened"
	ChangeBranchMoved    ChangeKind = "branch-moved"
	ChangeTokenInvalid   ChangeKind = "token-invalid"
	ChangeTokenRestored  ChangeKind = "token-restored"
)

// Valid reports whether k is one of the listed kinds.
func (k ChangeKind) Valid() bool {
	switch k {
	case ChangeIssueCommented, ChangeIssueClosed, ChangeIssueReopened,
		ChangeBranchMoved, ChangeTokenInvalid, ChangeTokenRestored:
		return true
	}
	return false
}

// CloseReason is how an issue was closed.
type CloseReason string

// The ways an issue is closed.
const (
	CloseCompleted  CloseReason = "completed"
	CloseNotPlanned CloseReason = "not-planned"
)

// Valid reports whether r is one of the listed reasons.
func (r CloseReason) Valid() bool {
	switch r {
	case CloseCompleted, CloseNotPlanned:
		return true
	}
	return false
}

// TokenFailure is why no forge token is usable.
type TokenFailure string

// The token failures.
const (
	// TokenUnobtainable means the host token command gave no token.
	TokenUnobtainable TokenFailure = "unobtainable"
	// TokenRejected means the forge does not accept the token.
	TokenRejected TokenFailure = "rejected"
)

// Valid reports whether f is one of the listed failures.
func (f TokenFailure) Valid() bool {
	switch f {
	case TokenUnobtainable, TokenRejected:
		return true
	}
	return false
}

// Forge is a code hosting platform the service supports.
type Forge struct {
	// URL is the canonical https://<host>, lowercase, without a path.
	URL string
	// CLI is the forge's command-line tool.
	CLI ForgeCLI
	// Guide is the paragraph on reading the forge for sessions that belong to
	// no project.
	Guide string
}

// ForgeCLI is a forge's command-line tool: its name and the environment
// variable that hands it the token (GitHub: gh and GH_TOKEN).
type ForgeCLI struct {
	Name, TokenEnv string
}

// The fields of the forge token credential in the credential module. external
// fills CredentialFieldUsername with the forge's HTTPS user name for token
// access (GitHub: x-access-token) and CredentialFieldPassword with the token.
const (
	CredentialFieldUsername = "username"
	CredentialFieldPassword = "password"
)
