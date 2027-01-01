package store

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
)

// ProjectRow is a row of external_projects: a confirmed project.
type ProjectRow struct {
	tenant.Model
	ID            string `gorm:"primaryKey"`
	Name          string
	Root          string
	MemoryDir     string
	RemoteURL     string
	ForgeURL      string
	RepoID        string
	RepoPath      string
	DefaultBranch string
	// ObserveInterval is the observation interval; zero means the default.
	ObserveInterval time.Duration
	// RegisteredAt is when the registration in effect was saved.
	RegisteredAt time.Time
	// ConfirmedAt is when the first registration was confirmed, where
	// observation starts; later registrations leave it unchanged.
	ConfirmedAt time.Time
}

// TableName returns "external_projects".
func (ProjectRow) TableName() string { return "external_projects" }

// PendingRegistrationRow is a row of external_pending_registrations: a saved
// registration not yet confirmed, at most one per project and one per
// repository.
type PendingRegistrationRow struct {
	tenant.Model
	ProjectID     string `gorm:"primaryKey"`
	Name          string
	Root          string
	MemoryDir     string
	RemoteURL     string
	ForgeURL      string
	RepoID        string
	RepoPath      string
	DefaultBranch string
	// ObserveInterval is the observation interval set on a first registration
	// before it was confirmed; zero means the default.
	ObserveInterval time.Duration
	// IsNew is true for a first registration and false for an update of the
	// project ProjectID names.
	IsNew     bool
	CreatedAt time.Time `gorm:"autoCreateTime:false"`
}

// TableName returns "external_pending_registrations".
func (PendingRegistrationRow) TableName() string { return "external_pending_registrations" }

// TargetBranchRow is a row of external_target_branches: a target branch of a
// project and its state when last observed.
type TargetBranchRow struct {
	tenant.Model
	ProjectID string `gorm:"primaryKey"`
	Branch    string `gorm:"primaryKey"`
	// Observed is false until an observation stored Head, BranchExists and the
	// check conclusion.
	Observed     bool
	Head         string
	BranchExists bool
	CheckState   string
	CheckURL     string
	// RecordedAt and ObservedAt are nil when the writer had no instant.
	RecordedAt *time.Time
	ObservedAt *time.Time
}

// TableName returns "external_target_branches".
func (TargetBranchRow) TableName() string { return "external_target_branches" }

// IssueRow is a row of external_issues: the issue the service opened for an
// item of a project.
type IssueRow struct {
	tenant.Model
	ProjectID string `gorm:"primaryKey"`
	ItemID    string `gorm:"primaryKey"`
	IssueRef  string
	IssueURL  string
	// Open is whether the issue was open when last observed.
	Open bool
}

// TableName returns "external_issues".
func (IssueRow) TableName() string { return "external_issues" }

// CommentRow is a row of external_comments: a comment seen on an issue of
// external_issues, without its body.
type CommentRow struct {
	tenant.Model
	ProjectID string `gorm:"primaryKey"`
	CommentID string `gorm:"primaryKey"`
	IssueRef  string
	URL       string
	Author    string
	WrittenAt time.Time
}

// TableName returns "external_comments".
func (CommentRow) TableName() string { return "external_comments" }

// ObservationProgressRow is a row of external_observation_progress: how far
// observation of a project has read and how its latest round ended. A nil
// instant has not happened yet.
type ObservationProgressRow struct {
	tenant.Model
	ProjectID          string `gorm:"primaryKey"`
	IssuePosition      *time.Time
	CommentPosition    *time.Time
	LastSuccessAt      *time.Time
	LastRoundStartedAt *time.Time
	LastRoundSucceeded bool
	LastRoundCause     string
	LastRoundText      string
	LastRoundResumeAt  *time.Time
}

// TableName returns "external_observation_progress".
func (ObservationProgressRow) TableName() string { return "external_observation_progress" }

// ChangeRow is a row of external_changes: one external change of a project.
type ChangeRow struct {
	tenant.Model
	// Number is one more than the tenant's highest when the change is
	// appended.
	Number     int64 `gorm:"primaryKey"`
	ProjectID  string
	Kind       string
	AppendedAt time.Time
	// Content holds the fields of the change's kind as JSON text.
	Content string
}

// TableName returns "external_changes".
func (ChangeRow) TableName() string { return "external_changes" }

// WriteRecordRow is a row of external_write_records: a write operation under
// its idempotency key.
type WriteRecordRow struct {
	tenant.Model
	IdempotencyKey string `gorm:"primaryKey"`
	ProjectID      string
	OpKind         string
	ItemID         string
	RequestRef     string
	Digest         string
	// Op and Outcome are forge.Op and forge.Outcome as JSON text; Outcome is
	// empty until the operation succeeded.
	Op    string
	State string
	// SentAt is when the intent was committed; the zero time for a record
	// that succeeded without a send.
	SentAt time.Time
	// Reruns is the re-run count read before a retry-check was sent.
	Reruns       int
	Outcome      string
	FailureCause string
	FailureText  string
	FinishedAt   *time.Time
	UpdatedAt    *time.Time `gorm:"autoUpdateTime:false"`
}

// TableName returns "external_write_records".
func (WriteRecordRow) TableName() string { return "external_write_records" }

// TokenStateRow is a row of external_token_states: whether a forge's token is
// invalid, why, and since when.
type TokenStateRow struct {
	tenant.Model
	ForgeURL string `gorm:"primaryKey"`
	Invalid  bool
	Failure  string
	Since    time.Time
}

// TableName returns "external_token_states".
func (TokenStateRow) TableName() string { return "external_token_states" }

// ForgeCredentialRow is a row of external_forge_credentials: the id of a
// forge's token credential in the credential module.
type ForgeCredentialRow struct {
	tenant.Model
	ForgeURL     string `gorm:"primaryKey"`
	CredentialID string
}

// TableName returns "external_forge_credentials".
func (ForgeCredentialRow) TableName() string { return "external_forge_credentials" }
