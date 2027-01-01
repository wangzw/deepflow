// Package observe observes the projects of external: one round reads the
// issue and comment lists from their read positions and the target branches,
// and records the result and the differences.
package observe

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Store is what observation reads and writes in external's tables. The
// signatures name only types of package external, forge, ids, gorm and the
// standard library, so an implementation elsewhere satisfies it without
// importing this package.
//
// Every method takes the tenant from ctx; a context without one gives a
// non-nil error that matches none of external's sentinels. A project that is
// neither confirmed nor a pending first registration gives
// external.ErrProjectNotFound. A failing Save method writes nothing. No value
// passed to or stored by the store contains a token.
//
// Appended changes get their Number from the store inside the saving
// transaction, so numbers increase in commit order across all projects; the
// caller's Number is ignored. A change whose Project differs from the call's
// or whose Kind is not valid gives external.ErrInvalid and the call writes
// nothing. Changes gives external.ErrInvalid for a non-positive limit.
//
// RunStoreContract in package observetest checks an implementation.
type Store interface {
	// Interval is the interval last set by Projects.SetObservation, zero
	// when never set.
	Interval(ctx context.Context, project ids.ProjectID) (time.Duration, error)
	// Progress returns the issue and comment read positions; a project never
	// observed has both at its observation start.
	Progress(ctx context.Context, project ids.ProjectID) (issues, comments time.Time, err error)
	// Issues returns the issues the service opened in the project with their
	// last observed Open; Comments is nil.
	Issues(ctx context.Context, project ids.ProjectID) ([]external.IssueState, error)
	// StoredComments returns the subset of commentIDs already stored, in any
	// order.
	StoredComments(ctx context.Context, project ids.ProjectID, commentIDs []string) ([]string, error)
	// TargetBranches returns the recorded target branches sorted by name.
	TargetBranches(ctx context.Context, project ids.ProjectID) ([]string, error)
	// Branches returns the stored state of the target branches observed at
	// least once.
	Branches(ctx context.Context, project ids.ProjectID) ([]external.BranchState, error)

	// SaveIssues sets Open of each listed issue, matched by Issue.Ref
	// (unknown refs are ignored), appends changes in order and sets the issue
	// read position, in one transaction.
	SaveIssues(ctx context.Context, project ids.ProjectID, issues []external.IssueState, changes []external.Change, position time.Time) error
	// SaveComments stores each comment whose id is not stored yet (one
	// already stored is left as it is), appends changes in order and sets the
	// comment read position, in one transaction.
	SaveComments(ctx context.Context, project ids.ProjectID, comments []forge.Comment, changes []external.Change, position time.Time) error
	// SaveBranches stores head, existence and check summary of each listed
	// branch and appends changes in order, in one transaction.
	SaveBranches(ctx context.Context, project ids.ProjectID, branches []external.BranchState, changes []external.Change) error
	// SaveRound stores round as the latest round; a succeeded round also sets
	// the last success to its Started.
	SaveRound(ctx context.Context, project ids.ProjectID, round external.Round) error

	// Changes returns at most limit changes of the project with Number above
	// after, ascending. tx is the caller's transaction or nil.
	Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]external.Change, error)
	// State returns the project's external state; a pending first
	// registration gives a zero State with Project set. Comments of each issue
	// are the stored ones ordered by time. tx is the caller's transaction or
	// nil.
	State(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (external.State, error)
}
