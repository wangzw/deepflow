package port

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// External is what the train needs from the code hosting platform.
type External interface {
	// Project returns the registered project's main clone and remote. tx
	// follows the query convention of base: the caller's transaction, or nil
	// for a read-only one the adapter opens. An unregistered project is
	// ErrNotFound.
	Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (ProjectInfo, error)

	// BranchLink returns the web link of branch in the registered project's
	// repository without reading the platform. tx follows the convention of
	// Project. An unregistered project is ErrNotFound.
	BranchLink(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error)

	// StartCheck opens a check request for a branch. The same branch gives
	// the same check request.
	StartCheck(ctx context.Context, req StartCheckRequest) (train.CheckRequestRef, error)

	// SegmentConclusion reads the conclusion of a segment's check request at
	// head, the segment's tip, against target, its target branch.
	SegmentConclusion(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, head train.Commit, target string) (Conclusion, error)

	// TipConclusion reads the conclusion of a commit on a target branch.
	TipConclusion(ctx context.Context, project ids.ProjectID, target string, tip train.Commit) (Conclusion, error)

	// RetryCheck reruns the failed checks of a check request, sent at most
	// once per key; nothing left to re-run returns nil. See ErrNotApplied.
	RetryCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error

	// RetryTipCheck reruns the failed checks of tip on target, sent at most
	// once per key; nothing left to re-run returns nil. See ErrNotApplied.
	RetryTipCheck(ctx context.Context, project ids.ProjectID, target string, tip train.Commit, key ids.IdempotencyKey) error

	// CancelCheck cancels the running checks of a check request.
	CancelCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error

	// CloseCheckRequest closes a check request.
	CloseCheckRequest(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error

	// CheckCapacity reports how many more checks the platform can run at the
	// same time.
	CheckCapacity(ctx context.Context, project ids.ProjectID) (Capacity, error)

	// BranchTip reads the tip of a branch.
	BranchTip(ctx context.Context, project ids.ProjectID, branch string) (Tip, error)

	// ContainsCommit reports whether a branch contains a commit.
	ContainsCommit(ctx context.Context, project ids.ProjectID, branch string, commit train.Commit) (bool, error)

	// FastForward moves a target branch from one commit to another.
	FastForward(ctx context.Context, req FastForwardRequest) (FastForwardResult, error)

	// DeleteBranch deletes a branch; one already gone counts as done.
	DeleteBranch(ctx context.Context, project ids.ProjectID, branch string, key ids.IdempotencyKey) error
}

// ProjectInfo is the registered data of a project.
type ProjectInfo struct {
	MainClone string
	Remote    string
}

// StartCheckRequest describes a check request to open.
type StartCheckRequest struct {
	Project ids.ProjectID
	Branch  string
	Tip     train.Commit
	Target  string
	Key     ids.IdempotencyKey
}

// ConclusionState is the overall state of a conclusion.
type ConclusionState string

// Conclusion states.
const (
	ConclusionPending ConclusionState = "pending"
	ConclusionPassed  ConclusionState = "passed"
	ConclusionFailed  ConclusionState = "failed"
)

// Conclusion is the outcome of the checks of a commit or a check request.
// RequestOpen and ClosedByTrain are meaningful for segment conclusions only.
type Conclusion struct {
	State         ConclusionState
	Runs          []train.CheckRun
	Failures      []train.FailedCheck
	RequestOpen   bool
	ClosedByTrain bool
}

// Capacity is how many more checks the platform can run at the same time.
// Provided is false when the platform does not say.
type Capacity struct {
	Provided  bool
	Available int
}

// Tip is a branch tip; Exists is false when the branch is absent.
type Tip struct {
	Commit train.Commit
	Exists bool
}

// FastForwardRequest moves Target from From to To.
type FastForwardRequest struct {
	Project  ids.ProjectID
	Target   string
	From, To train.Commit
	Key      ids.IdempotencyKey
}

// FastForwardResult is the outcome of a fast-forward other than an error.
type FastForwardResult string

// Fast-forward results.
const (
	FastForwardDone      FastForwardResult = "done"
	FastForwardTipMoved  FastForwardResult = "tip-moved"
	FastForwardProtected FastForwardResult = "protected"
	FastForwardUnknown   FastForwardResult = "unknown"
)
