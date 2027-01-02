package assembly

import (
	"context"
	"errors"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/port"
)

// externalAdapter implements port.External over external's projects, materials, checks and branches.
type externalAdapter struct {
	projects  external.Projects
	materials external.Materials
	checks    external.Checks
	branches  external.Branches
}

var _ port.External = (*externalAdapter)(nil)

func newExternalAdapter(p external.Projects, m external.Materials, c external.Checks, b external.Branches) *externalAdapter {
	return &externalAdapter{projects: p, materials: m, checks: c, branches: b}
}

var (
	conclusionStates = map[external.ConclusionState]port.ConclusionState{
		external.ConclusionPending: port.ConclusionPending, external.ConclusionPassed: port.ConclusionPassed,
		external.ConclusionFailed: port.ConclusionFailed,
	}
	failureClasses = map[external.FailureClass]train.FailureClass{
		external.FailureCode: train.FailureTestOrCode, external.FailureCancelled: train.FailureCancelled,
		external.FailureTimedOut: train.FailureTimeout, external.FailureNotStarted: train.FailureNotStarted,
	}
	fastForwardResults = map[external.FastForwardOutcome]port.FastForwardResult{
		external.FastForwardSucceeded: port.FastForwardDone, external.FastForwardHeadMoved: port.FastForwardTipMoved,
		external.FastForwardProtectionRejected: port.FastForwardProtected,
	}
)

// Project reads a first registration not yet confirmed as not registered.
func (a *externalAdapter) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
	p, err := a.projects.Project(ctx, tx, project)
	switch {
	case err != nil:
		return port.ProjectInfo{}, externalError("look up the project", err)
	case p.Pending:
		return port.ProjectInfo{}, port.ErrNotFound
	}
	remote, err := a.materials.RemoteURL(ctx, tx, project)
	if err != nil {
		return port.ProjectInfo{}, externalError("read the remote", err)
	}
	return port.ProjectInfo{MainClone: p.Root, Remote: remote}, nil
}

func (a *externalAdapter) BranchLink(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error) {
	link, err := a.materials.BranchURL(ctx, tx, project, branch)
	if err != nil {
		return "", externalError("read the branch link", err)
	}
	return link, nil
}

func (a *externalAdapter) StartCheck(ctx context.Context, req port.StartCheckRequest) (train.CheckRequestRef, error) {
	ref, err := a.checks.StartCheck(ctx, req.Key, req.Project, req.Branch, string(req.Tip), req.Target)
	if err != nil {
		return train.CheckRequestRef{}, externalError("start a check", err)
	}
	return train.CheckRequestRef{Ref: ref.Ref, Link: ref.URL}, nil
}

func (a *externalAdapter) SegmentConclusion(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, head train.Commit, target string) (port.Conclusion, error) {
	const op = "read a segment conclusion"
	c, err := a.checks.SegmentConclusion(ctx, project, checkRequest(ref), string(head), target)
	if err != nil {
		return port.Conclusion{}, externalError(op, err)
	}
	out, ok := conclusionOf(c.Conclusion)
	if !ok {
		return port.Conclusion{}, fixedError(op, nil)
	}
	out.RequestOpen, out.ClosedByTrain = c.RequestOpen, c.ClosedByService
	return out, nil
}

// TipConclusion reads a head other than tip as pending, never as the conclusion of another commit.
func (a *externalAdapter) TipConclusion(ctx context.Context, project ids.ProjectID, target string, tip train.Commit) (port.Conclusion, error) {
	const op = "read a tip conclusion"
	c, err := a.checks.BranchConclusion(ctx, project, target)
	if err != nil {
		return port.Conclusion{}, externalError(op, err)
	}
	if c.Head != string(tip) {
		return port.Conclusion{State: port.ConclusionPending}, nil
	}
	out, ok := conclusionOf(c.Conclusion)
	if !ok {
		return port.Conclusion{}, fixedError(op, nil)
	}
	return out, nil
}

// conclusionOf reports false for a state or a failure class it does not know.
func conclusionOf(c external.Conclusion) (port.Conclusion, bool) {
	state, ok := conclusionStates[c.State]
	if !ok {
		return port.Conclusion{}, false
	}
	out := port.Conclusion{State: state}
	for _, r := range c.Runs {
		out.Runs = append(out.Runs, train.CheckRun{Name: r.Name, Link: r.URL, StartedAt: r.Started, EndedAt: r.Ended})
	}
	for _, e := range c.Evidence {
		class, ok := failureClasses[e.Class]
		if !ok {
			return port.Conclusion{}, false
		}
		var files []string
		for _, l := range e.Locations {
			if l.Path != "" && !slices.Contains(files, l.Path) {
				files = append(files, l.Path)
			}
		}
		out.Failures = append(out.Failures, train.FailedCheck{
			Name: e.Check, Link: e.LogURL, Class: class, Retryable: e.Retryable, Files: files, FilesKnown: !e.LocationsUnreadable,
		})
	}
	return out, true
}

func checkRequest(ref train.CheckRequestRef) external.CheckRequestRef {
	return external.CheckRequestRef{Ref: ref.Ref, URL: ref.Link}
}

func (a *externalAdapter) RetryCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	return externalError("retry a check", a.checks.RetryCheck(ctx, key, project, checkRequest(ref)))
}

func (a *externalAdapter) RetryTipCheck(ctx context.Context, project ids.ProjectID, target string, tip train.Commit, key ids.IdempotencyKey) error {
	return externalError("retry the checks of a tip", a.checks.RetryBranchCheck(ctx, key, project, target, string(tip)))
}

func (a *externalAdapter) CancelCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	return externalError("cancel a check", a.checks.CancelCheck(ctx, key, project, checkRequest(ref)))
}

func (a *externalAdapter) CloseCheckRequest(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	return externalError("close a check request", a.checks.CloseCheckRequest(ctx, key, project, checkRequest(ref)))
}

func (a *externalAdapter) CheckCapacity(ctx context.Context, project ids.ProjectID) (port.Capacity, error) {
	c, err := a.checks.Capacity(ctx, project)
	if err != nil {
		return port.Capacity{}, externalError("read the check capacity", err)
	}
	return port.Capacity{Provided: c.Provided, Available: c.Available}, nil
}

func (a *externalAdapter) BranchTip(ctx context.Context, project ids.ProjectID, branch string) (port.Tip, error) {
	h, err := a.branches.Head(ctx, project, branch)
	if err != nil {
		return port.Tip{}, externalError("read a branch tip", err)
	}
	return port.Tip{Commit: train.Commit(h.Head), Exists: h.Exists}, nil
}

func (a *externalAdapter) ContainsCommit(ctx context.Context, project ids.ProjectID, branch string, commit train.Commit) (bool, error) {
	on, err := a.branches.Contains(ctx, project, branch, string(commit))
	if err != nil {
		return false, externalError("look for a commit on a branch", err)
	}
	return on, nil
}

// FastForward reads a missing target branch as a moved tip: the move is not a landing.
func (a *externalAdapter) FastForward(ctx context.Context, req port.FastForwardRequest) (port.FastForwardResult, error) {
	const op = "fast-forward"
	res, err := a.branches.FastForward(ctx, req.Key, req.Project, req.Target, string(req.From), string(req.To))
	switch {
	case errors.Is(err, external.ErrUnknown):
		return port.FastForwardUnknown, nil
	case errors.Is(err, external.ErrNotFound):
		return port.FastForwardTipMoved, nil
	case err != nil:
		return "", externalError(op, err)
	}
	if r, ok := fastForwardResults[res.Outcome]; ok {
		return r, nil
	}
	return "", fixedError(op, nil)
}

func (a *externalAdapter) DeleteBranch(ctx context.Context, project ids.ProjectID, branch string, key ids.IdempotencyKey) error {
	return externalError("delete a branch", a.branches.DeleteBranch(ctx, key, project, branch))
}

// externalError translates an error of external into the port's; nil stays nil. An error of any other kind names op
// and nothing else, so no text of external or the platform reaches a record, and unwraps to err.
func externalError(op string, err error) error {
	var limit *external.RateLimitError
	var rejected *external.RejectedError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, external.ErrTokenInvalid):
		return port.ErrTokenInvalid
	case errors.As(err, &limit):
		return &port.RateLimitedError{RetryAt: limit.ResumeAt}
	case errors.Is(err, external.ErrRateLimited):
		return &port.RateLimitedError{}
	case errors.Is(err, external.ErrUnreachable):
		return port.ErrUnreachable
	case errors.Is(err, external.ErrUnknown):
		return port.ErrUnknownResult
	case errors.Is(err, external.ErrNotFound), errors.Is(err, external.ErrProjectNotFound):
		return port.ErrNotFound
	case errors.As(err, &rejected):
		return &port.RejectedError{Text: rejected.Text}
	case errors.Is(err, external.ErrRejected):
		return port.ErrRejected
	case errors.Is(err, external.ErrMismatch):
		return port.ErrMismatch
	case errors.Is(err, external.ErrNotApplied):
		return port.ErrNotApplied
	}
	return fixedError(op, err)
}

func fixedError(op string, cause error) error {
	return &opError{text: "train external: " + op + ": failed", cause: cause}
}
