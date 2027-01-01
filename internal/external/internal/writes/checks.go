package writes

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// StartCheck starts a check request for branch at head against target and
// records target as a target branch of the project. The forge reuses the
// request it has for the branch and target, so a new key yields the same
// request; one whose head is not head gives external.ErrMismatch.
func (s *Service) StartCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, head, target string) (external.CheckRequestRef, error) {
	out, err := s.write(ctx, write{
		key:     key,
		project: project,
		op:      forge.Op{Kind: forge.OpStartCheck, Branch: branch, Target: target, Head: head},
		known:   s.addTarget(project, target),
	})
	if err != nil {
		return external.CheckRequestRef{}, err
	}
	return out.Request, nil
}

// RetryCheck re-runs the failed part of req, sent at most once per key;
// nothing left to re-run returns nil without a send. A resubmission whose
// earlier send did not take effect gives external.ErrNotApplied and sends
// nothing.
func (s *Service) RetryCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpRetryCheck, Request: req})
}

// RetryBranchCheck re-runs the failed part of the checks on commit head of
// target branch branch, as RetryCheck does for a check request. It does not
// record branch as a target branch.
func (s *Service) RetryBranchCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, head string) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpRetryBranchCheck, Branch: branch, Head: head})
}

// CancelCheck stops the checks of req that are still running; nothing running
// returns nil.
func (s *Service) CancelCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpCancelCheck, Request: req})
}

// CloseCheckRequest leaves req closed; a request already closed returns nil.
func (s *Service) CloseCheckRequest(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpCloseCheckRequest, Request: req})
}

// addTarget is a known step that records branch as a target branch of the
// project, so the branch is recorded even when the write then fails.
func (s *Service) addTarget(project ids.ProjectID, branch string) step {
	return func(ctx context.Context, _ target) (forge.Outcome, bool, error) {
		return forge.Outcome{}, false, s.store.AddTargetBranch(ctx, project, branch)
	}
}
