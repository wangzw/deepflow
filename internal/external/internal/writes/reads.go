package writes

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

var (
	_ external.Checks   = (*Service)(nil)
	_ external.Branches = (*Service)(nil)
)

// reader resolves the project of a read after the tenant and the non-empty
// arguments are checked. Reads are neither recorded nor held back by the
// gate: the forge admits each request itself.
func (s *Service) reader(ctx context.Context, project ids.ProjectID, args map[string]string) (target, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return target{}, errNoTenant
	}
	for name, v := range args {
		if v == "" {
			return target{}, fmt.Errorf("%w: %s is empty", external.ErrInvalid, name)
		}
	}
	return s.resolve(ctx, project)
}

// SegmentConclusion records target as a target branch of the project and
// returns the conclusion of req at head against target. ClosedByService is set
// when the request is closed and the service sent a close of it, whether or not
// that close got a definite reply. Forge errors, a *external.RejectedError
// included, are returned unchanged.
func (s *Service) SegmentConclusion(ctx context.Context, project ids.ProjectID, req external.CheckRequestRef, head, target string) (external.SegmentConclusion, error) {
	t, err := s.reader(ctx, project, map[string]string{"request": req.Ref, "head": head, "target": target})
	if err != nil {
		return external.SegmentConclusion{}, err
	}
	if err = s.store.AddTargetBranch(ctx, project, target); err != nil {
		return external.SegmentConclusion{}, err
	}
	res, err := t.forge.SegmentConclusion(ctx, t.repo, req, head, target)
	if err != nil {
		return external.SegmentConclusion{}, err
	}
	out := external.SegmentConclusion{Conclusion: res.Conclusion, RequestOpen: res.RequestOpen}
	if !res.RequestOpen {
		if out.ClosedByService, err = s.store.ClosedByService(ctx, project, req); err != nil {
			return external.SegmentConclusion{}, err
		}
	}
	return out, nil
}

// BranchConclusion records branch as a target branch of the project and
// returns the conclusion of the checks on the head it reads. A branch the forge
// does not have gives an error matching external.ErrNotFound.
func (s *Service) BranchConclusion(ctx context.Context, project ids.ProjectID, branch string) (external.BranchConclusion, error) {
	t, err := s.reader(ctx, project, map[string]string{"branch": branch})
	if err != nil {
		return external.BranchConclusion{}, err
	}
	if err = s.store.AddTargetBranch(ctx, project, branch); err != nil {
		return external.BranchConclusion{}, err
	}
	h, err := t.forge.Head(ctx, t.repo, branch)
	if err != nil {
		return external.BranchConclusion{}, err
	}
	if !h.Exists {
		return external.BranchConclusion{}, fmt.Errorf("%w: branch %s", external.ErrNotFound, branch)
	}
	c, err := t.forge.BranchConclusion(ctx, t.repo, branch, h.Head)
	if err != nil {
		return external.BranchConclusion{}, err
	}
	return external.BranchConclusion{Head: h.Head, Conclusion: c}, nil
}

// Capacity returns the forge's check capacity.
func (s *Service) Capacity(ctx context.Context, project ids.ProjectID) (external.Capacity, error) {
	t, err := s.reader(ctx, project, nil)
	if err != nil {
		return external.Capacity{}, err
	}
	return t.forge.Capacity(ctx, t.repo)
}

// Head returns the head of branch.
func (s *Service) Head(ctx context.Context, project ids.ProjectID, branch string) (external.BranchHead, error) {
	t, err := s.reader(ctx, project, map[string]string{"branch": branch})
	if err != nil {
		return external.BranchHead{}, err
	}
	return t.forge.Head(ctx, t.repo, branch)
}

// Contains reports whether commit is on branch.
func (s *Service) Contains(ctx context.Context, project ids.ProjectID, branch, commit string) (bool, error) {
	t, err := s.reader(ctx, project, map[string]string{"branch": branch, "commit": commit})
	if err != nil {
		return false, err
	}
	return t.forge.Contains(ctx, t.repo, branch, commit)
}
