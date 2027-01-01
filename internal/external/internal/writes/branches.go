package writes

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// FastForward moves branch from expected to next without force and records
// branch as a target branch of the project. Each external.FastForwardOutcome
// comes with a nil error; a send without result gives external.ErrUnknown.
func (s *Service) FastForward(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, expected, next string) (external.FastForwardResult, error) {
	out, err := s.write(ctx, write{
		key:     key,
		project: project,
		op:      forge.Op{Kind: forge.OpFastForward, Branch: branch, Expected: expected, Next: next},
		known:   s.addTarget(project, branch),
	})
	if err != nil {
		return external.FastForwardResult{}, err
	}
	return out.FastForward, nil
}

// DeleteBranch removes branch from the forge; an absent branch returns nil.
func (s *Service) DeleteBranch(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch string) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpDeleteBranch, Branch: branch})
}
