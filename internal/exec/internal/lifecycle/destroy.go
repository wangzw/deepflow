package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// Destroy implements exec.Sandboxes. The record is destroyed and its unfinished commands ended in
// one records transaction before the sandbox module is asked to destroy the current backend
// sandbox and every other one labelled as the sandbox's; a failure there is returned with the
// record already destroyed, and a repeated call destroys again.
func (s *Service) Destroy(ctx context.Context, id ids.SandboxID) error {
	rec, release, err := s.take(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	if err = s.markDestroyed(ctx, rec, s.now()); err != nil {
		return err
	}
	s.signers.drop(id)

	backends, first := s.labelledBackends(ctx, rec)
	for _, b := range backends {
		err = s.cfg.Sandboxes.Destroy(ctx, b)
		if err != nil && !errors.Is(err, sandbox.ErrSandboxNotFound) {
			if first == nil {
				first = s.backendError(ctx, "destroy", id, err)
			}
			continue
		}
		s.forget(ctx, id, b)
	}
	return first
}

// DestroyDedicated implements exec.Sandboxes.
func (s *Service) DestroyDedicated(ctx context.Context, project ids.ProjectID) error {
	rec, err := s.resolve(ctx, exec.DedicatedOf(project))
	if errors.Is(err, exec.ErrNoSuchSandbox) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.Destroy(ctx, rec.ID)
}

// markDestroyed records the sandbox destroyed at at, unless it already is, and ends its unfinished
// commands, in one records transaction.
func (s *Service) markDestroyed(ctx context.Context, rec SandboxRecord, at time.Time) error {
	return s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		if rec.State != StateDestroyed {
			from := []RecordState{StateCreating, StateRunning, StateSuspending, StateSuspended}
			if err := tx.TransitionSandbox(rec.ID, from, StateDestroyed, at); err != nil {
				return err
			}
		}
		_, err := tx.EndUnfinishedCommands(rec.ID, at)
		return err
	})
}

// labelledBackends returns the record's current backend sandbox and every other one the sandbox
// module holds under exec's label for the sandbox, left by attempts that crashed. A failure to list
// is returned with the backend sandboxes found until then.
func (s *Service) labelledBackends(ctx context.Context, rec SandboxRecord) ([]string, error) {
	var out []string
	if rec.BackendID != "" {
		out = append(out, rec.BackendID)
	}
	q := sandbox.ListQuery{Labels: map[string]string{labelSandbox: string(rec.ID)}}
	for {
		page, err := s.cfg.Sandboxes.List(ctx, q)
		if err != nil {
			return out, s.backendError(ctx, "list", rec.ID, err)
		}
		if len(page) == 0 {
			return out, nil
		}
		for _, sb := range page {
			if sb.ID != rec.BackendID {
				out = append(out, sb.ID)
			}
		}
		q.After = page[len(page)-1].ID
	}
}
