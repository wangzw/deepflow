package lifecycle

import (
	"context"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// Resume implements exec.Sandboxes.
func (s *Service) Resume(ctx context.Context, ref exec.SandboxRef) error {
	rec, err := s.resolve(ctx, ref)
	if err != nil {
		return err
	}
	rec, release, err := s.take(ctx, rec.ID)
	if err != nil {
		return err
	}
	defer release()
	return s.resume(ctx, rec)
}

// resume brings the record to running in the caller's turn. A creating record continues its
// creation; otherwise the backend sandbox is resumed in place while the sandbox module has it and
// rebuilt when it does not. A record whose backend sandbox is suspended or gone is recorded
// suspended first and stays suspended when the resume fails.
func (s *Service) resume(ctx context.Context, rec SandboxRecord) error {
	switch rec.State {
	case StateDestroyed:
		return exec.ErrSandboxDestroyed
	case StateCreating:
		return s.build(ctx, rec)
	}
	sb, gone, err := s.current(ctx, "resume", rec)
	if err != nil {
		return err
	}
	was := rec.State
	running := !gone && sb.State == sandbox.StateRunning
	switch {
	case running && was == StateRunning:
		return nil
	case !running && was != StateSuspended:
		at := s.suspendedAt(sb)
		err := s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
			return tx.TransitionSandbox(rec.ID, []RecordState{was}, StateSuspended, at)
		})
		if err != nil {
			return err
		}
		was = StateSuspended
	}
	if gone {
		return s.createNew(ctx, rec, was)
	}
	if err := s.cfg.Paths.CheckMounts(ctx, rec.Declaration.Mounts); err != nil {
		return err
	}
	if err := s.cfg.Sandboxes.Resume(ctx, rec.BackendID); err != nil {
		return s.backendError(ctx, "resume", rec.ID, err)
	}
	return s.finish(ctx, rec.ID, rec.BackendID, port.DeliverResumed, was)
}
