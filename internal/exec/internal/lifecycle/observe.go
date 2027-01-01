package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Observe implements port.Lifecycle.
func (s *Service) Observe(ctx context.Context, id ids.SandboxID) error {
	rec, release, err := s.take(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	return s.settle(ctx, rec)
}

// settle brings a running or suspending record in line with the sandbox module, in the caller's
// turn, as Observe states; records in other states are left alone.
func (s *Service) settle(ctx context.Context, rec SandboxRecord) error {
	if rec.State != StateRunning && rec.State != StateSuspending {
		return nil
	}
	to, at, err := s.observed(ctx, rec)
	if err != nil || to == rec.State {
		return err
	}
	return s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.TransitionSandbox(rec.ID, []RecordState{rec.State}, to, at)
	})
}

// observed returns the state the record takes after what the sandbox module holds of its current
// backend sandbox, and the time of the change.
func (s *Service) observed(ctx context.Context, rec SandboxRecord) (RecordState, time.Time, error) {
	if rec.BackendID == "" {
		return StateSuspended, s.now(), nil
	}
	sb, err := s.cfg.Sandboxes.Get(ctx, rec.BackendID)
	switch {
	case errors.Is(err, sandbox.ErrSandboxNotFound):
		return StateSuspended, s.now(), nil
	case err != nil:
		return "", time.Time{}, s.backendError(ctx, "observe", rec.ID, err)
	case sb.State != sandbox.StateSuspended:
		return StateRunning, s.now(), nil
	case sb.SuspendedAt == nil:
		return StateSuspended, s.now(), nil
	}
	return StateSuspended, sb.SuspendedAt.UTC(), nil
}
