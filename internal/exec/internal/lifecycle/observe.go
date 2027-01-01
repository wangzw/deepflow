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
	sb, gone, err := s.current(ctx, "observe", rec)
	switch {
	case err != nil:
		return "", time.Time{}, err
	case !gone && sb.State != sandbox.StateSuspended:
		return StateRunning, s.now(), nil
	}
	return StateSuspended, s.suspendedAt(sb), nil
}

// current reads the record's current backend sandbox from the sandbox module for op; gone is true
// when the record has none or the sandbox module no longer has it.
func (s *Service) current(ctx context.Context, op string, rec SandboxRecord) (sandbox.Sandbox, bool, error) {
	if rec.BackendID == "" {
		return sandbox.Sandbox{}, true, nil
	}
	sb, err := s.cfg.Sandboxes.Get(ctx, rec.BackendID)
	switch {
	case errors.Is(err, sandbox.ErrSandboxNotFound):
		return sandbox.Sandbox{}, true, nil
	case err != nil:
		return sandbox.Sandbox{}, false, s.backendError(ctx, op, rec.ID, err)
	}
	return sb, false, nil
}

// suspendedAt returns when the sandbox module suspended sb, or the current time when it gives none.
func (s *Service) suspendedAt(sb sandbox.Sandbox) time.Time {
	if sb.SuspendedAt == nil {
		return s.now()
	}
	return sb.SuspendedAt.UTC()
}
