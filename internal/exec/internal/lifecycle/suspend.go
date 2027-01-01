package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
)

// Suspend implements exec.Sandboxes. A running record is registered suspending first, which a
// caller's unfinished command refuses; a suspending one continues from the signing helper's
// cancellation; a creating one is suspended without finishing its creation.
func (s *Service) Suspend(ctx context.Context, ref exec.SandboxRef) error {
	rec, err := s.resolve(ctx, ref)
	if err != nil {
		return err
	}
	rec, release, err := s.take(ctx, rec.ID)
	if err != nil {
		return err
	}
	defer release()
	switch rec.State {
	case StateDestroyed:
		return exec.ErrSandboxDestroyed
	case StateSuspended:
		return nil
	case StateCreating:
		return s.suspendCreating(ctx, rec)
	case StateRunning:
		err = s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
			return tx.BeginSuspend(rec.ID)
		})
		if err != nil {
			return err
		}
		rec.State = StateSuspending
	}
	at, err := s.park(ctx, rec)
	if err != nil {
		return s.abortSuspend(ctx, rec, err)
	}
	return s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.TransitionSandbox(rec.ID, []RecordState{StateSuspending}, StateSuspended, at)
	})
}

// suspendCreating suspends a creating record without finishing its creation; after a failure the
// record stays creating.
func (s *Service) suspendCreating(ctx context.Context, rec SandboxRecord) error {
	at, err := s.park(ctx, rec)
	if err != nil {
		return err
	}
	return s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.TransitionSandbox(rec.ID, []RecordState{StateCreating}, StateSuspended, at)
	})
}

// park cancels the record's signing helper, waits until it ended and suspends the current backend
// sandbox without Force. It returns when the backend sandbox was suspended: the sandbox module's
// time when it had already suspended it, the current time otherwise. A backend sandbox the sandbox
// module no longer has counts as suspended; the next resume rebuilds it. When running commands
// refuse the suspend, the helper under the record's next key is stopped and recorded and the
// suspend is tried once more.
func (s *Service) park(ctx context.Context, rec SandboxRecord) (time.Time, error) {
	if err := s.cancelSigner(ctx, rec); err != nil {
		return time.Time{}, err
	}
	sb, gone, err := s.current(ctx, "suspend", rec)
	switch {
	case err != nil:
		return time.Time{}, err
	case gone:
		return s.now(), nil
	case sb.State == sandbox.StateSuspended:
		return s.suspendedAt(sb), nil
	}
	err = s.cfg.Sandboxes.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{})
	if errors.Is(err, sandbox.ErrCommandsRunning) {
		stopped, serr := s.stopUnrecordedSigner(ctx, rec)
		if serr != nil {
			return time.Time{}, serr
		}
		if stopped {
			err = s.cfg.Sandboxes.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{})
		}
	}
	if err != nil && !errors.Is(err, sandbox.ErrSandboxNotFound) {
		return time.Time{}, s.backendError(ctx, "suspend", rec.ID, err)
	}
	return s.now(), nil
}

// stopUnrecordedSigner looks up the signing helper started under the record's next key, which a
// crash before SetSigner leaves running without the record naming it. When the sandbox module has
// one, it is cancelled, waited for and recorded, and stopUnrecordedSigner reports true.
func (s *Service) stopUnrecordedSigner(ctx context.Context, rec SandboxRecord) (bool, error) {
	seq := 0
	if rec.SignerCommandID == "" {
		var err error
		if seq, err = s.backendSeq(ctx, rec); err != nil {
			return false, err
		}
	}
	cs, err := s.cfg.Sandboxes.Commands(ctx, rec.BackendID, sandbox.CommandQuery{IdempotencyKey: signerKey(rec.SignerCommandID, seq)})
	if err != nil {
		return false, s.backendError(ctx, "find signer", rec.ID, err)
	}
	if len(cs) == 0 {
		return false, nil
	}
	helper := rec
	helper.SignerCommandID = cs[0].ID
	if err = s.cancelSigner(ctx, helper); err != nil {
		return false, err
	}
	err = s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.SetSigner(rec.ID, cs[0].ID)
	})
	return err == nil, err
}

// abortSuspend ends a suspend that failed with cause after it was registered: the record follows
// the sandbox module when that holds the backend sandbox suspended or no longer has it, and goes
// back to running otherwise, the signing helper being restarted by the next EnsureRunning.
func (s *Service) abortSuspend(ctx context.Context, rec SandboxRecord, cause error) error {
	to, at, err := s.observed(ctx, rec)
	if err != nil {
		to, at = StateRunning, s.now()
	}
	err = s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.TransitionSandbox(rec.ID, []RecordState{StateSuspending}, to, at)
	})
	if err != nil {
		return errors.Join(cause, err)
	}
	return cause
}
