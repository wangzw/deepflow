package lifecycle

import (
	"context"
	"errors"
	"log/slog"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// Create implements exec.Sandboxes. An error that comes after the sandbox is recorded comes with its
// id; exec.ErrSandboxDestroyed never does.
func (s *Service) Create(ctx context.Context, r exec.CreateRequest) (ids.SandboxID, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	if err := requireTenant(ctx); err != nil {
		return "", err
	}
	if r.Project != "" {
		if _, err := s.cfg.External.Project(ctx, r.Project); err != nil {
			return "", err
		}
	}
	rec := SandboxRecord{
		ID:          ids.New[ids.SandboxID](),
		Key:         r.Key,
		Project:     r.Project,
		Kind:        r.Kind,
		Labels:      r.Labels,
		Declaration: r.Declaration,
		CreatedAt:   s.now(),
	}
	err := s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) (err error) {
		rec, _, err = tx.CreateSandbox(rec)
		return err
	})
	if err != nil {
		return "", err
	}
	id := rec.ID
	rec, release, err := s.take(ctx, id)
	if err != nil {
		return id, err
	}
	defer release()
	switch rec.State {
	case StateRunning:
		return id, nil
	case StateDestroyed:
		return "", exec.ErrSandboxDestroyed
	case StateSuspending:
		if err = s.settle(ctx, rec); err != nil {
			return id, err
		}
		if rec, err = s.resolve(ctx, exec.ByID(id)); err != nil || rec.State == StateRunning {
			return id, err
		}
	}
	return id, s.resume(ctx, rec)
}

// build continues the creation of a creating record, in its backend sandbox while the sandbox module
// has it and in the next one otherwise.
func (s *Service) build(ctx context.Context, rec SandboxRecord) error {
	sb, gone, err := s.current(ctx, "create", rec)
	if err != nil {
		return err
	}
	if gone {
		return s.createNew(ctx, rec, StateCreating)
	}
	if sb.State == sandbox.StateSuspended {
		if err := s.cfg.Sandboxes.Resume(ctx, rec.BackendID); err != nil {
			return s.backendError(ctx, "resume", rec.ID, err)
		}
	}
	return s.finish(ctx, rec.ID, rec.BackendID, port.DeliverCreated, StateCreating)
}

// createNew puts the record in its next backend sandbox and prepares that as a created one; the
// record is in state was until it runs.
func (s *Service) createNew(ctx context.Context, rec SandboxRecord, was RecordState) error {
	backendID, err := s.newBackend(ctx, rec)
	if err != nil {
		return err
	}
	return s.finish(ctx, rec.ID, backendID, port.DeliverCreated, was)
}

// newBackend creates the record's next backend sandbox and makes it current; the delivery plan of
// the one it replaces is withdrawn.
func (s *Service) newBackend(ctx context.Context, rec SandboxRecord) (string, error) {
	if err := s.cfg.Paths.CheckMounts(ctx, rec.Declaration.Mounts); err != nil {
		return "", err
	}
	prepared, err := s.cfg.Delivery.Prepare(ctx, rec.ID)
	if err != nil {
		return "", deliveryError(err)
	}
	seq, err := s.nextSeq(ctx, rec.ID)
	if err != nil {
		return "", err
	}
	d, err := s.declaration(rec, seq, prepared)
	if err != nil {
		return "", err
	}
	sb, err := s.createBackend(ctx, rec.ID, d)
	if err != nil {
		return "", err
	}
	at := s.now()
	err = s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.SetBackend(rec.ID, sb.ID, at)
	})
	if err != nil {
		return "", err
	}
	if rec.BackendID != "" && rec.BackendID != sb.ID {
		s.forget(ctx, rec.ID, rec.BackendID)
	}
	return sb.ID, nil
}

// nextSeq returns the number of the sandbox's next backend sandbox.
func (s *Service) nextSeq(ctx context.Context, id ids.SandboxID) (int, error) {
	next := 1
	err := s.cfg.Records.View(ctx, func(_ context.Context, tx RecordTx) error {
		bs, err := tx.Backends(id)
		for _, b := range bs {
			next = max(next, b.Seq+1)
		}
		return err
	})
	return next, err
}

// createBackend creates the backend sandbox d declares. When the sandbox module holds d's key under
// another declaration, that backend sandbox of the record is destroyed and created again.
func (s *Service) createBackend(ctx context.Context, id ids.SandboxID, d sandbox.Declaration) (sandbox.Sandbox, error) {
	sb, err := s.cfg.Sandboxes.Create(ctx, d)
	if errors.Is(err, sandbox.ErrIdempotencyConflict) {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelInfo, "backend sandbox declared differently; creating it again",
			slog.String("sandbox", string(id)), slog.String("key", d.IdempotencyKey))
		if err = s.destroyKeyHolder(ctx, id, d.IdempotencyKey); err != nil {
			return sandbox.Sandbox{}, err
		}
		sb, err = s.cfg.Sandboxes.Create(ctx, d)
	}
	if err != nil {
		return sandbox.Sandbox{}, s.backendError(ctx, "create", id, err)
	}
	return sb, nil
}

// destroyKeyHolder destroys the backend sandbox labelled as the sandbox's that holds key, if any.
func (s *Service) destroyKeyHolder(ctx context.Context, id ids.SandboxID, key string) error {
	q := sandbox.ListQuery{Labels: map[string]string{labelSandbox: string(id)}}
	for {
		page, err := s.cfg.Sandboxes.List(ctx, q)
		if err != nil {
			return s.backendError(ctx, "list", id, err)
		}
		if len(page) == 0 {
			return nil
		}
		for _, sb := range page {
			if sb.IdempotencyKey != key {
				continue
			}
			if err := s.cfg.Sandboxes.Destroy(ctx, sb.ID); err != nil {
				return s.backendError(ctx, "destroy", id, err)
			}
			return nil
		}
		q.After = page[len(page)-1].ID
	}
}

// finish prepares a backend sandbox that runs in the sandbox module: the bundled programs, delivery
// as kind and the signing helper; then the record goes from was to running.
func (s *Service) finish(ctx context.Context, id ids.SandboxID, backendID string, kind port.DeliverKind, was RecordState) error {
	if err := s.cfg.Tools.Prepare(ctx, backendID); err != nil {
		return &exec.PrepareError{Step: exec.StepTools, Err: err}
	}
	signer, err := s.cfg.Delivery.Deliver(ctx, id, backendID, kind)
	if err != nil {
		return deliveryError(err)
	}
	s.startSigner(ctx, id, signer.Argv)
	at := s.now()
	return s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
		return tx.TransitionSandbox(id, []RecordState{was}, StateRunning, at)
	})
}

// deliveryError returns an error of the delivery port wrapping exec.ErrBackendUnavailable as it is
// and any other as *exec.PrepareError with exec.StepDelivery.
func deliveryError(err error) error {
	if errors.Is(err, exec.ErrBackendUnavailable) {
		return err
	}
	return &exec.PrepareError{Step: exec.StepDelivery, Err: err}
}

// forget withdraws the delivery plan of a backend sandbox the sandbox no longer uses. A failure is
// logged and not returned.
func (s *Service) forget(ctx context.Context, id ids.SandboxID, backendID string) {
	if err := s.cfg.Delivery.Forget(ctx, backendID); err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "delivery plan not withdrawn",
			slog.String("sandbox", string(id)), slog.String("backend", backendID), slog.String("cause", errorClass(err)))
	}
}
