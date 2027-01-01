package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
)

// List implements exec.Sandboxes. The backend is probed first, because the sandbox module lists
// what it stored even when the backend cannot be reached. Each backend sandbox is matched to the
// record that has or had it, else to the record its exec label names, else to no record.
func (s *Service) List(ctx context.Context, q exec.ListQuery) ([]exec.ListedSandbox, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	if err := s.cfg.Pinger.Ping(ctx); err != nil {
		return nil, s.backendError(ctx, "list", "", err)
	}
	bq := sandbox.ListQuery{Labels: queryLabels(q.Labels, q.Project)}
	var sbs []sandbox.Sandbox
	for {
		page, err := s.cfg.Sandboxes.List(ctx, bq)
		if err != nil {
			return nil, s.backendError(ctx, "list", "", err)
		}
		if len(page) == 0 {
			break
		}
		sbs = append(sbs, page...)
		bq.After = page[len(page)-1].ID
	}
	out := make([]exec.ListedSandbox, 0, len(sbs))
	err := s.cfg.Records.View(ctx, func(_ context.Context, tx RecordTx) error {
		for _, sb := range sbs {
			rec, found, err := recordOf(tx, sb)
			if err != nil {
				return err
			}
			out = append(out, listed(sb, rec, found))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// recordOf returns the record of the backend sandbox: the one that has or had it, else the one
// exec's label names.
func recordOf(tx RecordTx, sb sandbox.Sandbox) (SandboxRecord, bool, error) {
	rec, err := tx.SandboxByBackend(sb.ID)
	if err == nil || !errors.Is(err, exec.ErrNoSuchSandbox) {
		return rec, err == nil, err
	}
	id := readLabels(sb.Labels).Sandbox
	if id == "" {
		return SandboxRecord{}, false, nil
	}
	rec, err = tx.GetSandbox(id)
	if errors.Is(err, exec.ErrNoSuchSandbox) {
		return SandboxRecord{}, false, nil
	}
	return rec, err == nil, err
}

// listed describes the backend sandbox with what its record says; the times of a backend sandbox
// without a record are the sandbox module's.
func listed(sb sandbox.Sandbox, rec SandboxRecord, found bool) exec.ListedSandbox {
	l := exec.ListedSandbox{
		Record:    exec.RecordNone,
		BackendID: sb.ID,
		Labels:    readLabels(sb.Labels).Labels,
		State:     exec.SandboxRunning,
		CreatedAt: sb.CreatedAt.UTC(),
	}
	suspended := sb.State == sandbox.StateSuspended
	if suspended {
		l.State = exec.SandboxSuspended
	}
	if !found {
		if suspended {
			l.SuspendedAt = utc(sb.SuspendedAt)
		} else {
			l.RunningSince = utc(&sb.CreatedAt)
		}
		return l
	}
	l.Record = exec.RecordValid
	if rec.State == StateDestroyed {
		l.Record = exec.RecordDestroyed
	}
	l.ID, l.Project, l.Kind = rec.ID, rec.Project, rec.Kind
	l.CreatedAt = rec.CreatedAt
	l.RunningSince, l.SuspendedAt, l.DestroyedAt = utc(rec.RunningSince), utc(rec.SuspendedAt), utc(rec.DestroyedAt)
	switch rec.State {
	case StateCreating, StateRunning, StateSuspending:
		if suspended {
			l.SuspendedAt = utc(sb.SuspendedAt)
		}
	}
	return l
}

// utc returns a copy of t in UTC, or nil.
func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
