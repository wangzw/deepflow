package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// CreateSandbox records s as a creating sandbox, or returns the record that
// already holds s.Key with the same content and false. The caller sets ID,
// Key, Project, Kind, Labels, Declaration and CreatedAt; the other fields are
// ignored. It returns exec.ErrIdempotencyConflict for the same key with other
// content, exec.ErrSandboxDestroyed when the key's sandbox is destroyed,
// exec.ErrDedicatedExists when the project has an undestroyed dedicated
// sandbox under another key, and exec.ErrInvalidRequest when another sandbox
// holds s.ID.
func CreateSandbox(ctx context.Context, tx *gorm.DB, s Sandbox) (Sandbox, bool, error) {
	h := tx.WithContext(ctx)
	var existing sandboxRow
	err := h.Take(&existing, "idempotency_key = ?", s.Key).Error
	switch {
	case err == nil:
		got := existing.record()
		if got.State == SandboxDestroyed {
			return Sandbox{}, false, exec.ErrSandboxDestroyed
		}
		if !sameSandboxContent(got, s) {
			return Sandbox{}, false, exec.ErrIdempotencyConflict
		}
		return got, false, nil
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return Sandbox{}, false, fmt.Errorf("read sandbox by key: %w", err)
	}

	if s.Kind == exec.KindDedicated {
		var other sandboxRow
		err := h.Take(&other, "project_id = ? AND kind = ? AND state <> ?", s.Project, exec.KindDedicated, SandboxDestroyed).Error
		switch {
		case err == nil:
			return Sandbox{}, false, exec.ErrDedicatedExists
		case !errors.Is(err, gorm.ErrRecordNotFound):
			return Sandbox{}, false, fmt.Errorf("read dedicated sandbox: %w", err)
		}
	}

	s.State = SandboxCreating
	s.RunningSince, s.SuspendedAt, s.DestroyedAt = nil, nil, nil
	s.BackendID, s.Plan, s.SignerCommandID = "", nil, ""
	row := newSandboxRow(s)
	if err := h.Create(&row).Error; err != nil {
		// The key and dedicated checks above ran in this write transaction, so
		// only the id can collide here.
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return Sandbox{}, false, fmt.Errorf("%w: sandbox id %s is taken: %w", exec.ErrInvalidRequest, s.ID, err)
		}
		return Sandbox{}, false, fmt.Errorf("insert sandbox: %w", err)
	}
	return row.record(), true, nil
}

func sameSandboxContent(a, b Sandbox) bool {
	return a.Project == b.Project &&
		a.Kind == b.Kind &&
		maps.Equal(a.Labels, b.Labels) &&
		a.Declaration.Image == b.Declaration.Image &&
		slices.Equal(a.Declaration.Mounts, b.Declaration.Mounts) &&
		maps.Equal(a.Declaration.Env, b.Declaration.Env)
}

// GetSandbox returns the sandbox, or exec.ErrNoSuchSandbox.
func GetSandbox(ctx context.Context, tx *gorm.DB, id ids.SandboxID) (Sandbox, error) {
	row, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return Sandbox{}, err
	}
	return row.record(), nil
}

func sandboxByID(ctx context.Context, tx *gorm.DB, id ids.SandboxID) (sandboxRow, error) {
	var row sandboxRow
	if err := tx.WithContext(ctx).Take(&row, "id = ?", id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return sandboxRow{}, exec.ErrNoSuchSandbox
		}
		return sandboxRow{}, fmt.Errorf("read sandbox: %w", err)
	}
	return row, nil
}

// DedicatedSandbox returns the project's undestroyed dedicated sandbox, or
// exec.ErrNoSuchSandbox.
func DedicatedSandbox(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (Sandbox, error) {
	var row sandboxRow
	err := tx.WithContext(ctx).Take(&row, "project_id = ? AND kind = ? AND state <> ?", project, exec.KindDedicated, SandboxDestroyed).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Sandbox{}, exec.ErrNoSuchSandbox
		}
		return Sandbox{}, fmt.Errorf("read dedicated sandbox: %w", err)
	}
	return row.record(), nil
}

// SandboxByBackend returns the sandbox that has or had the backend id, or
// exec.ErrNoSuchSandbox.
func SandboxByBackend(ctx context.Context, tx *gorm.DB, backendID string) (Sandbox, error) {
	var b backendRow
	err := tx.WithContext(ctx).Order("created_at DESC, seq DESC").Take(&b, "backend_id = ?", backendID).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Sandbox{}, exec.ErrNoSuchSandbox
		}
		return Sandbox{}, fmt.Errorf("read backend id: %w", err)
	}
	return GetSandbox(ctx, tx, b.SandboxID)
}

// Backends returns every id the sandbox module gave the sandbox, oldest first,
// or exec.ErrNoSuchSandbox.
func Backends(ctx context.Context, tx *gorm.DB, id ids.SandboxID) ([]Backend, error) {
	if _, err := sandboxByID(ctx, tx, id); err != nil {
		return nil, err
	}
	var rows []backendRow
	if err := tx.WithContext(ctx).Order("seq").Find(&rows, "sandbox_id = ?", id).Error; err != nil {
		return nil, fmt.Errorf("read backend ids: %w", err)
	}
	out := make([]Backend, len(rows))
	for i, r := range rows {
		out[i] = r.record()
	}
	return out, nil
}

// SetBackend makes backendID the sandbox's current id. The previous current id
// is retired at at, and the new one is appended to the history created at at.
// The current id again changes nothing. It returns exec.ErrNoSuchSandbox,
// exec.ErrInvalidRequest for an empty id, and *StateError for a destroyed
// sandbox.
func SetBackend(ctx context.Context, tx *gorm.DB, id ids.SandboxID, backendID string, at time.Time) error {
	if backendID == "" {
		return fmt.Errorf("%w: empty backend id", exec.ErrInvalidRequest)
	}
	row, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return err
	}
	if row.State == SandboxDestroyed {
		return &StateError{Record: "sandbox", State: string(row.State)}
	}
	if row.BackendID == backendID {
		return nil
	}
	h := tx.WithContext(ctx)
	var last backendRow
	next := 1
	err = h.Order("seq DESC").Take(&last, "sandbox_id = ?", id).Error
	switch {
	case err == nil:
		next = last.Seq + 1
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return fmt.Errorf("read backend ids: %w", err)
	}
	err = h.Model(&backendRow{}).Where("sandbox_id = ? AND retired_at IS NULL", id).Update("retired_at", at).Error
	if err != nil {
		return fmt.Errorf("retire backend id: %w", err)
	}
	b := newBackendRow(id, Backend{Seq: next, BackendID: backendID, CreatedAt: at})
	if err := h.Create(&b).Error; err != nil {
		return fmt.Errorf("insert backend id: %w", err)
	}
	if err := h.Model(&sandboxRow{}).Where("id = ?", id).Update("backend_id", backendID).Error; err != nil {
		return fmt.Errorf("set backend id: %w", err)
	}
	return nil
}

// SetPlan stores the last applied delivery plan. It returns
// exec.ErrNoSuchSandbox, or *StateError for a destroyed sandbox.
func SetPlan(ctx context.Context, tx *gorm.DB, id ids.SandboxID, plan []byte) error {
	return updateLiveSandbox(ctx, tx, id, map[string]any{"plan": plan})
}

// SetSigner stores the signing helper's command id in the sandbox module. It
// returns exec.ErrNoSuchSandbox, or *StateError for a destroyed sandbox.
func SetSigner(ctx context.Context, tx *gorm.DB, id ids.SandboxID, commandID string) error {
	return updateLiveSandbox(ctx, tx, id, map[string]any{"signer_command_id": commandID})
}

func updateLiveSandbox(ctx context.Context, tx *gorm.DB, id ids.SandboxID, columns map[string]any) error {
	res := tx.WithContext(ctx).Model(&sandboxRow{}).Where("id = ? AND state <> ?", id, SandboxDestroyed).Updates(columns)
	if res.Error != nil {
		return fmt.Errorf("update sandbox: %w", res.Error)
	}
	if res.RowsAffected > 0 {
		return nil
	}
	row, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return err
	}
	return &StateError{Record: "sandbox", State: string(row.State)}
}

// TransitionSandbox moves the sandbox to state to, only when its state is one
// of from; otherwise it returns a *StateError naming the current state and
// changes nothing. A destroyed sandbox never changes. Moving into running
// from creating or suspended sets RunningSince to at, and from suspending
// keeps it; into suspended sets SuspendedAt; into destroyed sets DestroyedAt.
// It returns exec.ErrInvalidRequest for a move into creating or into a value
// that is not a SandboxState, and exec.ErrNoSuchSandbox for an unknown
// sandbox.
func TransitionSandbox(ctx context.Context, tx *gorm.DB, id ids.SandboxID, from []SandboxState, to SandboxState, at time.Time) error {
	switch to {
	case SandboxRunning, SandboxSuspending, SandboxSuspended, SandboxDestroyed:
	default:
		return fmt.Errorf("%w: a sandbox cannot move into %q", exec.ErrInvalidRequest, to)
	}
	row, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return err
	}
	if row.State == SandboxDestroyed || !slices.Contains(from, row.State) {
		return &StateError{Record: "sandbox", State: string(row.State)}
	}
	columns := map[string]any{"state": to}
	switch to {
	case SandboxRunning:
		if row.State != SandboxSuspending {
			columns["running_since"] = at
		}
	case SandboxSuspended:
		columns["suspended_at"] = at
	case SandboxDestroyed:
		columns["destroyed_at"] = at
	}
	res := tx.WithContext(ctx).Model(&sandboxRow{}).Where("id = ? AND state = ?", id, row.State).Updates(columns)
	if res.Error != nil {
		return fmt.Errorf("transition sandbox: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return &StateError{Record: "sandbox", State: string(row.State)}
	}
	return nil
}
