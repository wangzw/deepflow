package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// BeginSuspend registers a suspend of a running sandbox by moving it to
// suspending, only when none of its commands is unfinished. It returns
// exec.ErrCommandsRunning when one is, a *StateError naming the current state
// for a sandbox that is not running, and exec.ErrNoSuchSandbox. Together with
// InsertCommand, which refuses a sandbox that is not running, the first of a
// suspend and a new command registered in the sandbox wins.
func BeginSuspend(ctx context.Context, tx *gorm.DB, id ids.SandboxID) error {
	row, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return err
	}
	if row.State != SandboxRunning {
		return &StateError{Record: "sandbox", State: string(row.State)}
	}
	h := tx.WithContext(ctx)
	var unfinished int64
	err = h.Model(&commandRow{}).Where("sandbox_id = ? AND state <> ?", id, exec.CommandFinished).Count(&unfinished).Error
	if err != nil {
		return fmt.Errorf("count unfinished commands: %w", err)
	}
	if unfinished > 0 {
		return exec.ErrCommandsRunning
	}
	res := h.Model(&sandboxRow{}).Where("id = ? AND state = ?", id, SandboxRunning).Update("state", SandboxSuspending)
	if res.Error != nil {
		return fmt.Errorf("begin suspend: %w", res.Error)
	}
	if res.RowsAffected > 0 {
		return nil
	}
	current, err := sandboxByID(ctx, tx, id)
	if err != nil {
		return err
	}
	return &StateError{Record: "sandbox", State: string(current.State)}
}
