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

// InsertCommand records c as a new command of its sandbox, or returns the
// record that already holds c.Key with the same request fields and false, in
// any state. The caller sets ID, Key, Sandbox, Origin, the request fields,
// State (queued or starting), CreatedAt and BackendSandboxID; Project and Seq
// are taken from the sandbox and allocated, and the lifecycle fields start
// empty. It returns exec.ErrIdempotencyConflict for the same key with other
// fields, exec.ErrNoSuchSandbox, a *StateError for a sandbox that is not
// running, and exec.ErrInvalidRequest for a state other than queued or
// starting.
func InsertCommand(ctx context.Context, tx *gorm.DB, c Command) (Command, bool, error) {
	h := tx.WithContext(ctx)
	var existing commandRow
	err := h.Take(&existing, "idempotency_key = ?", c.Key).Error
	switch {
	case err == nil:
		got := existing.record()
		if !sameCommandRequest(got, c) {
			return Command{}, false, exec.ErrIdempotencyConflict
		}
		return got, false, nil
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return Command{}, false, fmt.Errorf("read command by key: %w", err)
	}

	if c.State != exec.CommandQueued && c.State != exec.CommandStarting {
		return Command{}, false, fmt.Errorf("%w: a new command is %s", exec.ErrInvalidRequest, c.State)
	}
	sandbox, err := sandboxByID(ctx, tx, c.Sandbox)
	if err != nil {
		return Command{}, false, err
	}
	if sandbox.State != SandboxRunning {
		return Command{}, false, &StateError{Record: "sandbox", State: string(sandbox.State)}
	}

	var last int64
	if err := h.Model(&commandRow{}).Select("COALESCE(MAX(seq), 0)").Scan(&last).Error; err != nil {
		return Command{}, false, fmt.Errorf("allocate command seq: %w", err)
	}
	c.Project = sandbox.ProjectID
	c.Seq = last + 1
	c.Queued = c.State == exec.CommandQueued
	c.StartedAt, c.FinishedAt, c.LastOutputAt, c.ExitCode = nil, nil, nil, nil
	c.Reason, c.ConfirmedStarted, c.BackendCommandID = "", false, ""
	row := newCommandRow(c)
	if err := h.Create(&row).Error; err != nil {
		return Command{}, false, fmt.Errorf("insert command: %w", err)
	}
	return row.record(), true, nil
}

func sameCommandRequest(a, b Command) bool {
	return a.Sandbox == b.Sandbox &&
		a.Origin == b.Origin &&
		slices.Equal(a.Argv, b.Argv) &&
		a.Dir == b.Dir &&
		maps.Equal(a.Env, b.Env) &&
		slices.Equal(a.Credentials, b.Credentials) &&
		a.KeepStdin == b.KeepStdin &&
		a.Timeout == b.Timeout &&
		a.MainClone == b.MainClone
}

// GetCommand returns the command, or exec.ErrNoSuchCommand.
func GetCommand(ctx context.Context, tx *gorm.DB, id ids.CommandID) (Command, error) {
	row, err := commandByID(ctx, tx, id)
	if err != nil {
		return Command{}, err
	}
	return row.record(), nil
}

func commandByID(ctx context.Context, tx *gorm.DB, id ids.CommandID) (commandRow, error) {
	var row commandRow
	if err := tx.WithContext(ctx).Take(&row, "id = ?", id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return commandRow{}, exec.ErrNoSuchCommand
		}
		return commandRow{}, fmt.Errorf("read command: %w", err)
	}
	return row, nil
}

// ListCommands returns the sandbox's commands in creation order after q.After,
// filtered by q.State, at most q.Limit of them (zero is all). It returns
// exec.ErrNoSuchCommand when q.After names no command of the sandbox.
func ListCommands(ctx context.Context, tx *gorm.DB, sandbox ids.SandboxID, q exec.CommandQuery) ([]Command, error) {
	h := tx.WithContext(ctx)
	query := h.Where("sandbox_id = ?", sandbox)
	if q.After != "" {
		var after commandRow
		err := h.Take(&after, "id = ? AND sandbox_id = ?", q.After, sandbox).Error
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, exec.ErrNoSuchCommand
			}
			return nil, fmt.Errorf("read command: %w", err)
		}
		query = query.Where("seq > ?", after.Seq)
	}
	if q.State != "" {
		query = query.Where("state = ?", q.State)
	}
	if q.Limit > 0 {
		query = query.Limit(q.Limit)
	}
	return findCommands(query.Order("seq"))
}

// UnfinishedCommands returns the commands that are not finished in creation
// order. An empty sandbox means every sandbox of the tenant.
func UnfinishedCommands(ctx context.Context, tx *gorm.DB, sandbox ids.SandboxID) ([]Command, error) {
	query := tx.WithContext(ctx).Where("state <> ?", exec.CommandFinished)
	if sandbox != "" {
		query = query.Where("sandbox_id = ?", sandbox)
	}
	return findCommands(query.Order("seq"))
}

func findCommands(query *gorm.DB) ([]Command, error) {
	var rows []commandRow
	if err := query.Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("read commands: %w", err)
	}
	out := make([]Command, len(rows))
	for i, r := range rows {
		out[i] = r.record()
	}
	return out, nil
}

// CommandUpdate holds the changes UpdateCommand applies; nil fields stay as
// they are.
type CommandUpdate struct {
	State                              *exec.CommandState
	StartedAt, FinishedAt              *time.Time
	Reason                             *exec.EndReason
	ExitCode                           *int
	ConfirmedStarted                   *bool
	BackendSandboxID, BackendCommandID *string
}

// UpdateCommand applies u only when the command's state is one of from, and
// returns the command after the change; otherwise it returns a *StateError
// naming the current state and changes nothing. A finished command never
// changes. It returns exec.ErrNoSuchCommand, and exec.ErrInvalidRequest for
// an unknown state or a move to finished without a reason.
func UpdateCommand(ctx context.Context, tx *gorm.DB, id ids.CommandID, from []exec.CommandState, u CommandUpdate) (Command, error) {
	row, err := commandByID(ctx, tx, id)
	if err != nil {
		return Command{}, err
	}
	if u.State != nil {
		switch *u.State {
		case exec.CommandQueued, exec.CommandStarting, exec.CommandRunning:
		case exec.CommandFinished:
			if u.Reason == nil || *u.Reason == "" {
				return Command{}, fmt.Errorf("%w: finished needs a reason", exec.ErrInvalidRequest)
			}
		default:
			return Command{}, fmt.Errorf("%w: unknown command state %q", exec.ErrInvalidRequest, *u.State)
		}
	}
	if row.State == exec.CommandFinished || !slices.Contains(from, row.State) {
		return Command{}, &StateError{Record: "command", State: string(row.State)}
	}

	columns := map[string]any{}
	set := func(column string, value any) { columns[column] = value }
	if u.State != nil {
		set("state", *u.State)
	}
	if u.StartedAt != nil {
		set("started_at", *u.StartedAt)
	}
	if u.FinishedAt != nil {
		set("finished_at", *u.FinishedAt)
	}
	if u.Reason != nil {
		set("reason", *u.Reason)
	}
	if u.ExitCode != nil {
		set("exit_code", *u.ExitCode)
	}
	if u.ConfirmedStarted != nil {
		set("confirmed_started", *u.ConfirmedStarted)
	}
	if u.BackendSandboxID != nil {
		set("backend_sandbox_id", *u.BackendSandboxID)
	}
	if u.BackendCommandID != nil {
		set("backend_command_id", *u.BackendCommandID)
	}
	if len(columns) == 0 {
		return row.record(), nil
	}
	res := tx.WithContext(ctx).Model(&commandRow{}).Where("id = ? AND state = ?", id, row.State).Updates(columns)
	if res.Error != nil {
		return Command{}, fmt.Errorf("update command: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return Command{}, &StateError{Record: "command", State: string(row.State)}
	}
	return GetCommand(ctx, tx, id)
}

// DeleteCommand removes a command that is starting, was not queued and has no
// backend command id, which frees its key. Its credential fetch records stay.
// It returns a *StateError for a command in any other condition and
// exec.ErrNoSuchCommand.
func DeleteCommand(ctx context.Context, tx *gorm.DB, id ids.CommandID) error {
	row, err := commandByID(ctx, tx, id)
	if err != nil {
		return err
	}
	res := tx.WithContext(ctx).
		Where("id = ? AND state = ? AND queued = ? AND backend_command_id = ?", id, exec.CommandStarting, false, "").
		Delete(&commandRow{})
	if res.Error != nil {
		return fmt.Errorf("delete command: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return &StateError{Record: "command", State: string(row.State)}
	}
	return nil
}

// TouchOutput sets the command's LastOutputAt to at when at is later than the
// stored value or there is none. It returns exec.ErrNoSuchCommand.
func TouchOutput(ctx context.Context, tx *gorm.DB, id ids.CommandID, at time.Time) error {
	row, err := commandByID(ctx, tx, id)
	if err != nil {
		return err
	}
	if row.LastOutputAt != nil && !at.After(*row.LastOutputAt) {
		return nil
	}
	query := tx.WithContext(ctx).Model(&commandRow{}).Where("id = ?", id)
	if row.LastOutputAt == nil {
		query = query.Where("last_output_at IS NULL")
	} else {
		query = query.Where("last_output_at = ?", *row.LastOutputAt)
	}
	if err := query.Update("last_output_at", at).Error; err != nil {
		return fmt.Errorf("touch output: %w", err)
	}
	return nil
}
