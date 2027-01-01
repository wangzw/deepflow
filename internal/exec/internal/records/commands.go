package records

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// Commands is command.Records over exec's store. Safe for concurrent use.
type Commands struct{ h *gorm.DB }

var _ command.Records = (*Commands)(nil)

// NewCommands returns the command records on the database handle h.
func NewCommands(h *gorm.DB) *Commands { return &Commands{h: h} }

// Sandbox is store.GetSandbox.
func (c *Commands) Sandbox(ctx context.Context, id ids.SandboxID) (command.Sandbox, error) {
	return read(ctx, c.h, func(tx *gorm.DB) (command.Sandbox, error) {
		s, err := store.GetSandbox(ctx, tx, id)
		return commandSandbox(s), err
	})
}

// DedicatedSandbox is store.DedicatedSandbox.
func (c *Commands) DedicatedSandbox(ctx context.Context, project ids.ProjectID) (command.Sandbox, error) {
	return read(ctx, c.h, func(tx *gorm.DB) (command.Sandbox, error) {
		s, err := store.DedicatedSandbox(ctx, tx, project)
		return commandSandbox(s), err
	})
}

// InsertCommand is store.InsertCommand.
func (c *Commands) InsertCommand(ctx context.Context, r command.Record) (command.Record, bool, error) {
	var created bool
	got, err := write(ctx, c.h, func(ctx context.Context, tx *gorm.DB) (command.Record, error) {
		s, isNew, err := store.InsertCommand(ctx, tx, storeCommand(r))
		created = isNew
		return commandRecord(s), err
	})
	return got, created, commandErr(err)
}

// Command is store.GetCommand.
func (c *Commands) Command(ctx context.Context, id ids.CommandID) (command.Record, error) {
	return read(ctx, c.h, func(tx *gorm.DB) (command.Record, error) {
		s, err := store.GetCommand(ctx, tx, id)
		return commandRecord(s), err
	})
}

// ListCommands is store.ListCommands.
func (c *Commands) ListCommands(ctx context.Context, sandbox ids.SandboxID, q exec.CommandQuery) ([]command.Record, error) {
	return read(ctx, c.h, func(tx *gorm.DB) ([]command.Record, error) {
		got, err := store.ListCommands(ctx, tx, sandbox, q)
		return convert(got, commandRecord), err
	})
}

// UpdateCommand is store.UpdateCommand.
func (c *Commands) UpdateCommand(ctx context.Context, id ids.CommandID, from []exec.CommandState, u command.Update) (command.Record, error) {
	got, err := write(ctx, c.h, func(ctx context.Context, tx *gorm.DB) (command.Record, error) {
		s, err := store.UpdateCommand(ctx, tx, id, from, store.CommandUpdate{
			State:            u.State,
			StartedAt:        u.StartedAt,
			FinishedAt:       u.FinishedAt,
			Reason:           u.Reason,
			ExitCode:         u.ExitCode,
			ConfirmedStarted: u.ConfirmedStarted,
			BackendSandboxID: u.BackendSandboxID,
			BackendCommandID: u.BackendCommandID,
		})
		return commandRecord(s), err
	})
	return got, commandErr(err)
}

// DeleteCommand is store.DeleteCommand.
func (c *Commands) DeleteCommand(ctx context.Context, id ids.CommandID) error {
	_, err := write(ctx, c.h, func(ctx context.Context, tx *gorm.DB) (struct{}, error) {
		return struct{}{}, store.DeleteCommand(ctx, tx, id)
	})
	return commandErr(err)
}

// TouchOutput is store.TouchOutput.
func (c *Commands) TouchOutput(ctx context.Context, id ids.CommandID, at time.Time) error {
	_, err := write(ctx, c.h, func(ctx context.Context, tx *gorm.DB) (struct{}, error) {
		return struct{}{}, store.TouchOutput(ctx, tx, id, at)
	})
	return err
}

// Fetches is store.Fetches.
func (c *Commands) Fetches(ctx context.Context, commands []ids.CommandID) (map[ids.CommandID][]command.Fetch, error) {
	return read(ctx, c.h, func(tx *gorm.DB) (map[ids.CommandID][]command.Fetch, error) {
		got, err := store.Fetches(ctx, tx, commands)
		if err != nil {
			return nil, err
		}
		out := make(map[ids.CommandID][]command.Fetch, len(got))
		for id, fetches := range got {
			out[id] = convert(fetches, func(f store.Fetch) command.Fetch {
				return command.Fetch{At: f.At, Names: f.Names, OK: f.OK, Missing: f.Missing}
			})
		}
		return out, nil
	})
}

func commandSandbox(s store.Sandbox) command.Sandbox {
	return command.Sandbox{
		ID:        s.ID,
		Project:   s.Project,
		Kind:      s.Kind,
		State:     command.SandboxState(s.State),
		BackendID: s.BackendID,
	}
}

func storeCommand(r command.Record) store.Command {
	return store.Command{
		ID:               r.ID,
		Key:              r.Key,
		Sandbox:          r.Sandbox,
		Project:          r.Project,
		Origin:           r.Origin,
		Argv:             r.Argv,
		Dir:              r.Dir,
		Env:              r.Env,
		Credentials:      r.Credentials,
		KeepStdin:        r.KeepStdin,
		Timeout:          r.Timeout,
		MainClone:        r.MainClone,
		Queued:           r.Queued,
		State:            r.State,
		CreatedAt:        r.CreatedAt,
		StartedAt:        r.StartedAt,
		FinishedAt:       r.FinishedAt,
		Reason:           r.Reason,
		ExitCode:         r.ExitCode,
		ConfirmedStarted: r.ConfirmedStarted,
		LastOutputAt:     r.LastOutputAt,
		BackendSandboxID: r.BackendSandboxID,
		BackendCommandID: r.BackendCommandID,
	}
}

func commandRecord(c store.Command) command.Record {
	return command.Record{
		ID:               c.ID,
		Key:              c.Key,
		Sandbox:          c.Sandbox,
		Project:          c.Project,
		Origin:           c.Origin,
		Argv:             c.Argv,
		Dir:              c.Dir,
		Env:              c.Env,
		Credentials:      c.Credentials,
		KeepStdin:        c.KeepStdin,
		Timeout:          c.Timeout,
		MainClone:        c.MainClone,
		Queued:           c.Queued,
		State:            c.State,
		CreatedAt:        c.CreatedAt,
		StartedAt:        c.StartedAt,
		FinishedAt:       c.FinishedAt,
		Reason:           c.Reason,
		ExitCode:         c.ExitCode,
		ConfirmedStarted: c.ConfirmedStarted,
		LastOutputAt:     c.LastOutputAt,
		BackendSandboxID: c.BackendSandboxID,
		BackendCommandID: c.BackendCommandID,
	}
}

func commandErr(err error) error {
	var se *store.StateError
	if errors.As(err, &se) {
		return &command.StateError{Record: se.Record, State: se.State}
	}
	return err
}

func convert[T, U any](in []T, fn func(T) U) []U {
	out := make([]U, len(in))
	for i, v := range in {
		out[i] = fn(v)
	}
	return out
}
