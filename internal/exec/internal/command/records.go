package command

import (
	"context"
	"errors"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// SandboxState is the state of a sandbox record.
type SandboxState string

// Sandbox record states.
const (
	SandboxCreating   SandboxState = "creating"
	SandboxRunning    SandboxState = "running"
	SandboxSuspending SandboxState = "suspending"
	SandboxSuspended  SandboxState = "suspended"
	SandboxDestroyed  SandboxState = "destroyed"
)

// Sandbox is the part of a sandbox record the service reads.
type Sandbox struct {
	ID      ids.SandboxID
	Project ids.ProjectID
	Kind    exec.SandboxKind
	State   SandboxState
	// BackendID is the sandbox module's current id, empty until it has one.
	BackendID string
}

// Record is a command record. Order between records is the order of creation, which the store keeps;
// it is not visible here and never follows ID.
type Record struct {
	ID          ids.CommandID
	Key         ids.IdempotencyKey
	Sandbox     ids.SandboxID
	Project     ids.ProjectID
	Origin      exec.OriginID
	Argv        []string
	Dir         string
	Env         map[string]string
	Credentials []string
	KeepStdin   bool
	Timeout     time.Duration
	MainClone   string
	// Queued says the command was queued when it was recorded.
	Queued           bool
	State            exec.CommandState
	CreatedAt        time.Time
	StartedAt        *time.Time
	FinishedAt       *time.Time
	Reason           exec.EndReason
	ExitCode         *int
	ConfirmedStarted bool
	LastOutputAt     *time.Time
	// BackendSandboxID is the sandbox module's sandbox id the start request went to.
	BackendSandboxID string
	// BackendCommandID is empty until the sandbox module returned one.
	BackendCommandID string
}

// Update changes a command record; nil fields stay as they are.
type Update struct {
	State            *exec.CommandState
	StartedAt        *time.Time
	FinishedAt       *time.Time
	Reason           *exec.EndReason
	ExitCode         *int
	ConfirmedStarted *bool
	BackendSandboxID *string
	BackendCommandID *string
}

// Fetch is one record of taking named credentials for a launch; it holds no value.
type Fetch struct {
	At      time.Time
	Names   []string
	OK      bool
	Missing []exec.MissingCredential
}

// ErrStateConflict is matched by a *StateError: a conditional change found the record in another state.
var ErrStateConflict = errors.New("command: record in another state")

// StateError says which record was in which state.
type StateError struct {
	// Record is "sandbox" or "command".
	Record string
	// State is the record's current state text.
	State string
}

func (e *StateError) Error() string {
	return "command: " + e.Record + " record is " + e.State
}

// Is matches ErrStateConflict.
func (e *StateError) Is(target error) bool { return target == ErrStateConflict }

// Records is the port to the command records, one transaction per method. The tenant comes from ctx;
// a context without one fails with an error matching speed's tenant.ErrNoTenantInContext. Each method
// stands for the function of exec's store named in its comment.
type Records interface {
	// Sandbox is store.GetSandbox. It fails with exec.ErrNoSuchSandbox.
	Sandbox(ctx context.Context, id ids.SandboxID) (Sandbox, error)

	// DedicatedSandbox is store.DedicatedSandbox: the project's undestroyed dedicated sandbox. It fails
	// with exec.ErrNoSuchSandbox.
	DedicatedSandbox(ctx context.Context, project ids.ProjectID) (Sandbox, error)

	// InsertCommand is store.InsertCommand: insert or get by Key. The caller sets ID, Key, Sandbox,
	// Origin, the request fields, State (queued or starting), CreatedAt and BackendSandboxID; Project
	// comes from the sandbox. An existing record with equal request fields is returned with false in any
	// state. Errors: exec.ErrIdempotencyConflict; exec.ErrNoSuchSandbox; a *StateError with Record
	// "sandbox" and the sandbox's state when the sandbox is not running; exec.ErrInvalidRequest for any
	// other State.
	InsertCommand(ctx context.Context, r Record) (Record, bool, error)

	// Command is store.GetCommand. It fails with exec.ErrNoSuchCommand.
	Command(ctx context.Context, id ids.CommandID) (Record, error)

	// ListCommands is store.ListCommands: the sandbox's commands in creation order after q.After,
	// filtered by q.State, at most q.Limit (zero is all). It fails with exec.ErrNoSuchCommand when
	// q.After names no command of the sandbox.
	ListCommands(ctx context.Context, sandbox ids.SandboxID, q exec.CommandQuery) ([]Record, error)

	// UpdateCommand is store.UpdateCommand: it applies u only when the current state is in from, else
	// it fails with a *StateError with Record "command". A finished record never changes, and a move to
	// finished needs Reason; both fail with exec.ErrInvalidRequest. It fails with exec.ErrNoSuchCommand
	// and returns the record after the change.
	UpdateCommand(ctx context.Context, id ids.CommandID, from []exec.CommandState, u Update) (Record, error)

	// DeleteCommand is store.DeleteCommand: only a record that is starting, was never queued and has no
	// BackendCommandID, else a *StateError with Record "command". Its key is free afterwards and its
	// fetch records stay. It fails with exec.ErrNoSuchCommand.
	DeleteCommand(ctx context.Context, id ids.CommandID) error

	// TouchOutput is store.TouchOutput: LastOutputAt becomes at only when at is later. It fails with
	// exec.ErrNoSuchCommand.
	TouchOutput(ctx context.Context, id ids.CommandID, at time.Time) error

	// Fetches is store.Fetches: each command's fetch records in order, also for a command whose record
	// was deleted; commands without records are absent from the map.
	Fetches(ctx context.Context, commands []ids.CommandID) (map[ids.CommandID][]Fetch, error)
}
