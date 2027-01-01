package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// Records is exec's sandbox records as this package uses them. The tenant comes from ctx.
type Records interface {
	// Update runs fn in one write transaction of exec's own, committed when fn returns nil and
	// rolled back otherwise. The error fn returns is returned as it is.
	Update(ctx context.Context, fn func(ctx context.Context, tx RecordTx) error) error

	// View runs fn in one read-only transaction.
	View(ctx context.Context, fn func(ctx context.Context, tx RecordTx) error) error
}

// RecordState is the state of a sandbox record.
type RecordState string

// Record states.
const (
	// StateCreating means recorded and not yet created in full; a repeated Create continues it.
	StateCreating RecordState = "creating"
	StateRunning  RecordState = "running"
	// StateSuspending means a suspend is registered and not finished.
	StateSuspending RecordState = "suspending"
	StateSuspended  RecordState = "suspended"
	StateDestroyed  RecordState = "destroyed"
)

// SandboxRecord is one sandbox as exec records it.
type SandboxRecord struct {
	ID      ids.SandboxID
	Key     ids.IdempotencyKey
	Project ids.ProjectID
	Kind    exec.SandboxKind
	// Labels are the caller's labels.
	Labels      map[string]string
	Declaration exec.Declaration
	State       RecordState
	CreatedAt   time.Time
	RunningSince, SuspendedAt,
	DestroyedAt *time.Time
	// BackendID is the current id in the sandbox module; empty until it has the sandbox.
	BackendID string
	// SignerCommandID is the signing helper's command id in the sandbox module.
	SignerCommandID string
}

// BackendRecord is one id the sandbox module gave a sandbox.
type BackendRecord struct {
	Seq       int
	BackendID string
	CreatedAt time.Time
	// RetiredAt is nil for the current id.
	RetiredAt *time.Time
}

// ErrStateConflict means a conditional change found the record in another state.
var ErrStateConflict = errors.New("lifecycle: record in another state")

// StateError names the kind of record and the state a conditional change found.
type StateError struct {
	Record string
	State  string
}

func (e *StateError) Error() string {
	return fmt.Sprintf("lifecycle: %s is %s", e.Record, e.State)
}

// Is reports whether target is ErrStateConflict.
func (e *StateError) Is(target error) bool { return target == ErrStateConflict }

// RecordTx is one records transaction. Not-found and conflict errors are exec's sentinels; a
// conditional change that finds another state returns *StateError.
type RecordTx interface {
	// CreateSandbox inserts s as creating, or returns the sandbox holding s.Key when Project, Kind,
	// Labels and Declaration are equal (nil and empty equal), whatever its state but destroyed. The
	// flag is true for a new record. Errors: exec.ErrIdempotencyConflict, exec.ErrSandboxDestroyed,
	// exec.ErrDedicatedExists.
	CreateSandbox(s SandboxRecord) (SandboxRecord, bool, error)

	// GetSandbox returns exec.ErrNoSuchSandbox for an unknown id.
	GetSandbox(id ids.SandboxID) (SandboxRecord, error)

	// DedicatedSandbox returns the project's undestroyed dedicated sandbox, or exec.ErrNoSuchSandbox.
	DedicatedSandbox(project ids.ProjectID) (SandboxRecord, error)

	// SandboxByBackend returns the sandbox that has or had the id, or exec.ErrNoSuchSandbox.
	SandboxByBackend(backendID string) (SandboxRecord, error)

	// Backends returns the ids of a sandbox, oldest first.
	Backends(id ids.SandboxID) ([]BackendRecord, error)

	// SetBackend makes backendID current, retires the previous one at at and appends a history
	// row; the current id again changes nothing. An empty id is exec.ErrInvalidRequest and a
	// destroyed sandbox gives *StateError.
	SetBackend(id ids.SandboxID, backendID string, at time.Time) error

	// SetSigner records the signing helper's command id; a destroyed sandbox gives *StateError.
	SetSigner(id ids.SandboxID, commandID string) error

	// TransitionSandbox changes the state only when the current one is in from, else *StateError.
	// A target other than running, suspending, suspended or destroyed is exec.ErrInvalidRequest.
	// Into running from creating or suspended it sets RunningSince, into suspended SuspendedAt,
	// into destroyed DestroyedAt. A destroyed sandbox never changes.
	TransitionSandbox(id ids.SandboxID, from []RecordState, to RecordState, at time.Time) error

	// BeginSuspend moves running to suspending when no command of the sandbox is unfinished;
	// otherwise exec.ErrCommandsRunning, or *StateError when the sandbox is not running.
	BeginSuspend(id ids.SandboxID) error

	// EndUnfinishedCommands ends every unfinished command of the sandbox, queued ones included,
	// with exec.EndSandboxDestroyed at at, and returns how many it ended.
	EndUnfinishedCommands(sandbox ids.SandboxID, at time.Time) (int, error)
}
