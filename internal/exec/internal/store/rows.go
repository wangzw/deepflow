package store

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// SandboxState is the state of a sandbox record: exec's three sandbox states
// and two transitional ones that callers of exec never see.
type SandboxState string

// Sandbox record states. Running, suspended and destroyed are the texts of
// exec's states of the same names.
const (
	SandboxRunning   = SandboxState(exec.SandboxRunning)
	SandboxSuspended = SandboxState(exec.SandboxSuspended)
	SandboxDestroyed = SandboxState(exec.SandboxDestroyed)

	// SandboxCreating is a recorded sandbox whose creation has not finished; a
	// repeated create continues it.
	SandboxCreating SandboxState = "creating"
	// SandboxSuspending is a running sandbox whose suspend is registered and
	// not finished.
	SandboxSuspending SandboxState = "suspending"
)

// Sandbox is a sandbox record.
type Sandbox struct {
	ID  ids.SandboxID
	Key ids.IdempotencyKey
	// Project is empty for a service-level sandbox.
	Project      ids.ProjectID
	Kind         exec.SandboxKind
	Labels       map[string]string
	Declaration  exec.Declaration
	State        SandboxState
	CreatedAt    time.Time
	RunningSince *time.Time
	SuspendedAt  *time.Time
	DestroyedAt  *time.Time
	// BackendID is the sandbox module's current id of the sandbox, empty until
	// the sandbox module has it.
	BackendID string
	// Plan is the last applied delivery plan, opaque to the store; it holds no
	// credential value.
	Plan []byte
	// SignerCommandID is the signing helper's command id in the sandbox module.
	SignerCommandID string
}

// Backend is one id the sandbox module gave a sandbox.
type Backend struct {
	// Seq orders a sandbox's ids, oldest first.
	Seq       int
	BackendID string
	CreatedAt time.Time
	// RetiredAt is nil for the current id.
	RetiredAt *time.Time
}

// Command is a command record.
type Command struct {
	ID ids.CommandID
	// Seq is the creation order within the tenant; the ID's order is only as
	// fine as a millisecond.
	Seq     int64
	Key     ids.IdempotencyKey
	Sandbox ids.SandboxID
	// Project is the sandbox's project.
	Project ids.ProjectID
	Origin  exec.OriginID
	Argv    []string
	Dir     string
	// Env holds no credential value.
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
	// BackendSandboxID is the sandbox module's sandbox id the start request
	// went to.
	BackendSandboxID string
	// BackendCommandID is empty until the sandbox module returned one.
	BackendCommandID string
}

// Fetch is the record of one taking of named credentials for a launch of a
// command, taken or not. It holds no credential value.
type Fetch struct {
	Command ids.CommandID
	// Seq orders a command's records.
	Seq int
	// Project is the project of the command's sandbox, empty for a
	// service-level sandbox.
	Project ids.ProjectID
	Origin  exec.OriginID
	At      time.Time
	Names   []string
	OK      bool
	// Missing is empty when OK is true.
	Missing []exec.MissingCredential
}

// The row types are the GORM models of the tables. A CreatedAt field turns off
// GORM's creation time, which would read the clock for a zero value.

type sandboxRow struct {
	tenant.Model
	ID              ids.SandboxID `gorm:"primaryKey"`
	IdempotencyKey  ids.IdempotencyKey
	ProjectID       ids.ProjectID
	Kind            exec.SandboxKind
	Labels          map[string]string `gorm:"serializer:json"`
	Declaration     declarationJSON   `gorm:"serializer:json"`
	State           SandboxState
	CreatedAt       time.Time `gorm:"autoCreateTime:false"`
	RunningSince    *time.Time
	SuspendedAt     *time.Time
	DestroyedAt     *time.Time
	BackendID       string
	Plan            []byte
	SignerCommandID string
}

func (sandboxRow) TableName() string { return "exec_sandboxes" }

type declarationJSON struct {
	Image  string            `json:"image"`
	Mounts []mountJSON       `json:"mounts"`
	Env    map[string]string `json:"env"`
}

type mountJSON struct {
	HostPath string `json:"host_path"`
	ReadOnly bool   `json:"read_only"`
}

type backendRow struct {
	tenant.Model
	SandboxID ids.SandboxID `gorm:"primaryKey"`
	Seq       int           `gorm:"primaryKey"`
	BackendID string
	CreatedAt time.Time `gorm:"autoCreateTime:false"`
	RetiredAt *time.Time
}

func (backendRow) TableName() string { return "exec_sandbox_backends" }

type commandRow struct {
	tenant.Model
	ID               ids.CommandID `gorm:"primaryKey"`
	Seq              int64
	IdempotencyKey   ids.IdempotencyKey
	SandboxID        ids.SandboxID
	ProjectID        ids.ProjectID
	OriginID         exec.OriginID
	Argv             []string `gorm:"serializer:json"`
	Dir              string
	Env              map[string]string `gorm:"serializer:json"`
	CredentialNames  []string          `gorm:"serializer:json"`
	KeepStdin        bool
	Timeout          time.Duration
	MainClone        string
	Queued           bool
	State            exec.CommandState
	CreatedAt        time.Time `gorm:"autoCreateTime:false"`
	StartedAt        *time.Time
	FinishedAt       *time.Time
	Reason           exec.EndReason
	ExitCode         *int
	ConfirmedStarted bool
	LastOutputAt     *time.Time
	BackendSandboxID string
	BackendCommandID string
}

func (commandRow) TableName() string { return "exec_commands" }

type fetchRow struct {
	tenant.Model
	CommandID ids.CommandID `gorm:"primaryKey"`
	Seq       int           `gorm:"primaryKey"`
	ProjectID ids.ProjectID
	OriginID  exec.OriginID
	At        time.Time
	Names     []string `gorm:"serializer:json"`
	OK        bool
	Missing   []missingJSON `gorm:"serializer:json"`
}

func (fetchRow) TableName() string { return "exec_credential_fetches" }

type missingJSON struct {
	Name   string             `json:"name"`
	Reason exec.MissingReason `json:"reason"`
}

func newSandboxRow(s Sandbox) sandboxRow {
	return sandboxRow{
		ID:             s.ID,
		IdempotencyKey: s.Key,
		ProjectID:      s.Project,
		Kind:           s.Kind,
		Labels:         s.Labels,
		Declaration: declarationJSON{
			Image:  s.Declaration.Image,
			Mounts: convertSlice(s.Declaration.Mounts, func(m exec.Mount) mountJSON { return mountJSON(m) }),
			Env:    s.Declaration.Env,
		},
		State:           s.State,
		CreatedAt:       s.CreatedAt,
		RunningSince:    s.RunningSince,
		SuspendedAt:     s.SuspendedAt,
		DestroyedAt:     s.DestroyedAt,
		BackendID:       s.BackendID,
		Plan:            s.Plan,
		SignerCommandID: s.SignerCommandID,
	}
}

func (r sandboxRow) record() Sandbox {
	return Sandbox{
		ID:      r.ID,
		Key:     r.IdempotencyKey,
		Project: r.ProjectID,
		Kind:    r.Kind,
		Labels:  r.Labels,
		Declaration: exec.Declaration{
			Image:  r.Declaration.Image,
			Mounts: convertSlice(r.Declaration.Mounts, func(m mountJSON) exec.Mount { return exec.Mount(m) }),
			Env:    r.Declaration.Env,
		},
		State:           r.State,
		CreatedAt:       r.CreatedAt,
		RunningSince:    r.RunningSince,
		SuspendedAt:     r.SuspendedAt,
		DestroyedAt:     r.DestroyedAt,
		BackendID:       r.BackendID,
		Plan:            r.Plan,
		SignerCommandID: r.SignerCommandID,
	}
}

func newBackendRow(sandbox ids.SandboxID, b Backend) backendRow {
	return backendRow{
		SandboxID: sandbox,
		Seq:       b.Seq,
		BackendID: b.BackendID,
		CreatedAt: b.CreatedAt,
		RetiredAt: b.RetiredAt,
	}
}

func (r backendRow) record() Backend {
	return Backend{Seq: r.Seq, BackendID: r.BackendID, CreatedAt: r.CreatedAt, RetiredAt: r.RetiredAt}
}

func newCommandRow(c Command) commandRow {
	return commandRow{
		ID:               c.ID,
		Seq:              c.Seq,
		IdempotencyKey:   c.Key,
		SandboxID:        c.Sandbox,
		ProjectID:        c.Project,
		OriginID:         c.Origin,
		Argv:             c.Argv,
		Dir:              c.Dir,
		Env:              c.Env,
		CredentialNames:  c.Credentials,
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

func (r commandRow) record() Command {
	return Command{
		ID:               r.ID,
		Seq:              r.Seq,
		Key:              r.IdempotencyKey,
		Sandbox:          r.SandboxID,
		Project:          r.ProjectID,
		Origin:           r.OriginID,
		Argv:             r.Argv,
		Dir:              r.Dir,
		Env:              r.Env,
		Credentials:      r.CredentialNames,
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

func newFetchRow(f Fetch) fetchRow {
	return fetchRow{
		CommandID: f.Command,
		Seq:       f.Seq,
		ProjectID: f.Project,
		OriginID:  f.Origin,
		At:        f.At,
		Names:     f.Names,
		OK:        f.OK,
		Missing:   convertSlice(f.Missing, func(m exec.MissingCredential) missingJSON { return missingJSON(m) }),
	}
}

func (r fetchRow) record() Fetch {
	return Fetch{
		Command: r.CommandID,
		Seq:     r.Seq,
		Project: r.ProjectID,
		Origin:  r.OriginID,
		At:      r.At,
		Names:   r.Names,
		OK:      r.OK,
		Missing: convertSlice(r.Missing, func(m missingJSON) exec.MissingCredential { return exec.MissingCredential(m) }),
	}
}

func convertSlice[T, U any](in []T, convert func(T) U) []U {
	if in == nil {
		return nil
	}
	out := make([]U, len(in))
	for i, v := range in {
		out[i] = convert(v)
	}
	return out
}
