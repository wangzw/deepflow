// Package port holds the interfaces between exec's own units.
package port

import (
	"context"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// Paths checks host paths before a sandbox is created.
type Paths interface {
	// CheckMounts walks each host path level by level without following
	// symbolic links. It returns nil, or *exec.MountRejectedError naming the
	// first mount whose path lies outside every mount source, has a
	// symbolic-link component or does not exist.
	CheckMounts(ctx context.Context, mounts []exec.Mount) error
}

// Prepared is the outcome of Delivery.Prepare.
type Prepared struct {
	// Calls is true when the backend sandbox must declare outward calls.
	Calls bool
}

// DeliverKind says why Delivery.Deliver runs.
type DeliverKind string

const (
	// DeliverCreated is a new backend sandbox, a rebuild included: the plan is applied.
	DeliverCreated DeliverKind = "created"
	// DeliverResumed is a resumed sandbox: the plan is rebuilt, applied when it changed, then synced.
	DeliverResumed DeliverKind = "resumed"
)

// SignerCommand is the signing helper to start.
type SignerCommand struct {
	// Argv is empty when no SSH agent is declared.
	Argv []string
}

// Launch describes one command launch for Delivery.LaunchEnv.
type Launch struct {
	Sandbox   ids.SandboxID
	BackendID string
	Command   ids.CommandID
	Origin    exec.OriginID
	Names     []string
}

// Delivery puts credentials and helper files into sandboxes.
type Delivery interface {
	// Prepare builds the sandbox's delivery plan at this moment and validates
	// it with the credential module. It records nothing in the backend.
	Prepare(ctx context.Context, sandbox ids.SandboxID) (Prepared, error)

	// Deliver waits until files and helpers are delivered and records the
	// applied plan (names, aliases, credential ids, never values). An error
	// wrapping exec.ErrBackendUnavailable means the backend cannot be
	// reached; any other error means delivery did not complete, which the
	// caller reports as *exec.PrepareError{Step: exec.StepDelivery}.
	Deliver(ctx context.Context, sandbox ids.SandboxID, backendID string, kind DeliverKind) (SignerCommand, error)

	// Forget withdraws the plan of a backend sandbox that no longer exists
	// (after destroy, or the old one after a rebuild).
	Forget(ctx context.Context, backendID string) error

	// LaunchEnv runs for one launch, serialised per sandbox with Deliver. It
	// checks the named credentials again, applies the plan when its named
	// items differ, takes the environment from the credential module, writes
	// the telemetry record when names were given, and returns the variables
	// for the launch request: the items without credentials plus the named
	// ones only. A named credential that cannot be given returns
	// *exec.NotStartedError{Reason: exec.NotStartedCredentials} after the
	// record is written; a record that cannot be written returns another
	// error and nothing is launched.
	LaunchEnv(ctx context.Context, l Launch) (map[string]string, error)

	// Variables returns the variable names and prefixes delivery puts into commands.
	Variables() (names, prefixes []string)
}

// Tools prepares the bundled programs in a sandbox.
type Tools interface {
	// Declare adds to a backend declaration what the bundled programs need
	// beyond the program mount and PATH: the root-time preparation the
	// backend offers and the CA variable.
	Declare(d *sandbox.Declaration) error

	// Prepare runs after every create, rebuild and resume, before delivery,
	// for preparation the backend does not do itself. It returns nil when
	// there is none. The caller reports an error as
	// *exec.PrepareError{Step: exec.StepTools}.
	Prepare(ctx context.Context, backendID string) error

	// Env returns the variables added to every command at launch; it may be empty.
	Env() map[string]string

	// Variables returns the names Declare and Env set.
	Variables() []string
}

// Signer runs the sandbox's signing helper.
type Signer interface {
	// EnsureRunning starts the sandbox's signing helper when it is delivered
	// and not running. The error is for the log only; the caller's command
	// starts regardless.
	EnsureRunning(ctx context.Context, sandbox ids.SandboxID) error
}

// Lifecycle brings a sandbox's record in line with the sandbox module.
type Lifecycle interface {
	// Observe asks the sandbox module for the state of the sandbox's current
	// backend sandbox and brings the record in line: a running record whose
	// backend sandbox is suspended becomes suspended at the sandbox module's
	// suspension time; a running or suspending record whose backend sandbox
	// the sandbox module no longer has becomes suspended at the current time;
	// a suspending record becomes suspended or running as its backend sandbox
	// is. Records in other states are left alone. It runs in turn with the
	// sandbox's other lifecycle operations. Errors: exec.ErrNoSuchSandbox, an
	// error wrapping exec.ErrBackendUnavailable, and
	// tenant.ErrNoTenantInContext for a context without a tenant.
	Observe(ctx context.Context, sandbox ids.SandboxID) error
}

// Project is a registered project as exec needs it.
type Project struct {
	Root, Remote string
}

// Platform is a code hosting platform of registered projects.
type Platform struct {
	Address string
	// Credential is the platform token's credential id in the credential
	// module; it is empty when no token can be obtained.
	Credential string
	// Unavailable says why Credential is empty.
	Unavailable string
	// CLI is the platform CLI's name.
	CLI string
	// TokenEnv is the variable the wrapper passes the token in.
	TokenEnv string
}

// External reads platform material from external.
type External interface {
	// Project returns a registered project, or exec.ErrNoSuchProject.
	Project(ctx context.Context, id ids.ProjectID) (Project, error)

	// Platforms returns the platforms of registered projects. The token
	// credential's fields are username and password, mapped by name.
	Platforms(ctx context.Context) ([]Platform, error)
}
