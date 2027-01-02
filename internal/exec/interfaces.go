package exec

import (
	"context"
	"io"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Sandboxes creates and manages sandboxes.
type Sandboxes interface {
	// Create records the declaration, creates the sandbox and returns its id once it is running: bundled
	// environment ready, deliveries delivered, signing helper started. It blocks until then.
	// The same key and the same request return the same id, including after an earlier failed call,
	// which this call continues.
	// Errors: ErrInvalidRequest, ErrNoSuchProject, ErrIdempotencyConflict, ErrSandboxDestroyed,
	// ErrDedicatedExists, ErrNoQuota, ErrImageUnusable, *MountRejectedError, *PrepareError,
	// ErrBackendUnavailable. An error after the sandbox is recorded comes with its id, by which the
	// caller can repeat the call or destroy the sandbox; ErrInvalidRequest, ErrNoSuchProject,
	// ErrIdempotencyConflict, ErrSandboxDestroyed, ErrDedicatedExists and the error of a context
	// without a tenant come with an empty id.
	Create(ctx context.Context, r CreateRequest) (ids.SandboxID, error)

	// Resume returns nil when the sandbox is running; a lost sandbox is rebuilt from its declaration.
	// Repeating it on a running sandbox changes nothing.
	// Errors: ErrInvalidRequest, ErrNoSuchSandbox, ErrSandboxDestroyed, ErrNoQuota, ErrImageUnusable,
	// *MountRejectedError, *PrepareError, ErrBackendUnavailable.
	Resume(ctx context.Context, ref SandboxRef) error

	// Suspend returns nil when the sandbox is suspended; the signing helper is not a caller's command.
	// Repeating it on a suspended sandbox changes nothing.
	// Errors: ErrInvalidRequest, ErrNoSuchSandbox, ErrSandboxDestroyed, ErrCommandsRunning,
	// ErrBackendUnavailable.
	Suspend(ctx context.Context, ref SandboxRef) error

	// Destroy ends unfinished commands with EndSandboxDestroyed and leaves mounted directories untouched.
	// It returns nil when the sandbox is already gone from the sandbox module. The record is destroyed
	// even when the backend call fails, and the call may be repeated.
	// Errors: ErrNoSuchSandbox, ErrBackendUnavailable.
	Destroy(ctx context.Context, id ids.SandboxID) error

	// DestroyDedicated destroys the project's undestroyed dedicated sandbox as Destroy does, whether or
	// not the sandbox module still has it. It returns nil when the project has none.
	// Errors: ErrInvalidRequest, ErrBackendUnavailable.
	DestroyDedicated(ctx context.Context, project ids.ProjectID) error

	// List returns every sandbox the sandbox module has now for this tenant, with exec's record status.
	// Errors: ErrInvalidRequest, ErrBackendUnavailable when the backend cannot be reached; stored state
	// is never returned in its place.
	List(ctx context.Context, q ListQuery) ([]ListedSandbox, error)
}

// Commands starts commands in sandboxes and reads and controls them.
type Commands interface {
	// Start records the command, then requests its start; it does not wait for the end. A command
	// behind earlier unfinished steps of the same MainClone is returned as CommandQueued.
	// The same key and the same request (every field) return the same id and never start the command
	// twice, also after it finished.
	// Errors: ErrInvalidRequest, ErrNoSuchSandbox, ErrIdempotencyConflict, *NotStartedError.
	// When the outcome of the start is not known, the result has Unknown set and no error is returned.
	Start(ctx context.Context, r StartRequest) (StartResult, error)

	// Get returns what exec records about the command and whether the backend is reachable now.
	// Errors: ErrNoSuchCommand.
	Get(ctx context.Context, id ids.CommandID) (CommandInfo, error)

	// List returns the commands of a sandbox in creation order; the signing helper never appears.
	// Errors: ErrInvalidRequest, ErrNoSuchSandbox.
	List(ctx context.Context, sandbox SandboxRef, q CommandQuery) ([]CommandInfo, error)

	// ReadOutput reads saved output of a stream from offset. The returned reader must be closed.
	// Errors: ErrNoSuchCommand, ErrInvalidRequest (unknown stream, negative offset, offset beyond the
	// saved end).
	ReadOutput(ctx context.Context, id ids.CommandID, s Stream, offset int64, follow bool) (OutputReader, error)

	// WriteStdin writes once and is never deduplicated; writes to one command run one after another.
	// Written comes with a nil error. NotWritten comes with the reason: ErrNoSuchCommand, ErrNotRunning,
	// ErrStdinClosed, ErrBackendUnavailable, or ErrInvalidRequest for empty data. WriteUnknown comes
	// with the cause; the command may have read part of the data.
	WriteStdin(ctx context.Context, id ids.CommandID, data []byte) (WriteOutcome, error)

	// CloseStdin returns nil when standard input is already closed or the command is finished.
	// Errors: ErrNoSuchCommand, ErrNotRunning (queued or starting), ErrBackendUnavailable.
	CloseStdin(ctx context.Context, id ids.CommandID) error

	// Cancel returns the reason of a finished command. A queued command ends at once and returns
	// EndCancelled. A starting or running command is asked to terminate (SIGTERM, then SIGKILL after
	// the grace period) and returns an empty reason; its end appears in Get.
	// Errors: ErrNoSuchCommand, ErrBackendUnavailable.
	Cancel(ctx context.Context, id ids.CommandID) (EndReason, error)
}

// OutputReader reads the saved output of one stream.
type OutputReader interface {
	// Next returns the next chunk or gap in order; a gap's From is never below the requested offset.
	// At the saved end it returns io.EOF when not following. When following, it returns io.EOF once the
	// command has finished and its output is saved, and otherwise blocks until there is new output, the
	// command ends, the reader is closed, or ctx is done, when it returns ctx.Err().
	Next(ctx context.Context) (OutputItem, error)
	// Close releases the reader; it is safe to call more than once.
	Close() error
}

// Files reads and writes files in project directories and the service-level fixed directory; no
// sandbox needs to be running.
type Files interface {
	// WriteFile replaces the whole file atomically, so a reader never sees half of it, and creates
	// missing parent directories. Repeating it with the same data gives the same result.
	// Errors: ErrInvalidRequest, ErrNoSuchProject, ErrFileNotFound (a project's root that does not
	// exist, which is never created), ErrPathNotAllowed, ErrSymlink.
	WriteFile(ctx context.Context, f FileRef, data []byte) error

	// ReadFile returns the content of the file.
	// Errors: ErrInvalidRequest, ErrNoSuchProject, ErrFileNotFound, ErrPathNotAllowed, ErrSymlink.
	ReadFile(ctx context.Context, f FileRef) ([]byte, error)

	// ListDir returns the entries of a directory sorted by name; an empty Path lists the root.
	// Errors: ErrInvalidRequest, ErrNoSuchProject, ErrFileNotFound, ErrPathNotAllowed, ErrSymlink.
	ListDir(ctx context.Context, f FileRef) ([]DirEntry, error)

	// ReadSessionRecord opens a session record; rel is relative to the directory where Claude Code keeps
	// session records inside its configuration directory, and nothing outside it can be read. The reader
	// must be closed.
	// Errors: ErrInvalidRequest, ErrFileNotFound, ErrPathNotAllowed, ErrSymlink.
	ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error)

	// ListSessionRecords returns the entries of a directory of session records sorted by name; rel
	// follows the rules of ReadSessionRecord, except that an empty rel lists the directory where
	// Claude Code keeps session records itself. Symbolic links are marked and not followed.
	// Errors: ErrInvalidRequest, ErrFileNotFound, ErrSymlink.
	ListSessionRecords(ctx context.Context, rel string) ([]DirEntry, error)

	// CheckDirectory returns nil when dir can be registered as a project's root, and otherwise a
	// *DirNotAllowedError naming the reason.
	CheckDirectory(ctx context.Context, dir string) error
}

// Credentials checks named credentials and keeps the list of variables modules set in commands.
type Credentials interface {
	// Check reads the credential directory once, brings the credential module in line for these names,
	// and returns the names that cannot be obtained, in the order given; never a value.
	// Errors: ErrInvalidRequest.
	Check(ctx context.Context, names []string) ([]MissingCredential, error)

	// DeclareVariables replaces module's declaration of the variables it sets in commands; repeating
	// it with the same arguments changes nothing. ctx needs no tenant: the list is the service's own.
	// Errors: ErrInvalidRequest (empty module, a name or prefix failing CheckVariableName).
	DeclareVariables(ctx context.Context, module string, names, prefixes []string) error

	// CheckName returns nil when name can be used as a credential name, and otherwise a *BadNameError.
	// ctx needs no tenant.
	CheckName(ctx context.Context, name string) error
}

// CredentialUses reads the audit of credential uses from inside sandboxes.
type CredentialUses interface {
	// List returns the platform-token uses and SSH signatures the credential module audited for the
	// sandbox, under every backend id it had, newest first. It is best effort: the audit may miss rows.
	// Errors: ErrInvalidRequest, ErrNoSuchSandbox.
	List(ctx context.Context, sandbox ids.SandboxID, q UseQuery) (UsePage, error)
}
