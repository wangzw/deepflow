package port

import (
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exec is agent's view of exec. The file methods name files by FileRef.
type Exec interface {
	// DeclareEnv declares the environment variable names and prefixes agent's
	// commands may carry.
	DeclareEnv(ctx context.Context, names, prefixes []string) error

	// CheckCredentials returns the names among names that have no value.
	CheckCredentials(ctx context.Context, names []string) (missing []string, err error)

	// CreateSandbox is idempotent by spec.Key. It returns *StartRefusedError
	// with reason no_capacity, image_unusable or sandbox_unavailable when the
	// sandbox certainly was not created, ErrBackendUnreachable when the
	// backend cannot be reached and *MountRejectedError when the mounts are
	// refused. It may return an ID together with an error: exec recorded the
	// sandbox, and a repeat with the same key continues it.
	CreateSandbox(ctx context.Context, spec SandboxSpec) (ids.SandboxID, error)

	// ResumeSandbox recreates a lost sandbox from its declaration. Its errors
	// are those of CreateSandbox.
	ResumeSandbox(ctx context.Context, id ids.SandboxID) error

	// SuspendSandbox suspends a sandbox.
	SuspendSandbox(ctx context.Context, id ids.SandboxID) error

	// DestroySandbox destroys a sandbox; an already destroyed one is not an
	// error.
	DestroySandbox(ctx context.Context, id ids.SandboxID) error

	// StartCommand returns *StartRefusedError when the command certainly did
	// not start: reason credentials_missing with Missing set, or
	// sandbox_unavailable. When exec cannot tell, it returns a CommandStart
	// with Unknown set.
	StartCommand(ctx context.Context, spec CommandSpec) (CommandStart, error)

	// Command returns the status of a command.
	Command(ctx context.Context, id ids.CommandID) (CommandStatus, error)

	// CommandActivity returns the last output time of each command, read
	// outside the caller's transaction; a command without output is absent.
	CommandActivity(ctx context.Context, tx *gorm.DB, cmds []ids.CommandID) (map[ids.CommandID]time.Time, error)

	// OpenOutput opens a command's output from offset from. Without follow,
	// the reader ends at the saved end.
	OpenOutput(ctx context.Context, id ids.CommandID, stream agent.OutputStream, from int64, follow bool) (OutputReader, error)

	// WriteInput writes to the command's stdin. Writes are not deduplicated.
	// InputNotWritten is certain: nothing reached the command.
	WriteInput(ctx context.Context, id ids.CommandID, data []byte) (InputResult, error)

	// CloseInput closes the command's stdin. InputNotWritten means the
	// command is not running yet or exec's backend cannot be reached, and
	// the line retries it.
	CloseInput(ctx context.Context, id ids.CommandID) (InputResult, error)

	// Cancel sends SIGTERM, then SIGKILL after the grace period.
	Cancel(ctx context.Context, id ids.CommandID) error

	// WriteFile writes a file.
	WriteFile(ctx context.Context, f FileRef, data []byte) error

	// ReadFile reads a file; it returns ErrFileNotFound when absent.
	ReadFile(ctx context.Context, f FileRef) ([]byte, error)

	// ListDir lists a directory; it returns ErrFileNotFound when absent.
	ListDir(ctx context.Context, f FileRef) ([]DirEntry, error)
}

// FileRef names a file or directory under a project root or the
// service-level fixed directory.
type FileRef struct {
	// Project empty means the service-level fixed directory.
	Project ids.ProjectID
	// Path is slash-separated and relative; empty is the root itself, for
	// listing only.
	Path string
}

// OutputReader reads a command's output items in order.
type OutputReader interface {
	// Next returns io.EOF at the end of an ended command, or at the saved end
	// when the reader does not follow.
	Next(ctx context.Context) (agent.OutputItem, error)

	// Close releases the reader.
	Close() error
}

// SandboxSpec describes a sandbox to create.
type SandboxSpec struct {
	Key     ids.IdempotencyKey
	Session ids.SessionID
	// Project is empty for a service-level sandbox.
	Project ids.ProjectID
	Image   string
	Mounts  []Mount
	Env     map[string]string
}

// CommandSpec describes a command to start.
type CommandSpec struct {
	Key ids.IdempotencyKey
	// Run is the run the command belongs to, recorded by exec as its origin.
	Run           ids.RunID
	Sandbox       ids.SandboxID
	Args          []string
	Env           map[string]string
	WorkDir       string
	Credentials   []string
	KeepStdinOpen bool
}

// CommandStart is the result of StartCommand.
type CommandStart struct {
	ID      ids.CommandID
	Unknown bool
	Reason  string
}

// CommandStatus is a command's state as exec reports it.
type CommandStatus struct {
	State     CommandState
	EndReason EndReason
	// ExitCode is nil when exec gave none.
	ExitCode              *int
	NeverConfirmedStarted bool
	LastOutputAt          time.Time
	BackendReachable      bool
}

// DirEntry is one entry of a directory listing.
type DirEntry struct {
	Name    string
	Dir     bool
	Size    int64
	ModTime time.Time
}

// CommandState is whether a command is still running.
type CommandState string

// Command states.
const (
	CommandRunning CommandState = "running"
	CommandEnded   CommandState = "ended"
)

var commandStates = []CommandState{CommandRunning, CommandEnded}

// Valid reports whether s is one of the constants.
func (s CommandState) Valid() bool { return slices.Contains(commandStates, s) }

// ParseCommandState accepts exactly the constants' text.
func ParseCommandState(s string) (CommandState, error) {
	return parseEnum("command state", s, commandStates)
}

// EndReason is why a command ended.
type EndReason string

// End reasons.
const (
	EndExited           EndReason = "exited"
	EndCancelled        EndReason = "cancelled"
	EndSandboxDestroyed EndReason = "sandbox_destroyed"
	EndLost             EndReason = "lost"
)

var endReasons = []EndReason{EndExited, EndCancelled, EndSandboxDestroyed, EndLost}

// Valid reports whether r is one of the constants.
func (r EndReason) Valid() bool { return slices.Contains(endReasons, r) }

// ParseEndReason accepts exactly the constants' text.
func ParseEndReason(s string) (EndReason, error) {
	return parseEnum("end reason", s, endReasons)
}

// InputResult is what happened to a write to or a close of stdin.
type InputResult string

// Input results.
const (
	InputWritten    InputResult = "written"
	InputNotWritten InputResult = "not_written"
	InputUnknown    InputResult = "unknown"
)

var inputResults = []InputResult{InputWritten, InputNotWritten, InputUnknown}

// Valid reports whether r is one of the constants.
func (r InputResult) Valid() bool { return slices.Contains(inputResults, r) }

// ParseInputResult accepts exactly the constants' text.
func ParseInputResult(s string) (InputResult, error) {
	return parseEnum("input result", s, inputResults)
}

func parseEnum[T ~string](name, s string, all []T) (T, error) {
	for _, v := range all {
		if string(v) == s {
			return v, nil
		}
	}
	var zero T
	return zero, fmt.Errorf("%w: unknown %s %q", agent.ErrInvalidRequest, name, s)
}
