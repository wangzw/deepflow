package port

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// CommandState is the state of a command.
type CommandState string

// The values of CommandState; each constant's text is the text exec uses.
const (
	CommandStateQueued   CommandState = "queued"
	CommandStateStarting CommandState = "starting"
	CommandStateRunning  CommandState = "running"
	CommandStateFinished CommandState = "finished"
)

var commandStateValues = []CommandState{
	CommandStateQueued,
	CommandStateStarting,
	CommandStateRunning,
	CommandStateFinished,
}

// Valid reports whether k is one of the listed values.
func (k CommandState) Valid() bool { return validEnum(k, commandStateValues) }

// String returns the text of k.
func (k CommandState) String() string { return string(k) }

// Values returns every value in its documented order.
func (CommandState) Values() []CommandState { return slices.Clone(commandStateValues) }

// ParseCommandState returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCommandState(s string) (CommandState, error) {
	return parseEnum("command state", s, commandStateValues)
}

// EndReason is why a finished command ended.
type EndReason string

// The values of EndReason; each constant's text is the text exec uses.
const (
	EndReasonExited           EndReason = "exited"
	EndReasonTimeout          EndReason = "timeout"
	EndReasonCancelled        EndReason = "cancelled"
	EndReasonSandboxDestroyed EndReason = "sandbox-destroyed"
	EndReasonLost             EndReason = "lost"
)

var endReasonValues = []EndReason{
	EndReasonExited,
	EndReasonTimeout,
	EndReasonCancelled,
	EndReasonSandboxDestroyed,
	EndReasonLost,
}

// Valid reports whether k is one of the listed values.
func (k EndReason) Valid() bool { return validEnum(k, endReasonValues) }

// String returns the text of k.
func (k EndReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (EndReason) Values() []EndReason { return slices.Clone(endReasonValues) }

// ParseEndReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEndReason(s string) (EndReason, error) {
	return parseEnum("end reason", s, endReasonValues)
}

// Stream is an output stream of a command.
type Stream string

// The values of Stream; each constant's text is the text exec uses.
const (
	StreamStdout Stream = "stdout"
	StreamStderr Stream = "stderr"
)

var streamValues = []Stream{
	StreamStdout,
	StreamStderr,
}

// Valid reports whether k is one of the listed values.
func (k Stream) Valid() bool { return validEnum(k, streamValues) }

// String returns the text of k.
func (k Stream) String() string { return string(k) }

// Values returns every value in its documented order.
func (Stream) Values() []Stream { return slices.Clone(streamValues) }

// ParseStream returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseStream(s string) (Stream, error) {
	return parseEnum("stream", s, streamValues)
}

// MissingReason is why a credential is missing.
type MissingReason string

// The values of MissingReason; each constant's text is the text exec uses.
const (
	MissingReasonAbsent      MissingReason = "absent"
	MissingReasonUnreadable  MissingReason = "unreadable"
	MissingReasonUnavailable MissingReason = "unavailable"
)

var missingReasonValues = []MissingReason{
	MissingReasonAbsent,
	MissingReasonUnreadable,
	MissingReasonUnavailable,
}

// Valid reports whether k is one of the listed values.
func (k MissingReason) Valid() bool { return validEnum(k, missingReasonValues) }

// String returns the text of k.
func (k MissingReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (MissingReason) Values() []MissingReason { return slices.Clone(missingReasonValues) }

// ParseMissingReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseMissingReason(s string) (MissingReason, error) {
	return parseEnum("missing reason", s, missingReasonValues)
}

// StepNotStartedReason is why a script step did not start.
type StepNotStartedReason string

// The values of StepNotStartedReason; each constant's text is the text exec uses.
const (
	StepNotStartedReasonSandboxSuspended   StepNotStartedReason = "sandbox-suspended"
	StepNotStartedReasonSandboxDestroyed   StepNotStartedReason = "sandbox-destroyed"
	StepNotStartedReasonCredentialsMissing StepNotStartedReason = "credentials-missing"
)

var stepNotStartedReasonValues = []StepNotStartedReason{
	StepNotStartedReasonSandboxSuspended,
	StepNotStartedReasonSandboxDestroyed,
	StepNotStartedReasonCredentialsMissing,
}

// Valid reports whether k is one of the listed values.
func (k StepNotStartedReason) Valid() bool { return validEnum(k, stepNotStartedReasonValues) }

// String returns the text of k.
func (k StepNotStartedReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (StepNotStartedReason) Values() []StepNotStartedReason {
	return slices.Clone(stepNotStartedReasonValues)
}

// ParseStepNotStartedReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseStepNotStartedReason(s string) (StepNotStartedReason, error) {
	return parseEnum("step not-started reason", s, stepNotStartedReasonValues)
}

// DirReason is why a directory is not allowed.
type DirReason string

// The values of DirReason; each constant's text is the text exec uses.
const (
	DirReasonInvalid DirReason = "invalid"
	DirReasonMissing DirReason = "missing"
	DirReasonSymlink DirReason = "symlink"
	DirReasonOutside DirReason = "outside"
	DirReasonService DirReason = "service"
)

var dirReasonValues = []DirReason{
	DirReasonInvalid,
	DirReasonMissing,
	DirReasonSymlink,
	DirReasonOutside,
	DirReasonService,
}

// Valid reports whether k is one of the listed values.
func (k DirReason) Valid() bool { return validEnum(k, dirReasonValues) }

// String returns the text of k.
func (k DirReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (DirReason) Values() []DirReason { return slices.Clone(dirReasonValues) }

// ParseDirReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseDirReason(s string) (DirReason, error) {
	return parseEnum("directory reason", s, dirReasonValues)
}

// BadNameReason is why a credential name is refused.
type BadNameReason string

// The values of BadNameReason; each constant's text is the text exec uses.
const (
	BadNameReasonSyntax   BadNameReason = "syntax"
	BadNameReasonReserved BadNameReason = "reserved"
)

var badNameReasonValues = []BadNameReason{
	BadNameReasonSyntax,
	BadNameReasonReserved,
}

// Valid reports whether k is one of the listed values.
func (k BadNameReason) Valid() bool { return validEnum(k, badNameReasonValues) }

// String returns the text of k.
func (k BadNameReason) String() string { return string(k) }

// Values returns every value in its documented order.
func (BadNameReason) Values() []BadNameReason { return slices.Clone(badNameReasonValues) }

// ParseBadNameReason returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseBadNameReason(s string) (BadNameReason, error) {
	return parseEnum("bad-name reason", s, badNameReasonValues)
}

// PrepareStep is the step of preparing a sandbox that failed.
type PrepareStep string

// The values of PrepareStep; each constant's text is the text exec uses.
const (
	PrepareStepTools    PrepareStep = "tools"
	PrepareStepDelivery PrepareStep = "delivery"
)

var prepareStepValues = []PrepareStep{
	PrepareStepTools,
	PrepareStepDelivery,
}

// Valid reports whether k is one of the listed values.
func (k PrepareStep) Valid() bool { return validEnum(k, prepareStepValues) }

// String returns the text of k.
func (k PrepareStep) String() string { return string(k) }

// Values returns every value in its documented order.
func (PrepareStep) Values() []PrepareStep { return slices.Clone(prepareStepValues) }

// ParsePrepareStep returns the value whose text is s, or an error wrapping ErrInvalid.
func ParsePrepareStep(s string) (PrepareStep, error) {
	return parseEnum("prepare step", s, prepareStepValues)
}

// ProjectSandboxRequest asks for the project's dedicated sandbox, with the
// project root mounted read-write (design-flow "启动、恢复和结束会话"). An empty
// Image means the service default.
type ProjectSandboxRequest struct {
	Key     ids.IdempotencyKey
	Project ids.ProjectID
	Image   string
	Root    string
	Env     map[string]string
}

// StepRequest runs a script step in the project's dedicated sandbox. Args
// start with the subcommand name; the adapter prepends the program path.
// Origin is the identifier of the action that runs the step. Timeout is
// required.
type StepRequest struct {
	Project     ids.ProjectID
	Key         ids.IdempotencyKey
	Origin      string
	Args        []string
	Dir         string
	Timeout     time.Duration
	MainClone   string
	Credentials []string
}

// StepStart is the answer to StartStep. Unknown is true when the start may
// or may not have happened, with UnknownReason saying why.
type StepStart struct {
	Command       ids.CommandID
	State         CommandState
	Unknown       bool
	UnknownReason string
}

// CommandStatus is the state of a command. ExitCode is set for a command that
// exited. ConfirmedStarted is true once the command is known to have started;
// BackendReachable is false when the sandbox backend could not be asked.
type CommandStatus struct {
	State            CommandState
	Reason           EndReason
	ExitCode         *int
	ConfirmedStarted bool
	BackendReachable bool
	StartedAt        *time.Time
	FinishedAt       *time.Time
}

// OutputRequest reads the saved output of a command from Offset, at most
// Limit bytes.
type OutputRequest struct {
	Command ids.CommandID
	Stream  Stream
	Offset  int64
	Limit   int
}

// OutputChunk is a range of saved output. Gaps is true when the range held
// unsaved bytes; End is true when the saved end of a finished command was
// reached; Next is the offset to read from next.
type OutputChunk struct {
	Data []byte
	Next int64
	Gaps bool
	End  bool
}

// FileRef names a file under a project's root; Path is relative to the root
// and slash-separated.
type FileRef struct {
	Project ids.ProjectID
	Path    string
}

// MissingCredential names a credential that is not usable and why.
type MissingCredential struct {
	Name   string
	Reason MissingReason
}

// The errors of Exec, with the meaning exec gives them.
var (
	ErrNoSuchSandbox       = errors.New("port: no such sandbox")
	ErrSandboxDestroyed    = errors.New("port: sandbox destroyed")
	ErrDedicatedExists     = errors.New("port: dedicated sandbox exists")
	ErrNoSuchCommand       = errors.New("port: no such command")
	ErrNoSuchProject       = errors.New("port: no such project")
	ErrIdempotencyConflict = errors.New("port: idempotency key used with another request")
	ErrBackendUnavailable  = errors.New("port: sandbox backend unavailable")
	ErrNoQuota             = errors.New("port: no sandbox quota")
	ErrCommandsRunning     = errors.New("port: commands are running")
	ErrImageUnusable       = errors.New("port: image unusable")
	ErrFileNotFound        = errors.New("port: file not found")
	ErrPathNotAllowed      = errors.New("port: path not allowed")
	ErrSymlink             = errors.New("port: path crosses a symlink")
	ErrStepNotStarted      = errors.New("port: step not started")
	ErrMountRejected       = errors.New("port: mount rejected")
	ErrPrepareFailed       = errors.New("port: sandbox preparation failed")
	ErrDirNotAllowed       = errors.New("port: directory not allowed")
	ErrBadName             = errors.New("port: bad credential name")
)

// StepNotStartedError is ErrStepNotStarted with the reason and, for missing
// credentials, which ones.
type StepNotStartedError struct {
	Reason  StepNotStartedReason
	Missing []MissingCredential
}

// Error names the reason and the missing credentials.
func (e *StepNotStartedError) Error() string {
	s := fmt.Sprintf("%s: %s", ErrStepNotStarted, e.Reason)
	for _, m := range e.Missing {
		s += fmt.Sprintf(", credential %q %s", m.Name, m.Reason)
	}
	return s
}

// Unwrap returns ErrStepNotStarted.
func (e *StepNotStartedError) Unwrap() error { return ErrStepNotStarted }

// MountRejectedError is ErrMountRejected carrying the directory. Dir is for
// callers that need it, reached through errors.As; it is not in the text and
// never goes into logs.
type MountRejectedError struct {
	Dir string
}

// Error returns the text of ErrMountRejected.
func (e *MountRejectedError) Error() string { return ErrMountRejected.Error() }

// Unwrap returns ErrMountRejected.
func (e *MountRejectedError) Unwrap() error { return ErrMountRejected }

// PrepareError is ErrPrepareFailed naming the step and its cause.
type PrepareError struct {
	Step PrepareStep
	Err  error
}

// Error names the step and the cause.
func (e *PrepareError) Error() string {
	return fmt.Sprintf("%s: %s: %v", ErrPrepareFailed, e.Step, e.Err)
}

// Unwrap returns ErrPrepareFailed and the cause.
func (e *PrepareError) Unwrap() []error { return []error{ErrPrepareFailed, e.Err} }

// DirNotAllowedError is ErrDirNotAllowed carrying the directory and the
// reason. Dir is for callers that need it, reached through errors.As; it is
// not in the text and never goes into logs.
type DirNotAllowedError struct {
	Dir    string
	Reason DirReason
}

// Error returns the text of ErrDirNotAllowed.
func (e *DirNotAllowedError) Error() string { return ErrDirNotAllowed.Error() }

// Unwrap returns ErrDirNotAllowed.
func (e *DirNotAllowedError) Unwrap() error { return ErrDirNotAllowed }

// BadNameError is ErrBadName naming the credential name, the reason and the
// module that refused it.
type BadNameError struct {
	Name   string
	Reason BadNameReason
	Module string
}

// Error names the credential name, the reason and the module.
func (e *BadNameError) Error() string {
	return fmt.Sprintf("%s: %q: %s (module %q)", ErrBadName, e.Name, e.Reason, e.Module)
}

// Unwrap returns ErrBadName.
func (e *BadNameError) Unwrap() error { return ErrBadName }

// Exec is what flow uses of the exec module: the directory and credential
// checks of registration, the project's dedicated sandbox, script steps and
// the project's files. No call takes a transaction; all are made inside
// actions.
type Exec interface {
	// CheckDirectory reports whether dir may be registered as a project root.
	CheckDirectory(ctx context.Context, dir string) error
	// CheckCredentialName reports whether name is a usable credential name;
	// it needs no tenant.
	CheckCredentialName(ctx context.Context, name string) error
	// CheckCredentials returns the named credentials that are not usable.
	CheckCredentials(ctx context.Context, names []string) ([]MissingCredential, error)

	// CreateProjectSandbox creates the project's dedicated sandbox. A failure
	// after the record exists returns the sandbox id together with the error.
	CreateProjectSandbox(ctx context.Context, req ProjectSandboxRequest) (ids.SandboxID, error)
	// ResumeProjectSandbox resumes the project's sandbox.
	ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error
	// SuspendProjectSandbox suspends the project's sandbox; ErrCommandsRunning
	// means it is not idle.
	SuspendProjectSandbox(ctx context.Context, project ids.ProjectID) error
	// DestroySandbox destroys a sandbox.
	DestroySandbox(ctx context.Context, id ids.SandboxID) error
	// DestroyProjectSandbox destroys the project's dedicated sandbox that is
	// not yet destroyed and that the sandbox backend still has; one the
	// backend has lost is not destroyed. It returns nil when there is none.
	DestroyProjectSandbox(ctx context.Context, project ids.ProjectID) error

	// StartStep starts a script step; the same key returns the same StepStart.
	StartStep(ctx context.Context, req StepRequest) (StepStart, error)
	// Command returns the state of a command.
	Command(ctx context.Context, id ids.CommandID) (CommandStatus, error)
	// ReadOutput reads saved output and does not wait for more.
	ReadOutput(ctx context.Context, req OutputRequest) (OutputChunk, error)

	// ReadFile reads a file under a project's root.
	ReadFile(ctx context.Context, ref FileRef) ([]byte, error)
	// WriteFile replaces a file under a project's root atomically.
	WriteFile(ctx context.Context, ref FileRef, data []byte) error
}
