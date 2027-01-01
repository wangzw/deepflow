// Package port holds the train's own view of the lower modules it drives:
// the project sandbox and the code hosting platform. Adapters to those
// modules live in the train's assembly, so this package imports only base
// and train types.
package port

import (
	"context"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exec is what the train needs from the sandbox layer.
type Exec interface {
	// ResumeProjectSandbox brings the project sandbox up if it is suspended.
	ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error

	// CheckCredentials returns the names among names that are not available.
	CheckCredentials(ctx context.Context, names []string) (missing []string, err error)

	// StartStep starts a script step in the project sandbox.
	StartStep(ctx context.Context, req StepRequest) (StepStart, error)

	// Command reports the state of a started command.
	Command(ctx context.Context, id ids.CommandID) (CommandStatus, error)

	// ReadOutput reads a chunk of a command's output.
	ReadOutput(ctx context.Context, req OutputRequest) (OutputChunk, error)
}

// StepRequest describes one script step. MainClone is empty for the basic
// check. Credentials are names, given only for the basic check.
type StepRequest struct {
	Project     ids.ProjectID
	Key         ids.IdempotencyKey
	Source      string
	Args        []string
	WorkDir     string
	Timeout     time.Duration
	MainClone   string
	Credentials []string
}

// StepStart is the result of starting a step. A non-empty MissingCredentials
// means the step was not started and Command is empty. Unknown means the
// start result is unknown and Command is set.
type StepStart struct {
	Command            ids.CommandID
	Unknown            bool
	UnknownReason      string
	MissingCredentials []string
}

// CommandState is whether a command still runs.
type CommandState string

// Command states.
const (
	CommandRunning CommandState = "running"
	CommandEnded   CommandState = "ended"
)

// EndReason is why a command ended.
type EndReason string

// End reasons.
const (
	EndExited  EndReason = "exited"
	EndTimeout EndReason = "timeout"
	EndLost    EndReason = "lost"
)

// CommandStatus is the state of a command.
type CommandStatus struct {
	State            CommandState
	EndReason        EndReason
	ExitCode         int
	ConfirmedStarted bool
	BackendReachable bool
	StartedAt        time.Time
	EndedAt          time.Time
}

// Stream selects a command's output stream.
type Stream string

// Streams.
const (
	Stdout Stream = "stdout"
	Stderr Stream = "stderr"
)

// OutputRequest asks for output from Offset, at most Limit bytes. Follow
// waits for new output until the command ends.
type OutputRequest struct {
	Command ids.CommandID
	Stream  Stream
	Offset  int64
	Limit   int
	Follow  bool
}

// OutputChunk is a piece of output; Next is the offset to read from next.
type OutputChunk struct {
	Data  []byte
	Next  int64
	Ended bool
}
