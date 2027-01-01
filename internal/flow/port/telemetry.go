package port

import (
	"context"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// CompletionState is how complete the command records of a run are.
type CompletionState string

// The values of CompletionState; each constant's text is the text telemetry uses.
const (
	CompletionPending    CompletionState = "pending"
	CompletionIntact     CompletionState = "intact"
	CompletionFilled     CompletionState = "filled"
	CompletionIncomplete CompletionState = "incomplete"
)

var completionStates = []CompletionState{
	CompletionPending,
	CompletionIntact,
	CompletionFilled,
	CompletionIncomplete,
}

// Valid reports whether k is one of the listed values.
func (k CompletionState) Valid() bool { return validEnum(k, completionStates) }

// String returns the text of k.
func (k CompletionState) String() string { return string(k) }

// Values returns every value in its documented order.
func (CompletionState) Values() []CompletionState { return slices.Clone(completionStates) }

// Final reports whether the records of this state will not change any more,
// which is every state but pending.
func (k CompletionState) Final() bool { return k.Valid() && k != CompletionPending }

// ParseCompletionState returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCompletionState(s string) (CompletionState, error) {
	return parseEnum("completion state", s, completionStates)
}

// CommandResult is the result of a command.
type CommandResult string

// The values of CommandResult; each constant's text is the text telemetry uses.
const (
	CommandSuccess CommandResult = "success"
	CommandFailure CommandResult = "failure"
	CommandUnknown CommandResult = "unknown"
)

var commandResults = []CommandResult{
	CommandSuccess,
	CommandFailure,
	CommandUnknown,
}

// Valid reports whether k is one of the listed values.
func (k CommandResult) Valid() bool { return validEnum(k, commandResults) }

// String returns the text of k.
func (k CommandResult) String() string { return string(k) }

// Values returns every value in its documented order.
func (CommandResult) Values() []CommandResult { return slices.Clone(commandResults) }

// ParseCommandResult returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCommandResult(s string) (CommandResult, error) {
	return parseEnum("command result", s, commandResults)
}

// CommandSource is where a command record came from.
type CommandSource string

// The values of CommandSource; each constant's text is the text telemetry uses.
const (
	CommandSourceTelemetry  CommandSource = "telemetry"
	CommandSourceTranscript CommandSource = "transcript"
)

var commandSources = []CommandSource{
	CommandSourceTelemetry,
	CommandSourceTranscript,
}

// Valid reports whether k is one of the listed values.
func (k CommandSource) Valid() bool { return validEnum(k, commandSources) }

// String returns the text of k.
func (k CommandSource) String() string { return string(k) }

// Values returns every value in its documented order.
func (CommandSource) Values() []CommandSource { return slices.Clone(commandSources) }

// ParseCommandSource returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseCommandSource(s string) (CommandSource, error) {
	return parseEnum("command source", s, commandSources)
}

// Command is one command a run executed. Executor is empty for the main
// session.
type Command struct {
	ToolUseID  string
	At         time.Time
	Text       string
	FullLength int
	Result     CommandResult
	Executor   string
	Source     CommandSource
}

// RunCommands is the command records of one run.
type RunCommands struct {
	Run      ids.RunID
	State    CompletionState
	Commands []Command
}

// Telemetry is what flow uses of the telemetry module (design-flow "不改代码的单元").
type Telemetry interface {
	// CommandRecords returns the command records of runs; a run that is not
	// found is absent from the map. It takes no transaction and may complete a
	// finished run on the spot, which is a write, so it is called inside an
	// action and never inside flow's transaction.
	CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]RunCommands, error)
}
