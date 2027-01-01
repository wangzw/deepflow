package agent

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// OutputStream selects stdout or stderr of a command.
type OutputStream string

// The output streams.
const (
	OutputStdout OutputStream = "stdout"
	OutputStderr OutputStream = "stderr"
)

var outputStreams = []OutputStream{OutputStdout, OutputStderr}

// Valid reports whether s is one of the constants.
func (s OutputStream) Valid() bool { return slices.Contains(outputStreams, s) }

// ParseOutputStream accepts exactly the text of the constants.
func ParseOutputStream(s string) (OutputStream, error) {
	return parseEnum("output stream", outputStreams, s)
}

// Gap is a byte range [From, To) with no saved output.
type Gap struct {
	From, To int64
}

// OutputItem is either data at Offset or a Gap; exactly one is meaningful.
type OutputItem struct {
	Offset int64
	Data   []byte
	Gap    *Gap
}

// Output is a slice of a command's saved output. Next is the position to read from next.
type Output struct {
	Items []OutputItem
	Next  int64
	Ended bool
}

// LiveItemKind is the kind of a live item.
type LiveItemKind string

// The live item kinds.
const (
	LiveText     LiveItemKind = "text"
	LiveToolCall LiveItemKind = "tool_call"
)

var liveItemKinds = []LiveItemKind{LiveText, LiveToolCall}

// Valid reports whether k is one of the constants.
func (k LiveItemKind) Valid() bool { return slices.Contains(liveItemKinds, k) }

// ParseLiveItemKind accepts exactly the text of the constants.
func ParseLiveItemKind(s string) (LiveItemKind, error) {
	return parseEnum("live item kind", liveItemKinds, s)
}

// LiveItem is one item of an assistant run's live output.
type LiveItem struct {
	Kind LiveItemKind
	// Text is a fragment to append.
	Text string
	// Tool and Input are set for a tool call. Server names the MCP server
	// the tool belongs to and is empty for a built-in tool.
	Server string
	Tool   string
	Input  json.RawMessage
}

// LiveChunk is a batch of live items. Next counts items from 0.
type LiveChunk struct {
	Items []LiveItem
	Next  int64
	Ended bool
}

// CommandResult is the result of a command a run executed.
type CommandResult string

// The command results, with the same text as telemetry's.
const (
	CommandSuccess CommandResult = "success"
	CommandFailure CommandResult = "failure"
	CommandUnknown CommandResult = "unknown"
)

var commandResults = []CommandResult{CommandSuccess, CommandFailure, CommandUnknown}

// Valid reports whether r is one of the constants.
func (r CommandResult) Valid() bool { return slices.Contains(commandResults, r) }

// ParseCommandResult accepts exactly the text of the constants.
func ParseCommandResult(s string) (CommandResult, error) {
	return parseEnum("command result", commandResults, s)
}

// TranscriptCommand is a command found in a run's transcript.
type TranscriptCommand struct {
	ToolUseID string
	// Executor is empty for the main session, otherwise the subagent's identifier.
	Executor string
	At       time.Time
	Command  string
	Result   CommandResult
}

// TranscriptCommands lists a run's commands ordered by At, then ToolUseID.
type TranscriptCommands struct {
	Run ids.RunID
	// Unreadable is set with a Reason when the transcript could not be read.
	Unreadable bool
	Reason     string
	Commands   []TranscriptCommand
}
