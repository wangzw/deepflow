package telemetry

import (
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// CompletionState says how far a run's record has been completed.
type CompletionState string

// The values are stored as text.
const (
	StatePending    CompletionState = "pending"
	StateIntact     CompletionState = "intact"
	StateFilled     CompletionState = "filled"
	StateIncomplete CompletionState = "incomplete"
)

// Valid reports whether s is one of the four states.
func (s CompletionState) Valid() bool {
	switch s {
	case StatePending, StateIntact, StateFilled, StateIncomplete:
		return true
	}
	return false
}

// Final reports whether s is a state after completion: every valid state but pending.
func (s CompletionState) Final() bool {
	return s.Valid() && s != StatePending
}

// Result is the outcome of a command.
type Result string

// The values are stored as text.
const (
	ResultSuccess Result = "success"
	ResultFailure Result = "failure"
	ResultUnknown Result = "unknown"
)

// Source is where a command record came from.
type Source string

// The values are stored as text.
const (
	SourceTelemetry  Source = "telemetry"
	SourceTranscript Source = "transcript"
)

// Executor identifies who ran a command or made a request: empty is the main
// session, otherwise the identifier of a subagent.
type Executor string

// MainSession is the executor of the main session.
const MainSession Executor = ""

// CommandText is the kept text of a command and its original length.
type CommandText struct {
	Text string
	// FullLength is the original length in bytes.
	FullLength int
}

// Truncated reports whether Text is shorter than the original.
func (c CommandText) Truncated() bool { return len(c.Text) < c.FullLength }

// TruncateCommand keeps at most limit bytes of text without cutting a UTF-8
// character and records the original byte length.
func TruncateCommand(text string, limit int) CommandText {
	full := len(text)
	if limit < 0 {
		limit = 0
	}
	if full <= limit {
		return CommandText{Text: text, FullLength: full}
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return CommandText{Text: text[:cut], FullLength: full}
}

// Command is one command a run executed.
type Command struct {
	ToolUseID string
	At        time.Time
	CommandText
	Result   Result
	Executor Executor
	Source   Source
}

// RunCommands is the command record of one run, ordered by At, then ToolUseID.
type RunCommands struct {
	Run      ids.RunID
	State    CompletionState
	Commands []Command
}

// Tokens counts tokens by kind.
type Tokens struct {
	Input, Output, CacheRead, CacheWrite int64
}

// Add returns the sum of t and o.
func (t Tokens) Add(o Tokens) Tokens {
	return Tokens{
		Input:      t.Input + o.Input,
		Output:     t.Output + o.Output,
		CacheRead:  t.CacheRead + o.CacheRead,
		CacheWrite: t.CacheWrite + o.CacheWrite,
	}
}

// ModelUsage is what one executor used of one model.
type ModelUsage struct {
	Model            string
	Executor         Executor
	Tokens           Tokens
	CostMicroUSD     money.MicroUSD
	Requests, Errors int64
}

// ToolUsage is the use of one tool.
type ToolUsage struct {
	Tool                             string
	Calls, Failures, TotalDurationMs int64
}

// Usage is a sum over model usages.
type Usage struct {
	Tokens           Tokens
	CostMicroUSD     money.MicroUSD
	Requests, Errors int64
}

// add sums with plain `+`: a total of int64 micro-USD or counts cannot
// overflow at realistic volumes, so the sums are not checked.
func (u Usage) add(m ModelUsage) Usage {
	return Usage{
		Tokens:       u.Tokens.Add(m.Tokens),
		CostMicroUSD: u.CostMicroUSD + m.CostMicroUSD,
		Requests:     u.Requests + m.Requests,
		Errors:       u.Errors + m.Errors,
	}
}

// RunDetail is the summary of one run.
type RunDetail struct {
	Run   ids.RunID
	State CompletionState
	// PossiblyIncomplete is set when something was dropped for the run.
	PossiblyIncomplete bool
	// EventsExpired is set when the raw events are past their retention.
	EventsExpired bool
	Models        []ModelUsage
	Tools         []ToolUsage
}

// Total sums the usage of every executor.
func (d RunDetail) Total() Usage {
	var u Usage
	for _, m := range d.Models {
		u = u.add(m)
	}
	return u
}

// Split sums the usage of the main session and of all subagents apart.
func (d RunDetail) Split() (main, subagents Usage) {
	for _, m := range d.Models {
		if m.Executor == MainSession {
			main = main.add(m)
		} else {
			subagents = subagents.add(m)
		}
	}
	return main, subagents
}

// DropReason says why telemetry was dropped.
type DropReason string

// The values are stored as text.
const (
	DropOversize    DropReason = "oversize"
	DropUndecodable DropReason = "undecodable"
	DropUnknownRun  DropReason = "unknown_run"
	DropNoSequence  DropReason = "no_sequence"
	DropQueueFull   DropReason = "queue_full"
	DropWriteFailed DropReason = "write_failed"
)

// CountsRequests reports whether counts of r are requests (oversize,
// undecodable) rather than events.
func (r DropReason) CountsRequests() bool {
	return r == DropOversize || r == DropUndecodable
}

// DropCount is the number of drops for one reason on one UTC day.
type DropCount struct {
	// Day is 00:00 UTC.
	Day    time.Time
	Reason DropReason
	Count  int64
}
