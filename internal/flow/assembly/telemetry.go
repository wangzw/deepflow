package assembly

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/telemetry"
)

var (
	completionTable = newTable("completion state",
		pair(port.CompletionPending, telemetry.StatePending),
		pair(port.CompletionIntact, telemetry.StateIntact),
		pair(port.CompletionFilled, telemetry.StateFilled),
		pair(port.CompletionIncomplete, telemetry.StateIncomplete),
	)
	commandResultTable = newTable("command result",
		pair(port.CommandSuccess, telemetry.ResultSuccess),
		pair(port.CommandFailure, telemetry.ResultFailure),
		pair(port.CommandUnknown, telemetry.ResultUnknown),
	)
	commandSourceTable = newTable("command source",
		pair(port.CommandSourceTelemetry, telemetry.SourceTelemetry),
		pair(port.CommandSourceTranscript, telemetry.SourceTranscript),
	)
)

type telemetryAdapter struct{ reads telemetry.Reads }

// NewTelemetry returns the port.Telemetry that reads command records through r.
func NewTelemetry(r telemetry.Reads) port.Telemetry { return &telemetryAdapter{reads: r} }

// CommandRecords converts telemetry's records of runs; a run telemetry does
// not know stays absent and the completion state is kept as reported.
func (a *telemetryAdapter) CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]port.RunCommands, error) {
	records, err := a.reads.CommandRecords(ctx, runs)
	if err != nil {
		return nil, &telemetryFailure{text: "telemetry command records: " + errclass.Of(err), cause: err}
	}
	out := make(map[ids.RunID]port.RunCommands, len(records))
	for run, rc := range records {
		conv, err := portRunCommands(rc)
		if err != nil {
			return nil, &telemetryFailure{text: "telemetry command records: " + err.Error(), cause: err}
		}
		out[run] = conv
	}
	return out, nil
}

func portRunCommands(rc telemetry.RunCommands) (port.RunCommands, error) {
	state, err := completionTable.portOf(rc.State)
	if err != nil {
		return port.RunCommands{}, err
	}
	out := port.RunCommands{Run: rc.Run, State: state, Commands: make([]port.Command, 0, len(rc.Commands))}
	for _, c := range rc.Commands {
		result, err := commandResultTable.portOf(c.Result)
		if err != nil {
			return port.RunCommands{}, err
		}
		source, err := commandSourceTable.portOf(c.Source)
		if err != nil {
			return port.RunCommands{}, err
		}
		out.Commands = append(out.Commands, port.Command{
			ToolUseID: c.ToolUseID, At: c.At, Text: c.Text, FullLength: c.FullLength,
			Result: result, Executor: string(c.Executor), Source: source,
		})
	}
	return out, nil
}

// telemetryFailure is a telemetry error or an unmapped value. Its text names
// the class only, never the lower module's text; it unwraps to the cause.
type telemetryFailure struct {
	text  string
	cause error
}

func (e *telemetryFailure) Error() string { return e.text }

func (e *telemetryFailure) Unwrap() error { return e.cause }
