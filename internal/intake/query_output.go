package intake

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryMaxOutput bounds the data of one query_output answer in bytes, so that
// an answer stays well below the output limit of the MCP client.
const queryMaxOutput = 32 << 10

// QueryStream names one output stream of a command or a run.
type QueryStream string

// The streams query_output reads.
const (
	QueryStdout QueryStream = "stdout"
	QueryStderr QueryStream = "stderr"
)

// QueryOutputChunk is what a port returns for one read: the saved output
// from the requested offset, as data items and gaps in offset order.
type QueryOutputChunk struct {
	Items []QueryOutputItem
	// Next is the offset to continue from.
	Next int64
	// Ended reports that no more output will come.
	Ended bool
}

// QueryOutputItem is a run of saved bytes at Offset, or, when Gap is set, a
// range without saved bytes.
type QueryOutputItem struct {
	Offset int64
	Data   []byte
	Gap    *QueryGap
}

// QueryGap is the byte range [From, To) that has no saved output.
type QueryGap struct {
	From, To int64
}

// Errors a port of query_output returns.
var (
	// ErrQueryNoSuchTarget reports an unknown command or run.
	ErrQueryNoSuchTarget = errors.New("intake: no such output target")
	// ErrQueryBadOffset reports a negative offset, an offset beyond the saved
	// end, or a log position or request the service log refuses.
	ErrQueryBadOffset = errors.New("intake: bad output offset")
)

// QueryCommandOutputs reads the saved output of a command. It is exported for
// intake's assembly, whose adapter over exec implements it. ReadCommand
// returns at most limit bytes of data and never waits for more output.
type QueryCommandOutputs interface {
	ReadCommand(ctx context.Context, id ids.CommandID, stream QueryStream, from int64, limit int) (QueryOutputChunk, error)
}

// QueryRunOutputs reads the saved output of one run of a session. It is
// exported for intake's assembly, whose adapter over agent implements it.
// ReadRun returns at most limit bytes of data and never waits for more output.
type QueryRunOutputs interface {
	ReadRun(ctx context.Context, run ids.RunID, stream QueryStream, from int64, limit int) (QueryOutputChunk, error)
}

// queryOutputIn is the body of query_output.
type queryOutputIn struct {
	Command  string `json:"command,omitempty" description:"The command whose output to read."`
	Run      string `json:"run,omitempty" description:"The run of a session whose output to read."`
	Log      bool   `json:"log,omitempty" description:"True to read the service log."`
	Stream   string `json:"stream,omitempty" description:"stdout (default) or stderr; not with log."`
	From     int64  `json:"from,omitempty" description:"Byte offset to start at, the next of the previous answer; not with log."`
	Position string `json:"position,omitempty" description:"Log only: the next_position of the previous answer; empty starts at the oldest record."`
	Since    string `json:"since,omitempty" description:"Log only: RFC 3339 time, inclusive."`
	Until    string `json:"until,omitempty" description:"Log only: RFC 3339 time, exclusive."`
	Module   string `json:"module,omitempty" description:"Log only: keep the records of this module."`
	Contains string `json:"contains,omitempty" description:"Log only: keep the records that contain this text, such as a run or command id."`
}

// queryOutputOut is the answer of query_output.
type queryOutputOut struct {
	Text string `json:"text"`
	// From is the offset Text starts at.
	From int64 `json:"from"`
	// Next is the offset to continue from.
	Next int64 `json:"next"`
	// Gaps lists the ranges without saved bytes.
	Gaps  []queryGapOut `json:"gaps"`
	Ended bool          `json:"ended"`
	// The fields below answer a log read, whose positions are text.
	Position     string `json:"position,omitempty"`
	NextPosition string `json:"next_position,omitempty"`
	// LogGap reports that records before Text were rolled away.
	LogGap bool `json:"log_gap,omitempty"`
	// Truncated reports that a record in Text was cut.
	Truncated bool `json:"truncated,omitempty"`
}

// queryGapOut is a range without saved bytes.
type queryGapOut struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

// queryOutputOperation declares query_output.
func queryOutputOperation() speedhttp.Operation[queryOutputIn, queryOutputOut] {
	return speedhttp.NewOperation[queryOutputIn, queryOutputOut](
		"query_output", http.MethodPost, "/api/tools/intake/query/output",
		"Read saved output",
		"Returns up to 32 KiB of the saved output of a command, of a run, or of the service log.",
		&speedhttp.RequestBody{MediaType: "application/json", Description: "The target and where to start.", Required: true},
		queryFailures(speedhttp.Response{
			Status: http.StatusOK, Description: "A piece of the output.",
			Body: &speedhttp.Body{MediaType: "application/json"},
		}),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "Read the saved output of a command (command), of one run of a session (run), or of the service log (log: true), " +
				"at most 32 KiB per call. Pass the next of the answer as from (next_position as position for the log) to read on; " +
				"ended tells that no more output will come.",
			ReadOnly:   new(true),
			Idempotent: new(true),
		}),
	)
}

// queryOutputHandler returns the handler of query_output over the three ports.
func queryOutputHandler(commands QueryCommandOutputs, runs QueryRunOutputs, log ServiceLog) func(context.Context, Caller, queryOutputIn) (queryOutputOut, error) {
	return func(ctx context.Context, _ Caller, in queryOutputIn) (queryOutputOut, error) {
		if err := in.check(); err != nil {
			return queryOutputOut{}, err
		}
		stream := QueryStream(in.Stream)
		if stream == "" {
			stream = QueryStdout
		}
		switch {
		case in.Log:
			return queryReadLog(ctx, log, in)
		case in.Command != "":
			id, err := ids.Parse[ids.CommandID](in.Command)
			if err != nil {
				return queryOutputOut{}, fmt.Errorf("%w: command: %w", ErrInvalidRequest, err)
			}
			chunk, err := commands.ReadCommand(ctx, id, stream, in.From, queryMaxOutput)
			return queryOutputAnswer(in.From, chunk, err, "exec", in.Command)
		default:
			id, err := ids.Parse[ids.RunID](in.Run)
			if err != nil {
				return queryOutputOut{}, fmt.Errorf("%w: run: %w", ErrInvalidRequest, err)
			}
			chunk, err := runs.ReadRun(ctx, id, stream, in.From, queryMaxOutput)
			return queryOutputAnswer(in.From, chunk, err, "agent", in.Run)
		}
	}
}

// check refuses an input that does not name exactly one target or that mixes
// the options of different targets.
func (in queryOutputIn) check() error {
	targets := 0
	for _, set := range []bool{in.Command != "", in.Run != "", in.Log} {
		if set {
			targets++
		}
	}
	if targets != 1 {
		return fmt.Errorf("%w: give exactly one of command, run and log", ErrInvalidRequest)
	}
	switch QueryStream(in.Stream) {
	case "", QueryStdout, QueryStderr:
	default:
		return fmt.Errorf("%w: stream %q is not stdout or stderr", ErrInvalidRequest, in.Stream)
	}
	logOnly := in.Position != "" || in.Since != "" || in.Until != "" || in.Module != "" || in.Contains != ""
	switch {
	case in.Log && (in.Stream != "" || in.From != 0):
		return fmt.Errorf("%w: stream and from do not apply to the log; use position", ErrInvalidRequest)
	case !in.Log && logOnly:
		return fmt.Errorf("%w: position, since, until, module and contains apply only to the log", ErrInvalidRequest)
	}
	return nil
}

// queryPortFailure maps the error of a port: an unknown target is a 404, a
// bad offset a 422, anything else a 502 naming module.
func queryPortFailure(module, target string, err error) error {
	switch {
	case errors.Is(err, ErrQueryNoSuchTarget):
		return speedhttp.Fault{Status: http.StatusNotFound, Type: queryProblemNotFound, Detail: fmt.Sprintf("no output of %s", target)}
	case errors.Is(err, ErrQueryBadOffset):
		return fmt.Errorf("%w: offset or position is not valid for this output", ErrInvalidRequest)
	}
	return queryModuleFailure(querykind.Descriptor{Module: module}, err)
}

// queryOutputAnswer bounds a chunk to queryMaxOutput bytes of data.
func queryOutputAnswer(from int64, chunk QueryOutputChunk, err error, module, target string) (queryOutputOut, error) {
	if err != nil {
		return queryOutputOut{}, queryPortFailure(module, target, err)
	}
	out := queryOutputOut{From: from, Next: chunk.Next, Gaps: []queryGapOut{}, Ended: chunk.Ended}
	var buf []byte
	lastEnd, lastLen := int64(-1), 0
	for _, it := range chunk.Items {
		if it.Gap != nil {
			out.Gaps = append(out.Gaps, queryGapOut{From: it.Gap.From, To: it.Gap.To})
			continue
		}
		room := queryMaxOutput - len(buf)
		data := it.Data
		if len(data) > room {
			data = data[:room]
			data = data[:len(data)-queryIncompleteTail(data)]
			buf = append(buf, data...)
			out.Next = it.Offset + int64(len(data))
			out.Ended = false
			lastEnd, lastLen = -1, 0
			break
		}
		buf = append(buf, data...)
		lastEnd, lastLen = it.Offset+int64(len(data)), len(data)
	}
	if !out.Ended && lastEnd == out.Next && len(buf) > 0 {
		if k := queryIncompleteTail(buf); k > 0 && k <= lastLen {
			buf = buf[:len(buf)-k]
			out.Next -= int64(k)
		}
	}
	out.Text = strings.ToValidUTF8(string(buf), "\uFFFD")
	return out, nil
}

// queryIncompleteTail returns how many bytes at the end of b begin a UTF-8
// sequence that is valid so far but not complete.
func queryIncompleteTail(b []byte) int {
	for k := 1; k < utf8.UTFMax && k <= len(b); k++ {
		if i := len(b) - k; utf8.RuneStart(b[i]) {
			if utf8.FullRune(b[i:]) {
				return 0
			}
			return k
		}
	}
	return 0
}

// queryReadLog answers a log read with at most queryMaxOutput bytes of records.
func queryReadLog(ctx context.Context, log ServiceLog, in queryOutputIn) (queryOutputOut, error) {
	req := QueryLogRequest{From: in.Position, Limit: queryMaxOutput, Module: in.Module, Contains: in.Contains}
	var err error
	if req.Since, err = queryParseTime("since", in.Since); err != nil {
		return queryOutputOut{}, err
	}
	if req.Until, err = queryParseTime("until", in.Until); err != nil {
		return queryOutputOut{}, err
	}
	page, err := log.Read(ctx, req)
	if err != nil {
		return queryOutputOut{}, queryPortFailure("host", "the service log", err)
	}
	out := queryOutputOut{Gaps: []queryGapOut{}, Position: in.Position, NextPosition: page.Next}
	var buf []byte
	consumed := true
	for i, it := range page.Items {
		if it.Gap {
			out.LogGap = true
			continue
		}
		room := queryMaxOutput - len(buf)
		if len(it.Record)+1 > room {
			if len(buf) > 0 {
				out.NextPosition, consumed = it.Position, false
				break
			}
			rec := it.Record[:min(len(it.Record), room-1)]
			buf = append(buf, rec[:len(rec)-queryIncompleteTail(rec)]...)
			buf = append(buf, '\n')
			out.Truncated = true
			consumed = false
			if i+1 < len(page.Items) {
				out.NextPosition = page.Items[i+1].Position
			}
			break
		}
		buf = append(buf, it.Record...)
		buf = append(buf, '\n')
		out.Truncated = out.Truncated || it.Truncated
	}
	out.Ended = page.AtEnd && consumed
	out.Text = strings.ToValidUTF8(string(buf), "\uFFFD")
	return out, nil
}

// queryParseTime reads an optional RFC 3339 time.
func queryParseTime(name, s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %s is not an RFC 3339 time", ErrInvalidRequest, name)
	}
	return t, nil
}
