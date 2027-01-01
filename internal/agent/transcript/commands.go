package transcript

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Commands is what a run's records say about the Bash commands it executed.
// Location is where the session's main record lies and Status whether the run's
// part and the records of its subagents were read; Reason says why for
// StatusUnreadable. List holds the commands ordered by At, then ToolUseID, and
// is empty unless Status is StatusRead.
type Commands struct {
	Location Location
	Status   Status
	Reason   string
	List     []agent.TranscriptCommand
}

const (
	toolBash  = "Bash"
	toolAgent = "Agent"

	denialRejected    = "user-rejected"
	denialInterrupted = "interrupted"

	textRejected    = "The user doesn't want to proceed with this tool use"
	textInterrupted = "[Tool call interrupted: the session ended before this call's result"
	textCutOff      = "This command was cut off: it was killed while Claude Code was shutting down"

	subagentPrefix = "agent-"
	metaSuffix     = ".meta.json"
	recordSuffix   = ".jsonl"
)

// ReadCommands returns the Bash commands of the run m selects in the main
// record of session, started in workDir, read through src; ctx goes to src
// unchanged. The commands are the Bash calls of the run's part, with an empty
// Executor, and those of every subagent the run spawned, with the subagent's
// identifier: a subagent whose meta file names an Agent call of the part or of
// the record of another subagent the run spawned. A call's result is the last
// tool result for it in the same record, anywhere in that record: success when
// it is not an error; unknown when it records an interrupt, the session ending
// before the result, or the command cut off at shutdown, and when there is no
// result; failure otherwise.
//
// Statuses are those of ReadRun. A subagent directory that cannot be listed, a
// subagent without a readable meta file naming a tool call, and a spawned
// subagent's record that cannot be read make the result StatusUnreadable, and
// so does a Bash call without an id or a timestamp. The error is ctx's, or
// wraps agent.ErrInvalidRequest for an invalid argument as in ReadRun.
func ReadCommands(ctx context.Context, src port.SessionRecords, workDir string, session ids.SessionID, m Mark) (Commands, error) {
	spawns := map[string]bool{}
	main := newRecordCalls("")
	scan, err := scanRun(ctx, src, workDir, session, m, func(e *entry, pos position) error {
		return main.add(e, pos == inPart, spawns)
	})
	if err != nil {
		return Commands{}, err
	}
	c := Commands{Location: scan.loc, Status: scan.status, Reason: scan.reason}
	if scan.status != StatusRead {
		return c, nil
	}
	dir := path.Join(path.Dir(scan.loc.Rel), string(session), "subagents")
	sub, err := readSubagents(ctx, src, dir, spawns)
	var ue *unreadableError
	switch {
	case errors.As(err, &ue):
		c.Status, c.Reason = StatusUnreadable, ue.Error()
		return c, nil
	case err != nil:
		return Commands{}, err
	}
	c.List = append(main.commands(), sub...)
	slices.SortStableFunc(c.List, func(a, b agent.TranscriptCommand) int {
		return cmp.Or(a.At.Compare(b.At), strings.Compare(a.ToolUseID, b.ToolUseID))
	})
	return c, nil
}

// recordCalls gathers the Bash calls of one record, made by executor, and the
// tool results the record holds.
type recordCalls struct {
	executor string
	calls    []agent.TranscriptCommand
	results  map[string]toolOutcome
}

// toolOutcome is a tool result with the denial kind of its entry.
type toolOutcome struct {
	isError bool
	denial  string
	text    string
}

func newRecordCalls(executor string) *recordCalls {
	return &recordCalls{executor: executor, results: map[string]toolOutcome{}}
}

// add takes e's tool results and, when e lies in the run's part, its Bash
// calls; the ids of its Agent calls go to spawns.
func (r *recordCalls) add(e *entry, inPart bool, spawns map[string]bool) error {
	for _, res := range e.toolResults {
		r.results[res.toolUseID] = toolOutcome{isError: res.isError, denial: e.toolDenialKind, text: res.text}
	}
	if !inPart {
		return nil
	}
	for _, u := range e.toolUses {
		switch {
		case u.name == toolAgent && u.id != "":
			spawns[u.id] = true
		case u.name != toolBash:
		case u.id == "":
			return e.malformed("Bash tool use without an id")
		case e.timestamp.IsZero():
			return e.malformed("Bash tool use without a timestamp")
		default:
			r.calls = append(r.calls, agent.TranscriptCommand{ToolUseID: u.id, Executor: r.executor, At: e.timestamp, Command: u.command})
		}
	}
	return nil
}

// commands returns the Bash calls with their results.
func (r *recordCalls) commands() []agent.TranscriptCommand {
	for i := range r.calls {
		r.calls[i].Result = agent.CommandUnknown
		if o, ok := r.results[r.calls[i].ToolUseID]; ok {
			r.calls[i].Result = o.result()
		}
	}
	return r.calls
}

func (o toolOutcome) result() agent.CommandResult {
	switch {
	case !o.isError:
		return agent.CommandSuccess
	case o.denial == denialRejected && strings.HasPrefix(o.text, textRejected),
		o.denial == denialInterrupted && strings.HasPrefix(o.text, textInterrupted),
		strings.Contains(o.text, textCutOff):
		return agent.CommandUnknown
	}
	return agent.CommandFailure
}

// readSubagents returns the Bash calls of the subagents in dir that the Agent
// calls in spawns started, directly or through another such subagent, whose
// Agent calls it adds to spawns. A missing dir holds no subagent. Every
// subagent's meta file is read. A failure is ctx's error or an
// *unreadableError.
func readSubagents(ctx context.Context, src port.SessionRecords, dir string, spawns map[string]bool) ([]agent.TranscriptCommand, error) {
	entries, err := src.ListSessionRecords(ctx, dir)
	switch {
	case errors.Is(err, port.ErrFileNotFound):
		return nil, nil
	case err != nil:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &unreadableError{rel: dir, problem: "cannot list: " + err.Error(), err: err}
	}
	hasMeta := map[string]bool{}
	for _, d := range entries {
		if id, meta, ok := subagentFile(d); ok {
			hasMeta[id] = hasMeta[id] || meta
		}
	}
	pending := slices.Sorted(maps.Keys(hasMeta))
	spawnedBy := make(map[string]string, len(pending))
	for _, id := range pending {
		rel := dir + "/" + subagentPrefix + id + metaSuffix
		if !hasMeta[id] {
			return nil, &unreadableError{rel: rel, problem: "missing, so the subagent cannot be attributed"}
		}
		if spawnedBy[id], err = readMeta(ctx, src, rel); err != nil {
			return nil, err
		}
	}
	var out []agent.TranscriptCommand
	for {
		var rest []string
		for _, id := range pending {
			if !spawns[spawnedBy[id]] {
				rest = append(rest, id)
				continue
			}
			calls := newRecordCalls(id)
			rel := dir + "/" + subagentPrefix + id + recordSuffix
			if err := readRecord(ctx, src, rel, func(e *entry) error { return calls.add(e, true, spawns) }); err != nil {
				return nil, err
			}
			out = append(out, calls.commands()...)
		}
		if len(rest) == len(pending) {
			return out, nil
		}
		pending = rest
	}
}

// subagentFile returns the subagent a file of a subagents directory belongs
// to and whether it is the subagent's meta file; ok is false for any other
// entry.
func subagentFile(d port.DirEntry) (id string, meta, ok bool) {
	name, found := strings.CutPrefix(d.Name, subagentPrefix)
	if d.Dir || !found {
		return "", false, false
	}
	if id, found = strings.CutSuffix(name, metaSuffix); found {
		return id, true, id != ""
	}
	id, found = strings.CutSuffix(name, recordSuffix)
	return id, false, found && id != ""
}

// readMeta returns the id of the tool call that spawned a subagent, from its
// meta file at rel. A failure is ctx's error or an *unreadableError.
func readMeta(ctx context.Context, src port.SessionRecords, rel string) (string, error) {
	fail := func(problem string, err error) (string, error) {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", &unreadableError{rel: rel, problem: problem, err: err}
	}
	rc, err := src.ReadSessionRecord(ctx, rel)
	if err != nil {
		return fail(err.Error(), err)
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, maxLine+1))
	switch {
	case err != nil:
		return fail(err.Error(), err)
	case len(data) > maxLine:
		return fail(fmt.Sprintf("longer than %d bytes", maxLine), nil)
	}
	if trimmed := bytes.TrimLeft(data, " \t\r\n"); len(trimmed) == 0 || trimmed[0] != '{' {
		return fail("not a JSON object", nil)
	}
	var meta struct {
		ToolUseID string `json:"toolUseId"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return fail(describe(err), nil)
	}
	if meta.ToolUseID == "" {
		return fail("field toolUseId is missing", nil)
	}
	return meta.ToolUseID, nil
}
