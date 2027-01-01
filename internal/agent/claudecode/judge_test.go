package claudecode

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/money"
)

// gapMark in the lines given to summaryOf stands for a gap in the output.
const gapMark = "<gap>"

const (
	linePreSession = `{"type":"result","subtype":"error_during_execution","is_error":true,"num_turns":0,"modelUsage":{},"total_cost_usd":0,` +
		`"errors":["Timed out loading the organization's settings, which a session needs before it starts"]}`
	linePreSessionUsage = `{"type":"result","subtype":"error_during_execution","is_error":true,"num_turns":0,` +
		`"modelUsage":{"claude-haiku-5-5":{"inputTokens":0,"outputTokens":0,"cacheReadInputTokens":0,"cacheCreationInputTokens":0}},"total_cost_usd":0,"errors":["failed"]}`
	lineInterruptResult = `{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_tools",` +
		`"modelUsage":{"claude-haiku-5-5":{"inputTokens":2,"outputTokens":94,"cacheReadInputTokens":15191,"cacheCreationInputTokens":16109}},"total_cost_usd":0.00342091,` +
		`"errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=tool_use"]}`
	lineEmptyUsageSuccess = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","modelUsage":{},"total_cost_usd":0}`
	lineNullUsage         = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","modelUsage":null,"total_cost_usd":0.001}`
	lineEcho              = `{"type":"user","message":{"role":"user","content":"hi"},"isReplay":true}`
)

// apiErrorResult builds the result event of a turn that ended with an API
// error of the given status.
func apiErrorResult(status int) string {
	return fmt.Sprintf(`{"type":"result","subtype":"success","is_error":true,"terminal_reason":"api_error","api_error_status":%d,"modelUsage":{},"total_cost_usd":0}`, status)
}

// apiErrorTurn is a turn whose synthetic message carries code and whose result
// has the given status.
func apiErrorTurn(code string, status int) []string {
	return []string{lineInit, lineEcho, apiErrorLine(code, "null"), apiErrorResult(status)}
}

var (
	validFile   = ResultFile{Present: true, Result: &agent.Result{Kind: "done", Raw: json.RawMessage(`{"kind":"done"}`)}}
	invalidFile = ResultFile{Present: true, Problems: []string{"kind: missing", "replies: not an array"}}
	// flawedFile holds a result and problems, which makes it invalid.
	flawedFile  = ResultFile{Present: true, Result: validFile.Result, Problems: []string{"replies: unknown question"}}
	successTurn = []string{lineInit, lineEcho, lineAssistant, lineResult}
	resetAt     = time.Unix(1798912345, 0).UTC()
)

func exitCode(n int) *int { return &n }

// withDeepflowConnected returns s with deepflow's MCP server connected in its
// first init event. The samples were recorded without a deepflow MCP server
// configured, so their init events list no MCP server.
func withDeepflowConnected(s Summary) Summary {
	s.FirstMCPServers = []MCPServer{{Name: agent.MCPServerName, Status: "connected"}}
	return s
}

// summaryOf feeds lines to a new Follower, with gapMark as a gap, and returns
// its summary.
func summaryOf(t *testing.T, lines ...string) Summary {
	t.Helper()
	f := NewFollower()
	for _, l := range lines {
		if l == gapMark {
			f.Gap()
			continue
		}
		feed(t, f, l)
	}
	return f.Summary()
}

func concat(parts ...[]string) []string {
	var all []string
	for _, p := range parts {
		all = append(all, p...)
	}
	return all
}

// checkOutcome compares the outcome's kind, result, reset time and lost flag
// with want's, and requires one problem per entry of problems, each containing
// that entry.
func checkOutcome(t *testing.T, name string, got, want agent.Outcome, problems ...string) {
	t.Helper()
	if got.Kind != want.Kind || got.Result != want.Result || !got.ResetAt.Equal(want.ResetAt) ||
		got.NeverConfirmedStarted != want.NeverConfirmedStarted || got.SessionNotBegun != want.SessionNotBegun {
		t.Errorf("%s: got %+v, want %+v", name, got, want)
	}
	if len(got.Problems) != len(problems) {
		t.Errorf("%s: problems %q, want %d containing %q", name, got.Problems, len(problems), problems)
		return
	}
	for i, p := range problems {
		if !strings.Contains(got.Problems[i], p) || strings.Contains(got.Problems[i], "\n") {
			t.Errorf("%s: problem %d is %q, want one line containing %q", name, i, got.Problems[i], p)
		}
	}
}

// TestJudgeOutcomeTable checks each row of the outcome table and the
// precedence between adjacent rows.
func TestJudgeOutcomeTable(t *testing.T) {
	rateLimited := concat([]string{rateLimitLine(window("five_hour", "rejected", resetAt.Unix()))}, apiErrorTurn("rate_limit", 429))
	for _, tc := range []struct {
		name     string
		facts    Facts
		want     agent.Outcome
		problems []string
	}{
		{
			name:  "stopped by interrupt",
			facts: Facts{StopRequested: true, ExitCode: exitCode(1), Stream: summaryOf(t, lineInit, lineEcho, lineInterruptResult), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeStopped},
		},
		{
			name:  "stopped with a valid result file",
			facts: Facts{StopRequested: true, ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true, ResultFile: validFile},
			want:  agent.Outcome{Kind: agent.OutcomeStopped, Result: validFile.Result},
		},
		{
			name:  "stopped with an invalid result file",
			facts: Facts{StopRequested: true, ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true, ResultFile: flawedFile},
			want:  agent.Outcome{Kind: agent.OutcomeStopped},
		},
		{
			name:  "lost",
			facts: Facts{Lost: true, NeverConfirmedStarted: true, Stream: summaryOf(t, lineInit, lineEcho), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeLost, NeverConfirmedStarted: true},
		},
		{
			name:  "login expired",
			facts: Facts{ExitCode: exitCode(1), Stream: summaryOf(t, apiErrorTurn("authentication_failed", 401)...), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeLoginExpired},
		},
		{
			name:  "rate limited",
			facts: Facts{ExitCode: exitCode(1), Stream: summaryOf(t, rateLimited...), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeRateLimited, ResetAt: resetAt},
		},
		{
			name:  "server error",
			facts: Facts{ExitCode: exitCode(1), Stream: summaryOf(t, apiErrorTurn("server_error", 529)...), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeServerError},
		},
		{
			name:     "no result before the session began",
			facts:    Facts{ExitCode: exitCode(1), Stream: summaryOf(t, linePreSession)},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult, SessionNotBegun: true},
			problems: []string{"before the session began: \"Timed out loading"},
		},
		{
			name:     "no result file",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{"no result file"},
		},
		{
			name:     "error result with another code",
			facts:    Facts{ExitCode: exitCode(1), Stream: summaryOf(t, apiErrorTurn("invalid_request", 400)...), TranscriptExists: true, ResultFile: validFile},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{`error result: subtype "success", terminal reason "api_error", API error "invalid_request", status 400`},
		},
		{
			name:     "no result event in the last turn",
			facts:    Facts{ExitCode: exitCode(137), Stream: summaryOf(t, lineInit, lineEcho, lineAssistant), TranscriptExists: true, ResultFile: validFile},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{"no result event; the command exited with code 137"},
		},
		{
			name:     "a later turn without a result event",
			facts:    Facts{Stream: summaryOf(t, concat(successTurn, []string{lineEcho, lineAssistant})...), TranscriptExists: true},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{"no result event; the command ended without an exit code", "no result file"},
		},
		{
			name:     "invalid result",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true, ResultFile: invalidFile},
			want:     agent.Outcome{Kind: agent.OutcomeInvalidResult},
			problems: invalidFile.Problems,
		},
		{
			name:     "present file without a result or problems",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true, ResultFile: ResultFile{Present: true}},
			want:     agent.Outcome{Kind: agent.OutcomeInvalidResult},
			problems: []string{"no validated result"},
		},
		{
			name:  "valid result",
			facts: Facts{ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true, ResultFile: validFile},
			want:  agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result},
		},
		{
			name:  "stop over lost",
			facts: Facts{StopRequested: true, Lost: true, NeverConfirmedStarted: true, Stream: summaryOf(t, lineInit), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeStopped},
		},
		{
			name:  "lost over an API error",
			facts: Facts{Lost: true, Stream: summaryOf(t, apiErrorTurn("authentication_failed", 401)...), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeLost},
		},
		{
			name:  "API error over the result file",
			facts: Facts{ExitCode: exitCode(1), Stream: summaryOf(t, apiErrorTurn("authentication_failed", 401)...), TranscriptExists: true, ResultFile: validFile},
			want:  agent.Outcome{Kind: agent.OutcomeLoginExpired},
		},
		{
			name: "invalid over valid",
			facts: Facts{
				ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), TranscriptExists: true,
				ResultFile: flawedFile,
			},
			want:     agent.Outcome{Kind: agent.OutcomeInvalidResult},
			problems: []string{"replies: unknown question"},
		},
	} {
		checkOutcome(t, tc.name, Judge(tc.facts), tc.want, tc.problems...)
	}
}

// TestJudgeMCPNotConnected checks that a first init event without a connected
// deepflow MCP server gives no result with that one problem, after the stopped
// and lost rows and ahead of the API error rows and the result file.
func TestJudgeMCPNotConnected(t *testing.T) {
	const failed, absent = `lists the "deepflow" MCP server with status "failed"`, `lists no "deepflow" MCP server`
	failedTurn := []string{initLine(serverFailed), lineEcho, lineAssistant, lineResult}
	authTurn := []string{initLine(serverFailed), lineEcho, apiErrorLine("authentication_failed", "null"), apiErrorResult(401)}
	for _, tc := range []struct {
		name     string
		facts    Facts
		want     agent.Outcome
		problems []string
	}{
		{
			name:     "not connected",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, failedTurn...), TranscriptExists: true},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{failed},
		},
		{
			name:     "over a valid result file",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, failedTurn...), TranscriptExists: true, ResultFile: validFile},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{failed},
		},
		{
			name:     "absent, over a valid result file",
			facts:    Facts{ExitCode: exitCode(0), Stream: summaryOf(t, initLine(), lineEcho, lineAssistant, lineResult), TranscriptExists: true, ResultFile: validFile},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{absent},
		},
		{
			name:     "over an authentication failure",
			facts:    Facts{ExitCode: exitCode(1), Stream: summaryOf(t, authTurn...), TranscriptExists: true, ResultFile: validFile},
			want:     agent.Outcome{Kind: agent.OutcomeNoResult},
			problems: []string{failed},
		},
		{
			name:  "stopped first",
			facts: Facts{StopRequested: true, ExitCode: exitCode(0), Stream: summaryOf(t, failedTurn...), TranscriptExists: true, ResultFile: validFile},
			want:  agent.Outcome{Kind: agent.OutcomeStopped, Result: validFile.Result},
		},
		{
			name:  "lost first",
			facts: Facts{Lost: true, Stream: summaryOf(t, initLine(serverFailed), lineEcho), TranscriptExists: true},
			want:  agent.Outcome{Kind: agent.OutcomeLost},
		},
		{
			name: "a later init not connected",
			facts: Facts{
				ExitCode: exitCode(0), Stream: summaryOf(t, concat(successTurn, failedTurn)...), TranscriptExists: true,
				ResultFile: validFile,
			},
			want: agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result},
		},
	} {
		checkOutcome(t, tc.name, Judge(tc.facts), tc.want, tc.problems...)
	}
}

// TestJudgeRunEndsInLateTurn checks that a run ending after a later turn's
// init and before its result has no result even with a valid result file,
// while its end value is that of its last result event.
func TestJudgeRunEndsInLateTurn(t *testing.T) {
	s := summaryOf(t, concat(successTurn, []string{lineInit})...)
	o := Judge(Facts{ExitCode: exitCode(0), Stream: s, TranscriptExists: true, ResultFile: validFile})
	checkOutcome(t, "init after the last result", o, agent.Outcome{Kind: agent.OutcomeNoResult},
		"the last turn has no result event; the command exited with code 0")
	if got, want := EndValue(s), haikuUsage(3, 5, 7, 11, 1000); !reflect.DeepEqual(got, want) {
		t.Errorf("end value %+v, want %+v", got, want)
	}
}

// TestJudgeSamples checks the outcome of every sample with its exit code, a
// stop requested for the stop, interrupt and signalled-by-request samples,
// and a valid result file for runs whose last result is a success, judged
// with deepflow's MCP server connected; as recorded, every sample that has an
// init event and no requested stop has no result because the server is
// missing.
func TestJudgeSamples(t *testing.T) {
	stopped := map[string]bool{
		"stop-message-during-bash.jsonl": true, "stop-message-during-subagent.jsonl": true,
		"interrupt-during-bash.jsonl": true, "interrupt-during-text.jsonl": true, "interrupt-during-subagent.jsonl": true,
		"sigterm-during-bash.jsonl": true, "sigkill-during-bash.jsonl": true,
	}
	want := map[string]agent.OutcomeKind{
		"error-authentication-failed.jsonl": agent.OutcomeLoginExpired,
		"error-rate-limit-no-reset.jsonl":   agent.OutcomeRateLimited,
		"error-rate-limit-with-reset.jsonl": agent.OutcomeRateLimited,
		"error-server-error-500.jsonl":      agent.OutcomeServerError,
		"error-overloaded-529.jsonl":        agent.OutcomeServerError,
		// Parse errors on standard input and signals nobody requested.
		"stdin-unparsable-line.jsonl":             agent.OutcomeNoResult,
		"stdin-partial-line-then-full-line.jsonl": agent.OutcomeNoResult,
		"usage-session-c-run2-sigterm.jsonl":      agent.OutcomeNoResult,
		"usage-session-k-run2-sigkill.jsonl":      agent.OutcomeNoResult,
		"sigkill-with-queued-message.jsonl":       agent.OutcomeNoResult,
		"sigterm-with-queued-message.jsonl":       agent.OutcomeNoResult,
	}
	for file := range stopped {
		want[file] = agent.OutcomeStopped
	}
	missingMCP := 0
	for _, s := range loadManifest(t) {
		sum := replaySample(t, s.File).f.Summary()
		f := Facts{StopRequested: stopped[s.File], ExitCode: s.Exit.Code, Stream: sum, TranscriptExists: true}
		success := sum.LastResult != nil && !sum.LastResult.IsError && sum.LastResult.Subtype == "success"
		if success {
			f.ResultFile = validFile
		}
		if sum.Inits > 0 && !stopped[s.File] {
			missingMCP++
			checkOutcome(t, s.File+" as recorded", Judge(f), agent.Outcome{Kind: agent.OutcomeNoResult}, `lists no "deepflow" MCP server`)
		}
		f.Stream = withDeepflowConnected(sum)
		o := Judge(f)
		w, ok := want[s.File]
		if !ok {
			w = agent.OutcomeValidResult
		}
		if o.Kind != w {
			t.Errorf("%s: outcome %s %q, want %s", s.File, o.Kind, o.Problems, w)
		}
		if withResult := o.Result != nil; withResult != (success && (w == agent.OutcomeValidResult || w == agent.OutcomeStopped)) {
			t.Errorf("%s: result set %v with a success result %v", s.File, withResult, success)
		}
		if !o.ResetAt.IsZero() {
			t.Errorf("%s: reset time %v from a sample with no exhausted window", s.File, o.ResetAt)
		}
	}
	if missingMCP == 0 {
		t.Error("no sample judged as recorded")
	}
}

// TestJudgePreSessionFailure checks the row for Claude Code failing before the
// session record existed, and that each of its conditions is needed.
func TestJudgePreSessionFailure(t *testing.T) {
	pre := Facts{ExitCode: exitCode(1), Stream: summaryOf(t, linePreSession)}
	o := Judge(pre)
	checkOutcome(t, "pre-session", o, agent.Outcome{Kind: agent.OutcomeNoResult, SessionNotBegun: true},
		`Claude Code failed before the session began: "Timed out loading the organization's settings, which a session needs before it starts"`)

	withTranscript := pre
	withTranscript.TranscriptExists = true
	checkOutcome(t, "with a transcript", Judge(withTranscript), agent.Outcome{Kind: agent.OutcomeNoResult},
		`error result: subtype "error_during_execution": "Timed out`, "no result file")

	otherExit := pre
	otherExit.ExitCode = exitCode(143)
	checkOutcome(t, "exit 143", Judge(otherExit), agent.Outcome{Kind: agent.OutcomeNoResult, SessionNotBegun: true},
		`error result: subtype "error_during_execution"`, "no result file")

	withReason := Facts{ExitCode: exitCode(1), Stream: summaryOf(t, lineInit, lineEcho, lineInterruptResult)}
	checkOutcome(t, "terminal reason", Judge(withReason), agent.Outcome{Kind: agent.OutcomeNoResult, SessionNotBegun: true},
		`terminal reason "aborted_tools"`, "no result file")

	long := Facts{ExitCode: exitCode(1), Stream: summaryOf(t,
		`{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["`+strings.Repeat("é", 150)+`","second\nline"]}`)}
	p := Judge(long).Problems
	if len(p) != 1 || !strings.HasSuffix(p[0], `..."`) || len(p[0]) > len("Claude Code failed before the session began: ")+maxQuote+len(`"..."`) || !utf8.ValidString(p[0]) {
		t.Errorf("long errors text: %q", p)
	}
	short := Facts{ExitCode: exitCode(1), Stream: summaryOf(t, `{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["a","b\nc"]}`)}
	if p := Judge(short).Problems; len(p) != 1 || !strings.HasSuffix(p[0], `: "a; b\nc"`) {
		t.Errorf("errors text with a newline: %q", p)
	}
}

// TestJudgeLastTurnInGap checks that a last turn in a gap is judged by the
// transcript's facts and the result file, not by the stream before the gap.
func TestJudgeLastTurnInGap(t *testing.T) {
	rateLimitedBefore := concat([]string{rateLimitLine(window("seven_day", "rejected", resetAt.Unix()))}, successTurn, []string{gapMark})
	authBefore := concat(apiErrorTurn("authentication_failed", 401), []string{gapMark})
	successThenGap := concat(successTurn, []string{gapMark})
	for _, tc := range []struct {
		name       string
		lines      []string
		transcript *TranscriptTurn
		file       ResultFile
		want       agent.Outcome
		problems   []string
	}{
		{
			name: "transcript error code", lines: rateLimitedBefore, transcript: &TranscriptTurn{ErrorCode: "rate_limit"}, file: validFile,
			want: agent.Outcome{Kind: agent.OutcomeRateLimited, ResetAt: resetAt},
		},
		{
			name: "stream code before the gap ignored", lines: authBefore, transcript: &TranscriptTurn{Ended: true}, file: validFile,
			want: agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result},
		},
		{
			name: "normal end, invalid file", lines: successThenGap, transcript: &TranscriptTurn{Ended: true}, file: invalidFile,
			want: agent.Outcome{Kind: agent.OutcomeInvalidResult}, problems: invalidFile.Problems,
		},
		{
			name: "normal end, no file", lines: successThenGap, transcript: &TranscriptTurn{Ended: true},
			want: agent.Outcome{Kind: agent.OutcomeNoResult}, problems: []string{"no result file"},
		},
		{
			name: "no normal end", lines: successThenGap, transcript: &TranscriptTurn{}, file: validFile,
			want: agent.Outcome{Kind: agent.OutcomeNoResult}, problems: []string{"gap of the saved output"},
		},
		{
			name: "no transcript facts", lines: []string{gapMark}, file: validFile,
			want: agent.Outcome{Kind: agent.OutcomeNoResult}, problems: []string{"gap of the saved output"},
		},
		{
			name: "transcript shows another error", lines: authBefore, transcript: &TranscriptTurn{ErrorCode: "invalid_request"},
			want: agent.Outcome{Kind: agent.OutcomeNoResult}, problems: []string{`API error "invalid_request"`, "no result file"},
		},
		{
			name: "result after the gap", lines: []string{lineInit, lineEcho, gapMark, lineAssistant, lineResult}, file: validFile,
			want: agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result},
		},
	} {
		f := Facts{ExitCode: exitCode(0), Stream: summaryOf(t, tc.lines...), Transcript: tc.transcript, TranscriptExists: true, ResultFile: tc.file}
		checkOutcome(t, tc.name, Judge(f), tc.want, tc.problems...)
	}
}

// TestJudgeAPIStatusFallback checks that api_error_status decides the API
// error rows only for the last turn's api_error result with no code seen.
func TestJudgeAPIStatusFallback(t *testing.T) {
	for _, tc := range []struct {
		name  string
		lines []string
		want  agent.OutcomeKind
	}{
		{"401", []string{lineInit, lineEcho, apiErrorResult(401)}, agent.OutcomeLoginExpired},
		{"429", []string{lineInit, lineEcho, apiErrorResult(429)}, agent.OutcomeRateLimited},
		{"500", []string{lineInit, lineEcho, apiErrorResult(500)}, agent.OutcomeServerError},
		{"529", []string{lineInit, lineEcho, apiErrorResult(529)}, agent.OutcomeServerError},
		{"599", []string{lineInit, lineEcho, apiErrorResult(599)}, agent.OutcomeServerError},
		{"400", []string{lineInit, lineEcho, apiErrorResult(400)}, agent.OutcomeNoResult},
		{"600", []string{lineInit, lineEcho, apiErrorResult(600)}, agent.OutcomeNoResult},
		{"code seen", apiErrorTurn("invalid_request", 429), agent.OutcomeNoResult},
		{"subagent code ignored", []string{lineInit, lineEcho, apiErrorLine("invalid_request", `"toolu_1"`), apiErrorResult(429)}, agent.OutcomeRateLimited},
		{"not api_error", []string{
			lineInit, lineEcho,
			`{"type":"result","subtype":"success","is_error":true,"api_error_status":429,"modelUsage":{},"total_cost_usd":0}`,
		}, agent.OutcomeNoResult},
		{"later turn running", []string{lineInit, lineEcho, apiErrorResult(401), lineEcho, lineAssistant}, agent.OutcomeNoResult},
		{"last turn in a gap", []string{lineInit, lineEcho, apiErrorResult(401), gapMark}, agent.OutcomeNoResult},
	} {
		f := Facts{ExitCode: exitCode(1), Stream: summaryOf(t, tc.lines...), TranscriptExists: true, ResultFile: validFile}
		if o := Judge(f); o.Kind != tc.want {
			t.Errorf("%s: outcome %s %q, want %s", tc.name, o.Kind, o.Problems, tc.want)
		}
	}
}

// TestJudgeSessionNotBegun checks that every outcome says whether a transcript
// existed when the run ended.
func TestJudgeSessionNotBegun(t *testing.T) {
	for _, f := range []Facts{
		{ExitCode: exitCode(0), Stream: summaryOf(t, successTurn...), ResultFile: validFile},
		{Lost: true, Stream: summaryOf(t, lineInit)},
		{StopRequested: true},
		{ExitCode: exitCode(1)},
	} {
		if o := Judge(f); !o.SessionNotBegun {
			t.Errorf("%s without a transcript: SessionNotBegun false", o.Kind)
		}
		f.TranscriptExists = true
		if o := Judge(f); o.SessionNotBegun {
			t.Errorf("%s with a transcript: SessionNotBegun true", o.Kind)
		}
	}
}

// TestJudgeUnconfirmedUserMessages checks that the outcome lists the pending
// user messages in write order and no other pending message.
func TestJudgeUnconfirmedUserMessages(t *testing.T) {
	sum := replaySample(t, "sigkill-with-queued-message.jsonl").f.Summary()
	o := Judge(Facts{StopRequested: true, ExitCode: exitCode(137), Stream: sum, TranscriptExists: true})
	if o.Kind != agent.OutcomeStopped || !reflect.DeepEqual(o.UnconfirmedMessages, []agent.MessageID{"m1"}) {
		t.Errorf("sigkill-with-queued-message: %s unconfirmed %q, want stopped [m1]", o.Kind, o.UnconfirmedMessages)
	}

	f := NewFollower()
	f.Wrote(pendingMsg("first", agent.PurposeFirstInput, true))
	f.Wrote(pendingMsg("u1", agent.PurposeUser, false))
	f.Wrote(pendingMsg("stop", agent.PurposeStop, false))
	f.Wrote(pendingMsg("u2", agent.PurposeUser, true))
	o = Judge(Facts{ExitCode: exitCode(1), Stream: f.Summary(), TranscriptExists: true})
	if !reflect.DeepEqual(o.UnconfirmedMessages, []agent.MessageID{"u1", "u2"}) {
		t.Errorf("unconfirmed %q, want [u1 u2]", o.UnconfirmedMessages)
	}

	r := replaySample(t, "stdin-three-messages.jsonl")
	if o := Judge(Facts{ExitCode: exitCode(0), Stream: r.f.Summary(), TranscriptExists: true, ResultFile: validFile}); o.UnconfirmedMessages != nil {
		t.Errorf("stdin-three-messages: unconfirmed %q, want none", o.UnconfirmedMessages)
	}
}

// TestJudgeSuccessThenNonZeroExit checks that a non-zero exit after the last
// turn's success result is judged by the result file.
func TestJudgeSuccessThenNonZeroExit(t *testing.T) {
	const file = "stdin-partial-line-mid-turn-then-close.jsonl"
	s := sampleEntry(t, file)
	if s.Exit.Code == nil || *s.Exit.Code != 1 {
		t.Fatalf("%s exit %v, want 1", file, s.Exit.Code)
	}
	sum := withDeepflowConnected(replaySample(t, file).f.Summary())
	for _, tc := range []struct {
		file     ResultFile
		want     agent.Outcome
		problems []string
	}{
		{validFile, agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result}, nil},
		{invalidFile, agent.Outcome{Kind: agent.OutcomeInvalidResult}, invalidFile.Problems},
		{ResultFile{}, agent.Outcome{Kind: agent.OutcomeNoResult}, []string{"no result file"}},
	} {
		o := Judge(Facts{ExitCode: s.Exit.Code, Stream: sum, TranscriptExists: true, ResultFile: tc.file})
		checkOutcome(t, fmt.Sprintf("%s with file %+v", file, tc.file), o, tc.want, tc.problems...)
	}
}

func haikuUsage(in, out, read, write, cost int64) *agent.Usage {
	return &agent.Usage{
		Models: []agent.ModelUsage{{Model: "claude-haiku-5-5", Tokens: agent.Tokens{Input: in, Output: out, CacheRead: read, CacheWrite: write}}},
		Cost:   money.MicroUSD(cost),
	}
}

// TestEndValueFromLastResult checks that the end value is the last result
// event's cumulative usage and belongs to the caller.
func TestEndValueFromLastResult(t *testing.T) {
	for _, tc := range []struct {
		file string
		want *agent.Usage
	}{
		{"usage-session-a-run2-resume.jsonl", haikuUsage(8, 229, 109473, 16448, 4500)},
		{"usage-background-subagent.jsonl", haikuUsage(12, 832, 101148, 40744, 7856)},
		{"stdin-partial-line-mid-turn-then-close.jsonl", haikuUsage(4, 107, 46649, 16403, 3801)},
	} {
		s := replaySample(t, tc.file).f.Summary()
		got := EndValue(s)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: end value %+v, want %+v", tc.file, got, tc.want)
			continue
		}
		got.Models[0].Tokens.Input = -1
		if again := EndValue(s); !reflect.DeepEqual(again, tc.want) {
			t.Errorf("%s: changing the returned value changed the next one to %+v", tc.file, again)
		}
	}
	if got := EndValue(summaryOf(t, lineInit, lineEcho, lineEmptyUsageSuccess)); got == nil || len(got.Models) != 0 || got.Cost != 0 {
		t.Errorf("success with an empty modelUsage: %+v, want an empty value", got)
	}
}

// TestEndValueNoneForErrorShapes checks which result events give no end value
// and that an interrupted run keeps its value.
func TestEndValueNoneForErrorShapes(t *testing.T) {
	for name, s := range map[string]Summary{
		"no result":                   summaryOf(t, lineInit, lineEcho, lineAssistant),
		"pre-session":                 summaryOf(t, linePreSession),
		"pre-session with usage":      summaryOf(t, linePreSessionUsage),
		"error-authentication-failed": replaySample(t, "error-authentication-failed.jsonl").f.Summary(),
		"usage not decoded":           summaryOf(t, lineInit, lineEcho, lineNullUsage),
	} {
		if got := EndValue(s); got != nil {
			t.Errorf("%s: end value %+v, want none", name, got)
		}
	}
	if s := summaryOf(t, linePreSessionUsage); s.LastResult == nil || s.LastResult.Usage == nil || s.LastResult.EmptyModelUsage {
		t.Fatalf("pre-session with usage decodes as %+v", s.LastResult)
	}
	want := haikuUsage(2, 94, 15191, 16109, 3421)
	if got := EndValue(replaySample(t, "interrupt-during-bash.jsonl").f.Summary()); !reflect.DeepEqual(got, want) {
		t.Errorf("interrupt-during-bash: end value %+v, want %+v", got, want)
	}
	if got := EndValue(summaryOf(t, lineInit, lineEcho, lineInterruptResult)); !reflect.DeepEqual(got, want) {
		t.Errorf("constructed interrupt: end value %+v, want %+v", got, want)
	}
}

// TestEndValueNoneWhenLastTurnInGap checks that a gap after the last result
// event leaves no end value and a result after the gap gives one.
func TestEndValueNoneWhenLastTurnInGap(t *testing.T) {
	if got := EndValue(summaryOf(t, concat(successTurn, []string{gapMark})...)); got != nil {
		t.Errorf("gap after the result: end value %+v, want none", got)
	}
	if got := EndValue(summaryOf(t, gapMark)); got != nil {
		t.Errorf("gap and no result: end value %+v, want none", got)
	}
	want := haikuUsage(3, 5, 7, 11, 1000)
	if got := EndValue(summaryOf(t, lineInit, gapMark, lineAssistant, lineResult)); !reflect.DeepEqual(got, want) {
		t.Errorf("result after the gap: end value %+v, want %+v", got, want)
	}
}
