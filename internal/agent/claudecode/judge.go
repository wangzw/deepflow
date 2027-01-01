package claudecode

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
)

// TranscriptTurn is what the transcript shows about a run's last turn. Ended
// means it ended normally; ErrorCode is the error of Claude Code's synthetic
// API error message when the turn ended with one.
type TranscriptTurn struct {
	Ended     bool
	ErrorCode string
}

// ResultFile is the check of a run's result file. Present is false when the
// file does not exist. The file is valid when Result is set and Problems is
// empty.
type ResultFile struct {
	Present  bool
	Result   *agent.Result
	Problems []string
}

// Facts are what is known about a run once its command has ended.
type Facts struct {
	// StopRequested covers a requested stop, interrupt and termination.
	StopRequested bool
	// Lost means exec ended the command as lost or its sandbox was destroyed;
	// NeverConfirmedStarted is exec's statement that the command never
	// confirmed its start.
	Lost                  bool
	NeverConfirmedStarted bool
	// ExitCode is nil when the command has none.
	ExitCode *int
	// Stream is the Summary of the run's Follower after the last line.
	Stream Summary
	// Transcript is what the transcript shows about the last turn, nil when
	// nothing was read. It is used only when the stream's last turn fell in a
	// gap.
	Transcript *TranscriptTurn
	// TranscriptExists reports whether the session's transcript was on the
	// host when the run ended.
	TranscriptExists bool
	ResultFile       ResultFile
}

const (
	codeAuthenticationFailed = "authentication_failed"
	codeRateLimit            = "rate_limit"
	codeServerError          = "server_error"

	subtypeErrorDuringExecution = "error_during_execution"
	terminalAPIError            = "api_error"

	// maxQuote bounds the bytes of Claude Code's errors text quoted in a
	// problem.
	maxQuote = 200
)

// Judge returns the outcome of an ended run from the first row of the outcome
// table that f matches. SessionNotBegun is set when no transcript existed and
// UnconfirmedMessages lists the pending messages of purpose user in write
// order. Problems are English, one line each. Judge never returns not_started.
func Judge(f Facts) agent.Outcome {
	o := judgeKind(f)
	o.SessionNotBegun = !f.TranscriptExists
	for _, p := range f.Stream.Pending {
		if p.Purpose == agent.PurposeUser {
			o.UnconfirmedMessages = append(o.UnconfirmedMessages, p.ID)
		}
	}
	return o
}

// EndValue returns the cumulative usage of the run's last result event. It
// returns nil when there is no result event, the last turn fell in a gap, the
// usage did not decode, or the last result is an error that either has
// subtype error_during_execution and no terminal_reason or has an empty
// modelUsage. The returned value is the caller's.
func EndValue(s Summary) *agent.Usage {
	r := s.LastResult
	if r == nil || s.LastTurnInGap || r.Usage == nil || preSession(r) || r.IsError && r.EmptyModelUsage {
		return nil
	}
	u := *r.Usage
	u.Models = slices.Clone(u.Models)
	return &u
}

func judgeKind(f Facts) agent.Outcome {
	if f.StopRequested {
		o := agent.Outcome{Kind: agent.OutcomeStopped}
		if f.ResultFile.valid() {
			o.Result = f.ResultFile.Result
		}
		return o
	}
	if f.Lost {
		return agent.Outcome{Kind: agent.OutcomeLost, NeverConfirmedStarted: f.NeverConfirmedStarted}
	}
	if p := MCPStartFailure(f.Stream); p != "" {
		return noResult([]string{p})
	}
	code := lastTurnCode(f)
	switch code {
	case codeAuthenticationFailed:
		return agent.Outcome{Kind: agent.OutcomeLoginExpired}
	case codeRateLimit:
		return agent.Outcome{Kind: agent.OutcomeRateLimited, ResetAt: f.Stream.ResetAt}
	case codeServerError:
		return agent.Outcome{Kind: agent.OutcomeServerError}
	}
	if r := f.Stream.LastResult; preSession(r) && f.ExitCode != nil && *f.ExitCode == 1 && !f.TranscriptExists {
		return noResult([]string{"Claude Code failed before the session began" + quoteErrors(r.Errors)})
	}
	if problems := endProblems(f, code); len(problems) > 0 {
		return noResult(problems)
	}
	if !f.ResultFile.valid() {
		problems := slices.Clone(f.ResultFile.Problems)
		if len(problems) == 0 {
			problems = []string{"the result file has no validated result"}
		}
		return agent.Outcome{Kind: agent.OutcomeInvalidResult, Problems: problems}
	}
	return agent.Outcome{Kind: agent.OutcomeValidResult, Result: f.ResultFile.Result}
}

// lastTurnCode returns the last turn's API error code: the transcript's when
// the last turn fell in a gap, else the stream's, else one derived from
// api_error_status when the last turn's result has terminal_reason api_error.
func lastTurnCode(f Facts) string {
	s := f.Stream
	if s.LastTurnInGap {
		if f.Transcript == nil {
			return ""
		}
		return f.Transcript.ErrorCode
	}
	if s.APIError != "" {
		return s.APIError
	}
	r := s.LastResult
	if r == nil || s.turnRunning || r.TerminalReason != terminalAPIError {
		return ""
	}
	switch st := r.APIErrorStatus; {
	case st == 401:
		return codeAuthenticationFailed
	case st == 429:
		return codeRateLimit
	case st >= 500 && st <= 599:
		return codeServerError
	}
	return ""
}

// endProblems names why the run ended without a usable result: its last turn
// ended with an error or without a result event, or it wrote no result file.
func endProblems(f Facts, code string) []string {
	var problems []string
	s := f.Stream
	switch r := s.LastResult; {
	case s.LastTurnInGap:
		if code != "" {
			problems = append(problems, fmt.Sprintf("the transcript shows that the last turn ended with API error %q", code))
		} else if f.Transcript == nil || !f.Transcript.Ended {
			problems = append(problems, "the last turn fell in a gap of the saved output and the transcript does not show that it ended normally")
		}
	case r == nil || s.turnRunning:
		problems = append(problems, "the last turn has no result event; "+exitText(f.ExitCode))
	case r.IsError:
		problems = append(problems, errorResultText(r, code))
	}
	if !f.ResultFile.Present {
		problems = append(problems, "the run wrote no result file")
	}
	return problems
}

func noResult(problems []string) agent.Outcome {
	return agent.Outcome{Kind: agent.OutcomeNoResult, Problems: problems}
}

func (r ResultFile) valid() bool { return r.Present && r.Result != nil && len(r.Problems) == 0 }

func preSession(r *ResultEvent) bool {
	return r != nil && r.IsError && r.Subtype == subtypeErrorDuringExecution && r.TerminalReason == ""
}

func exitText(code *int) string {
	if code == nil {
		return "the command ended without an exit code"
	}
	return fmt.Sprintf("the command exited with code %d", *code)
}

func errorResultText(r *ResultEvent, code string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "the last turn ended with an error result: subtype %q", r.Subtype)
	if r.TerminalReason != "" {
		fmt.Fprintf(&b, ", terminal reason %q", r.TerminalReason)
	}
	if code != "" {
		fmt.Fprintf(&b, ", API error %q", code)
	}
	if r.APIErrorStatus != 0 {
		fmt.Fprintf(&b, ", status %d", r.APIErrorStatus)
	}
	b.WriteString(quoteErrors(r.Errors))
	return b.String()
}

// quoteErrors returns ": " and Claude Code's errors text joined, cut to
// maxQuote bytes at a character boundary and Go-quoted so that it stays on
// one line; empty when there is none.
func quoteErrors(errs []string) string {
	text := strings.Join(errs, "; ")
	if text == "" {
		return ""
	}
	if len(text) > maxQuote {
		cut := maxQuote
		for !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = text[:cut] + "..."
	}
	return fmt.Sprintf(": %q", text)
}
