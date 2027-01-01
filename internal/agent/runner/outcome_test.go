package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// outcomeWorkDir is the work directory of the sessions of the outcome tests.
const outcomeWorkDir = "/srv/project"

// Output lines of the outcome tests besides those of line_test.go.
const (
	outResult2  = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","modelUsage":{"claude-haiku-5-5":{"inputTokens":30,"outputTokens":50,"cacheReadInputTokens":70,"cacheCreationInputTokens":110}},"total_cost_usd":0.002}`
	outAPIError = `{"type":"result","subtype":"success","is_error":true,"terminal_reason":"api_error","api_error_status":429,"modelUsage":{"claude-haiku-5-5":{"inputTokens":1,"outputTokens":1,"cacheReadInputTokens":1,"cacheCreationInputTokens":1}},"total_cost_usd":0.001}`
)

// Transcript entries that follow the run's first input.
const (
	trEnded     = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"done"}],"stop_reason":"end_turn"}}`
	trRateLimit = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"limit"}]},"isApiErrorMessage":true,"error":"rate_limit"}`
	trCost      = `{"type":"cost-state","totalCostUSD":0.004,"modelUsage":{"claude-haiku-5-5":{"inputTokens":13,"outputTokens":17,"cacheReadInputTokens":19,"cacheCreationInputTokens":23}}}`
)

// markStore also logs RecordOutcome in the exec fake's call log.
type markStore struct {
	*storeFake
	log *execFake
}

func (s markStore) RecordOutcome(ctx context.Context, in port.OutcomeInput) error {
	mark(ctx, s.log, "RecordOutcome")
	return s.storeFake.RecordOutcome(ctx, in)
}

// markCreds also logs Delete in the exec fake's call log.
type markCreds struct {
	*credFake
	log *execFake
}

func (c markCreds) Delete(ctx context.Context, id string, o credential.DeleteOptions) error {
	mark(ctx, c.log, "DeleteCredential")
	return c.credFake.Delete(ctx, id, o)
}

func mark(ctx context.Context, log *execFake, method string) {
	log.mu.Lock()
	defer log.mu.Unlock()
	_ = log.record(ctx, method)
}

// outcomeRig is a rig whose Runner marks RecordOutcome and credential
// deletions in the exec fake's call log and arms timers through timerClock.
// Its run belongs to a session with a work directory and a running sandbox,
// and has a token credential.
type outcomeRig struct {
	*rig
	kind    agent.SessionKind
	project ids.ProjectID
	run     port.BegunRun
	sandbox ids.SandboxID
	first   string
	cmd     ids.CommandID
	ended   chan struct{}
}

func newOutcomeRig(t *testing.T, kind agent.SessionKind) *outcomeRig {
	t.Helper()
	g := &outcomeRig{rig: newRig(t), kind: kind, project: ids.New[ids.ProjectID]()}
	cfg := g.config()
	cfg.Store = markStore{g.store, g.exec}
	cfg.Credentials = markCreds{g.creds, g.exec}
	cfg.Clock = timerClock{Manual: g.clock, log: g.exec}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	g.r = r
	t.Cleanup(func() { _ = r.Close() })
	g.begin(t, port.BeginRun{Session: ids.New[ids.SessionID](), New: &port.NewSession{
		Kind: kind, Owner: agent.Owner{Project: g.project, Item: ids.New[ids.ItemID]()},
		Launch: port.LaunchConfig{WorkDir: outcomeWorkDir},
	}})
	if g.sandbox, err = g.exec.CreateSandbox(g.ctx, port.SandboxSpec{Key: "sandbox-key", Session: g.run.Session}); err != nil {
		t.Fatal(err)
	}
	if err := g.store.SetSandbox(g.ctx, g.run.Session, g.sandbox); err != nil {
		t.Fatal(err)
	}
	return g
}

// begin registers a run as in says, with a fresh key and run id, and the run's
// token credential.
func (g *outcomeRig) begin(t *testing.T, in port.BeginRun) {
	t.Helper()
	in.Key, in.Run = ids.IdempotencyKey("key-"+ids.New[ids.RunID]()), ids.New[ids.RunID]()
	in.AllowedKinds, in.Message, in.FirstInput = []string{"work-item-report"}, "do the work", "first-input"
	b, err := g.store.BeginRun(g.ctx, in)
	if err != nil {
		t.Fatalf("BeginRun: %v", err)
	}
	g.run = b
	g.first = fmt.Sprintf("Read the message file at %s/.workflow/sessions/%s/%s/message.md and follow it.", outcomeWorkDir, b.Session, b.Run)
	if err := g.r.registerToken(g.ctx, b.Run, "run-token-value"); err != nil {
		t.Fatal(err)
	}
}

// resumeEnded ends the session with its run's outcome and registers a run
// that resumes it in mode.
func (g *outcomeRig) resumeEnded(t *testing.T, mode agent.EndedArchitectMode) {
	t.Helper()
	err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{
		Run: g.run.Run, Outcome: agent.Outcome{Kind: agent.OutcomeValidResult}, SessionAfter: agent.SessionEnded,
	})
	if err != nil {
		t.Fatal(err)
	}
	g.begin(t, port.BeginRun{Session: g.run.Session, EndedArchitect: mode})
}

// start starts the run's command and its processing line, whose end callback
// runs the end procedure and then closes g.ended.
func (g *outcomeRig) start(t *testing.T) {
	t.Helper()
	g.cmd, g.ended = ids.New[ids.CommandID](), make(chan struct{})
	g.exec.addCommand(g.cmd, port.CommandSpec{Run: g.run.Run})
	if err := g.store.RecordCommand(g.ctx, g.run.Run, g.cmd, ""); err != nil {
		t.Fatal(err)
	}
	run, first, ended := g.run.Run, g.first, g.ended
	spec := lineSpec{
		Run: run, Session: g.run.Session, Kind: g.kind, Command: g.cmd,
		First: port.Message{ID: "first-input", Purpose: agent.PurposeFirstInput, Text: first},
		End: func(ctx context.Context, f *claudecode.Follower) {
			g.r.endRun(ctx, run, first, f)
			close(ended)
		},
	}
	if !g.r.followRun(g.ctx, spec) {
		t.Fatal("followRun refused the run")
	}
}

// done returns the output of a run that did its work in one turn.
func (g *outcomeRig) done() []string {
	return []string{outInit, outEcho(claudecode.MessageUUID(g.run.Run, "first-input")), outAssistant, outResult}
}

func (g *outcomeRig) out(t *testing.T, lines ...string) {
	t.Helper()
	g.exec.appendOutput(t, g.cmd, agent.OutputStdout, strings.Join(lines, "\n")+"\n")
}

// transcript stores the session's main record: the run's first input, then
// entries.
func (g *outcomeRig) transcript(t *testing.T, entries ...string) {
	t.Helper()
	first, err := json.Marshal(map[string]any{"type": "user", "message": map[string]string{"role": "user", "content": g.first}})
	if err != nil {
		t.Fatal(err)
	}
	data := strings.Join(append([]string{string(first)}, entries...), "\n") + "\n"
	g.files[transcript.Path(outcomeWorkDir, g.run.Session)] = &fstest.MapFile{Data: []byte(data)}
}

func (g *outcomeRig) resultRef() port.FileRef {
	return port.FileRef{Project: g.project, Path: fmt.Sprintf(".workflow/sessions/%s/%s/%s", g.run.Session, g.run.Run, results.ResultFile)}
}

// validResult stores a result file the results fake accepts.
func (g *outcomeRig) validResult() {
	g.exec.putFile(g.resultRef(), []byte(`{"kind":"work-item-report"}`))
	g.results.scriptValidations(validation{result: agent.Result{Kind: "work-item-report"}})
}

// exit ends the command and returns the outcome the end procedure recorded.
func (g *outcomeRig) exit(t *testing.T, reason port.EndReason, code *int) port.OutcomeInput {
	t.Helper()
	g.exec.endCommand(t, g.cmd, reason, code)
	return g.outcome(t)
}

// outcome waits for the end procedure and returns the outcome it recorded.
func (g *outcomeRig) outcome(t *testing.T) port.OutcomeInput {
	t.Helper()
	receive(t, "the end procedure", g.ended)
	rec, _ := g.store.runOf(g.run.Run)
	if rec.outcome == nil {
		t.Fatal("no outcome recorded")
	}
	return *rec.outcome
}

// timers waits until n timers were armed.
func (g *outcomeRig) timers(t *testing.T, n int) {
	t.Helper()
	g.exec.await(t, fmt.Sprintf("%d timers", n), func() bool { return countLocked(&g.exec.recorder, "NewTimer") >= n })
}

// steps returns the outcome, credential and sandbox steps in call order.
func (g *outcomeRig) steps() []string {
	var out []string
	for _, m := range g.exec.methods() {
		switch m {
		case "RecordOutcome", "DeleteCredential", "SuspendSandbox", "DestroySandbox":
			out = append(out, m)
		}
	}
	return out
}

func checkSteps(t *testing.T, g *outcomeRig, want ...string) {
	t.Helper()
	if got := g.steps(); !slices.Equal(got, want) {
		t.Errorf("steps %v, want %v", got, want)
	}
}

func exitCode(n int) *int { return &n }

// inputTokens returns the input tokens of u's first model, -1 for nil.
func inputTokens(u *agent.Usage) int64 {
	if u == nil || len(u.Models) == 0 {
		return -1
	}
	return u.Models[0].Tokens.Input
}

// TestOutcomeAfterExitOnly checks that neither the result event nor the
// close of stdin records the outcome or deletes the token credential; both
// follow the command's end, in that order.
func TestOutcomeAfterExitOnly(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.start(t)
	g.out(t, g.done()...)
	g.exec.await(t, "the close of stdin", func() bool {
		return slices.ContainsFunc(g.exec.commands[g.cmd].stdin, func(c inputCall) bool { return c.Data == nil })
	})
	if s, n := g.steps(), g.creds.names(testTenant); len(s) != 0 || len(n) != 1 {
		t.Errorf("steps %v and credentials %v while the command runs", s, n)
	}
	g.exit(t, port.EndExited, exitCode(0))
	checkSteps(t, g, "RecordOutcome", "DeleteCredential", "SuspendSandbox")
	if n := g.creds.names(testTenant); len(n) != 0 {
		t.Errorf("credentials %v after the outcome", n)
	}
}

// TestOutcomeUsesLastResult checks that the last result event decides the
// outcome and gives the end value and that the model is the init event's.
func TestOutcomeUsesLastResult(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.validResult()
	g.start(t)
	g.out(t, outInit, outEcho(claudecode.MessageUUID(g.run.Run, "first-input")), outAPIError, outAssistant, outResult2)
	in := g.exit(t, port.EndExited, exitCode(0))
	if in.Outcome.Kind != agent.OutcomeValidResult || inputTokens(in.Cumulative) != 30 || in.Model != "claude-haiku-5-5" {
		t.Errorf("outcome %+v, cumulative %+v, model %q; want valid_result, the last result's usage, the init's model",
			in.Outcome, in.Cumulative, in.Model)
	}
}

// TestOutcomeEndValueFromTranscript checks the end value of a run without a
// result event: the transcript's cumulative record, else not_left, or
// unreadable; and not_left for a run without a command.
func TestOutcomeEndValueFromTranscript(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []string
		inputs  int64
		missing port.EndValueMissing
	}{
		{"cumulative record", []string{trCost}, 13, ""},
		{"no cumulative record", []string{trEnded}, -1, port.EndValueNotLeft},
		{"no record", nil, -1, port.EndValueNotLeft},
		{"unreadable", []string{"not json"}, -1, port.EndValueUnreadable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.entries != nil {
				g.transcript(t, tc.entries...)
			}
			g.start(t)
			g.out(t, outInit, outEcho(claudecode.MessageUUID(g.run.Run, "first-input")), outAssistant)
			in := g.exit(t, port.EndExited, exitCode(1))
			if inputTokens(in.Cumulative) != tc.inputs || in.EndValueMissing != tc.missing {
				t.Errorf("cumulative %+v, missing %q; want input tokens %d, missing %q", in.Cumulative, in.EndValueMissing, tc.inputs, tc.missing)
			}
		})
	}
	t.Run("no command", func(t *testing.T) {
		g := newOutcomeRig(t, agent.KindEngineer)
		g.transcript(t, trCost)
		if _, err := g.store.RecordStop(g.ctx, g.run.Run, port.StopLevelStop, g.clock.Now()); err != nil {
			t.Fatal(err)
		}
		g.r.endRun(g.ctx, g.run.Run, g.first, nil)
		rec, _ := g.store.runOf(g.run.Run)
		if rec.outcome == nil {
			t.Fatal("no outcome recorded")
		}
		in := *rec.outcome
		if in.Outcome.Kind != agent.OutcomeStopped || in.Cumulative != nil || in.EndValueMissing != port.EndValueNotLeft {
			t.Errorf("outcome %+v, cumulative %+v, missing %q; want stopped and not_left", in.Outcome, in.Cumulative, in.EndValueMissing)
		}
		if n := len(g.exec.callsOf("Command")) + len(g.exec.callsOf("ReadFile")); n != 0 {
			t.Errorf("%d command or file reads for a run without a command", n)
		}
		if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxSuspended {
			t.Errorf("sandbox %s, want suspended", st)
		}
	})
}

// TestOutcomeSessionNotBegun checks that the outcome says whether the session
// had a transcript on the host.
func TestOutcomeSessionNotBegun(t *testing.T) {
	for _, tc := range []struct {
		name       string
		transcript bool
	}{{"no transcript", false}, {"transcript", true}} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.transcript {
				g.transcript(t, trEnded)
			}
			g.start(t)
			g.out(t, g.done()...)
			if in := g.exit(t, port.EndExited, exitCode(0)); in.Outcome.SessionNotBegun == tc.transcript {
				t.Errorf("SessionNotBegun %v with transcript %v", in.Outcome.SessionNotBegun, tc.transcript)
			}
		})
	}
}

// TestOutcomeGapUsesTranscriptTurn checks that a last turn in a gap is judged
// by the transcript's last turn.
func TestOutcomeGapUsesTranscriptTurn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []string
		result  bool
		want    agent.OutcomeKind
	}{
		{"api error", []string{trRateLimit}, false, agent.OutcomeRateLimited},
		{"ended", []string{trEnded}, true, agent.OutcomeValidResult},
		{"not shown", nil, true, agent.OutcomeNoResult},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.entries != nil {
				g.transcript(t, tc.entries...)
			}
			if tc.result {
				g.validResult()
			}
			g.start(t)
			g.out(t, outInit, outEcho(claudecode.MessageUUID(g.run.Run, "first-input")), outAssistant)
			g.exec.appendGap(t, g.cmd, agent.OutputStdout, 100)
			if in := g.exit(t, port.EndExited, exitCode(0)); in.Outcome.Kind != tc.want {
				t.Errorf("outcome %+v, want %s", in.Outcome, tc.want)
			}
		})
	}
}

// TestOutcomeResultFile checks the result file's part: read from the run
// directory, validated with the run's allowed kinds.
func TestOutcomeResultFile(t *testing.T) {
	for _, tc := range []struct {
		name     string
		file     bool
		check    validation
		want     agent.OutcomeKind
		problems []string
	}{
		{"absent", false, validation{}, agent.OutcomeNoResult, []string{"the run wrote no result file"}},
		{"invalid", true, validation{problems: []string{"field summary is missing"}}, agent.OutcomeInvalidResult, []string{"field summary is missing"}},
		{"valid", true, validation{result: agent.Result{Kind: "work-item-report"}}, agent.OutcomeValidResult, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.file {
				g.exec.putFile(g.resultRef(), []byte(`{"kind":"work-item-report"}`))
				g.results.scriptValidations(tc.check)
			}
			g.start(t)
			g.out(t, g.done()...)
			in := g.exit(t, port.EndExited, exitCode(0))
			if in.Outcome.Kind != tc.want || !slices.Equal(in.Outcome.Problems, tc.problems) || (in.Outcome.Result != nil) != (tc.want == agent.OutcomeValidResult) {
				t.Errorf("outcome %+v, want %s with problems %q", in.Outcome, tc.want, tc.problems)
			}
			if reads := g.exec.callsOf("ReadFile"); len(reads) != 1 || reads[0].Args[0] != g.resultRef() {
				t.Errorf("ReadFile calls %+v, want one of %+v", reads, g.resultRef())
			}
			vs := g.results.callsOf("Validate")
			if tc.file != (len(vs) == 1) || tc.file && (!slices.Equal(vs[0].Args[0].([]string), []string{"work-item-report"}) || vs[0].Args[1] != `{"kind":"work-item-report"}`) {
				t.Errorf("Validate calls %+v", vs)
			}
		})
	}
}

// TestOutcomeMCPNotConnected checks a run whose first init event shows
// deepflow's MCP server not connected: no_result with the problem, the token
// credential deleted after the outcome.
func TestOutcomeMCPNotConnected(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.start(t)
	g.out(t, outInitFailed)
	in := g.exit(t, port.EndExited, exitCode(0))
	want := `the run's first init event lists the "deepflow" MCP server with status "failed", not connected`
	if in.Outcome.Kind != agent.OutcomeNoResult || !slices.Equal(in.Outcome.Problems, []string{want}) {
		t.Errorf("outcome %+v, want no_result with %q", in.Outcome, want)
	}
	checkSteps(t, g, "RecordOutcome", "DeleteCredential", "SuspendSandbox")
}

// TestOutcomeThenSuspend checks the order after a normal exit: the outcome,
// the credential, then the sandbox's suspension; the session is idle.
func TestOutcomeThenSuspend(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.validResult()
	g.start(t)
	g.out(t, g.done()...)
	in := g.exit(t, port.EndExited, exitCode(0))
	checkSteps(t, g, "RecordOutcome", "DeleteCredential", "SuspendSandbox")
	if in.Outcome.Kind != agent.OutcomeValidResult || in.SessionAfter != agent.SessionIdle || !in.EndedAt.Equal(g.clock.Now()) {
		t.Errorf("outcome %+v, session after %q, ended at %v", in.Outcome, in.SessionAfter, in.EndedAt)
	}
	if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxSuspended {
		t.Errorf("sandbox %s, want suspended", st)
	}
	if s := g.exec.callsOf("SuspendSandbox"); len(s) != 1 || s[0].Args[0] != g.sandbox {
		t.Errorf("SuspendSandbox calls %+v", s)
	}
}

// TestSuspendBeforeOutcome checks that a run the user terminated, one that
// exited with 137 and one without an exit code have the sandbox suspended
// before the outcome, a failing suspension retried at the retry interval.
func TestSuspendBeforeOutcome(t *testing.T) {
	for _, tc := range []struct {
		name      string
		terminate bool
		code      *int
		fail      bool
	}{
		{"terminated by user", true, exitCode(143), false},
		{"exit 137", false, exitCode(137), false},
		{"no exit code", false, nil, false},
		{"suspension retried", false, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.terminate {
				if _, err := g.store.RecordStop(g.ctx, g.run.Run, port.StopLevelTerminate, g.clock.Now()); err != nil {
					t.Fatal(err)
				}
			}
			want := []string{"SuspendSandbox", "RecordOutcome", "DeleteCredential"}
			if tc.fail {
				g.exec.fail("SuspendSandbox", errBoom)
				want = append([]string{"SuspendSandbox"}, want...)
			}
			g.start(t)
			g.out(t, g.done()...)
			g.exec.endCommand(t, g.cmd, port.EndExited, tc.code)
			if tc.fail {
				g.timers(t, 1)
				checkSteps(t, g, "SuspendSandbox")
				g.clock.Advance(g.r.cfg.Settings.RetryInterval)
			}
			g.outcome(t)
			checkSteps(t, g, want...)
			if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxSuspended {
				t.Errorf("sandbox %s, want suspended", st)
			}
		})
	}
}

// TestValidJudgementNotSuspended checks that a judgement session's sandbox
// stays running after a valid result and is suspended after another outcome.
func TestValidJudgementNotSuspended(t *testing.T) {
	for _, tc := range []struct {
		kind  agent.SessionKind
		valid bool
	}{
		{agent.KindReviewer, true}, {agent.KindTriager, true}, {agent.KindDispatcher, true}, {agent.KindReviewer, false},
	} {
		t.Run(fmt.Sprintf("%s valid %v", tc.kind, tc.valid), func(t *testing.T) {
			g := newOutcomeRig(t, tc.kind)
			want, state := []string{"RecordOutcome", "DeleteCredential"}, sandboxRunning
			if tc.valid {
				g.validResult()
			} else {
				want, state = append(want, "SuspendSandbox"), sandboxSuspended
			}
			g.start(t)
			g.out(t, g.done()...)
			g.exit(t, port.EndExited, exitCode(0))
			checkSteps(t, g, want...)
			if st := g.exec.sandboxStateOf(g.sandbox); st != state {
				t.Errorf("sandbox %s, want %s", st, state)
			}
		})
	}
}

// TestReplyOnlyArchitectEnds checks that a run resuming an ended architect to
// reply only ends the session and destroys its sandbox, and that a reopening
// one leaves the session idle with the sandbox suspended.
func TestReplyOnlyArchitectEnds(t *testing.T) {
	for _, tc := range []struct {
		mode  agent.EndedArchitectMode
		after agent.SessionState
		step  string
		state string
	}{
		{agent.EndedReplyOnly, agent.SessionEnded, "DestroySandbox", sandboxDestroyed},
		{agent.EndedReopen, agent.SessionIdle, "SuspendSandbox", sandboxSuspended},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindArchitect)
			g.resumeEnded(t, tc.mode)
			g.validResult()
			g.start(t)
			g.out(t, g.done()...)
			if in := g.exit(t, port.EndExited, exitCode(0)); in.SessionAfter != tc.after {
				t.Errorf("session after %q, want %q", in.SessionAfter, tc.after)
			}
			checkSteps(t, g, "RecordOutcome", "DeleteCredential", tc.step)
			if st := g.exec.sandboxStateOf(g.sandbox); st != tc.state {
				t.Errorf("sandbox %s, want %s", st, tc.state)
			}
		})
	}
}

// TestSuspendSkippedWhenRunning checks that a suspension after the outcome
// waits for the session's sandbox turn and does nothing when, at its turn,
// the session runs again or has ended.
func TestSuspendSkippedWhenRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		then func(t *testing.T, g *outcomeRig)
	}{
		{"runs again", func(t *testing.T, g *outcomeRig) {
			if _, err := g.store.BeginRun(g.ctx, port.BeginRun{Key: "resume-key", Session: g.run.Session, Run: ids.New[ids.RunID]()}); err != nil {
				t.Fatal(err)
			}
		}},
		{"ended", func(t *testing.T, g *outcomeRig) {
			if _, err := g.store.EndSession(g.ctx, g.run.Session, g.clock.Now()); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			g.start(t)
			g.out(t, g.done()...)
			release, err := g.r.sandboxTurn(g.ctx, g.run.Session)
			if err != nil {
				t.Fatal(err)
			}
			g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
			g.exec.await(t, "the credential deletion", func() bool { return countLocked(&g.exec.recorder, "DeleteCredential") > 0 })
			tc.then(t, g)
			release()
			g.outcome(t)
			checkSteps(t, g, "RecordOutcome", "DeleteCredential")
			if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxRunning {
				t.Errorf("sandbox %s, want running", st)
			}
		})
	}
}

// TestSuspendRetried checks that a failed suspension after the outcome is
// retried at the retry interval until it succeeds.
func TestSuspendRetried(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.exec.fail("SuspendSandbox", errBoom, errBoom)
	g.start(t)
	g.out(t, g.done()...)
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	for i := 1; i <= 2; i++ {
		g.timers(t, i)
		g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	}
	g.outcome(t)
	checkSteps(t, g, "RecordOutcome", "DeleteCredential", "SuspendSandbox", "SuspendSandbox", "SuspendSandbox")
	if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxSuspended {
		t.Errorf("sandbox %s, want suspended", st)
	}
}

// TestOutcomeRetriesExecErrors checks that failures to read the command's
// state, to read the result file and to record the outcome are retried at the
// retry interval.
func TestOutcomeRetriesExecErrors(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.exec.fail("Command", errBoom)
	g.exec.fail("ReadFile", errBoom)
	g.store.fail("RecordOutcome", errBoom)
	g.validResult()
	g.start(t)
	g.out(t, g.done()...)
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	for i := 1; i <= 3; i++ {
		g.timers(t, i)
		g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	}
	if in := g.outcome(t); in.Outcome.Kind != agent.OutcomeValidResult {
		t.Errorf("outcome %+v, want valid_result", in.Outcome)
	}
	if c, f := len(g.exec.callsOf("Command")), len(g.exec.callsOf("ReadFile")); c != 2 || f != 2 {
		t.Errorf("%d Command and %d ReadFile calls, want 2 each", c, f)
	}
	checkSteps(t, g, "RecordOutcome", "RecordOutcome", "DeleteCredential", "SuspendSandbox")
	if logs := g.logs.String(); strings.Contains(logs, errBoom.Error()) {
		t.Errorf("the log holds the error text:\n%s", logs)
	}
}

// TestCloseRecordsNoOutcome checks that Close ends the end procedure while it
// waits to retry, records no outcome when that wait came before the record,
// and returns.
func TestCloseRecordsNoOutcome(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fail     string
		code     *int
		recorded bool
	}{
		{"reading the command", "Command", exitCode(0), false},
		{"suspending before the outcome", "SuspendSandbox", nil, false},
		{"suspending after the outcome", "SuspendSandbox", exitCode(0), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			g.exec.fail(tc.fail, errBoom)
			g.start(t)
			g.out(t, g.done()...)
			g.exec.endCommand(t, g.cmd, port.EndExited, tc.code)
			g.timers(t, 1)
			closed := make(chan error, 1)
			go func() { closed <- g.r.Close() }()
			if err := receive(t, "Close", closed); err != nil {
				t.Fatalf("Close: %v", err)
			}
			receive(t, "the end procedure", g.ended)
			rec, _ := g.store.runOf(g.run.Run)
			if (rec.outcome != nil) != tc.recorded || len(g.creds.names(testTenant)) == 0 != tc.recorded {
				t.Errorf("outcome %+v and credentials %v after Close", rec.outcome, g.creds.names(testTenant))
			}
			if n := len(g.exec.callsOf(tc.fail)); n != 1 {
				t.Errorf("%d %s calls, want 1", n, tc.fail)
			}
		})
	}
}

// TestOutcomeUnknownCommandIsLost checks that a command exec ended as lost,
// whose sandbox was destroyed, or which exec no longer knows, at its state or
// in its output, has the outcome lost.
func TestOutcomeUnknownCommandIsLost(t *testing.T) {
	unknown := fmt.Errorf("exec: %w", port.ErrUnknownCommand)
	for _, tc := range []struct {
		name   string
		reason port.EndReason
		never  bool
		state  bool
		output bool
	}{
		{"lost", port.EndLost, true, false, false},
		{"sandbox destroyed", port.EndSandboxDestroyed, false, false, false},
		{"unknown at the state", port.EndExited, false, true, false},
		{"unknown in the output", "", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			if tc.state {
				g.exec.fail("Command", unknown)
			}
			g.start(t)
			g.out(t, outInit, outEcho(claudecode.MessageUUID(g.run.Run, "first-input")), outAssistant)
			g.exec.withCommand(t, g.cmd, func(c *execCommand) { c.status.NeverConfirmedStarted = tc.never })
			var in port.OutcomeInput
			if tc.output {
				g.exec.failRead(t, g.cmd, agent.OutputStdout, unknown)
				in = g.outcome(t)
			} else {
				in = g.exit(t, tc.reason, nil)
			}
			if in.Outcome.Kind != agent.OutcomeLost || in.Outcome.NeverConfirmedStarted != tc.never {
				t.Errorf("outcome %+v, want lost with NeverConfirmedStarted %v", in.Outcome, tc.never)
			}
		})
	}
}

// TestOutcomeLogsClassesOnly checks that a failed suspension is logged by the
// error's class, not its text.
func TestOutcomeLogsClassesOnly(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	hostErr := errors.New("suspend failed: /var/lib/deepflow/sandboxes/s1 is busy")
	g.exec.fail("SuspendSandbox", hostErr)
	g.start(t)
	g.out(t, g.done()...)
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	g.timers(t, 1)
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	g.outcome(t)
	logs := g.logs.String()
	if !strings.Contains(logs, "suspend the sandbox") || !strings.Contains(logs, errorClass(hostErr)) || !strings.Contains(logs, string(g.run.Run)) {
		t.Errorf("no log line naming the run and the error's class:\n%s", logs)
	}
	if strings.Contains(logs, "/var/lib") {
		t.Errorf("the log holds the error text:\n%s", logs)
	}
}
