package runner

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Transcript entries of the restart tests.
const (
	trUserOne   = `{"type":"user","message":{"role":"user","content":"one"}}`
	trQueuedTwo = `{"type":"queue-operation","operation":"enqueue","content":"two"}`
	trWorking   = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"working"}]}}`
)

func newRunner(t *testing.T, cfg Config) *Runner {
	t.Helper()
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// recorded waits for the outcome the end procedure records for run.
func recorded(t *testing.T, g *rig, run ids.RunID) port.OutcomeInput {
	t.Helper()
	g.store.await(t, "the outcome", func() bool { return g.store.runs[run].outcome != nil })
	rec, _ := g.store.runOf(run)
	return *rec.outcome
}

// restartRig is an outcomeRig whose run has a command, with a Runner made
// as a restarted service makes it, not recovered yet, that logs output reads
// and timers as the line tests' Runner does.
type restartRig struct{ *outcomeRig }

// newRestartRig returns a restartRig; before adjusts the outcomeRig before
// its run gets the command.
func newRestartRig(t *testing.T, kind agent.SessionKind, before ...func(*outcomeRig)) *restartRig {
	t.Helper()
	g := &restartRig{newOutcomeRig(t, kind)}
	for _, b := range before {
		b(g.outcomeRig)
	}
	g.cmd = ids.New[ids.CommandID]()
	g.exec.addCommand(g.cmd, port.CommandSpec{Run: g.run.Run})
	if err := g.store.RecordCommand(g.ctx, g.run.Run, g.cmd, ""); err != nil {
		t.Fatal(err)
	}
	cfg := g.config()
	cfg.Store, cfg.Credentials, cfg.Exec = markStore{g.store, g.exec}, markCreds{g.creds, g.exec}, watchExec{g.exec}
	cfg.Clock = timerClock{Manual: g.clock, log: g.exec}
	g.r = newRunner(t, cfg)
	return g
}

func (g *restartRig) uuid(id agent.MessageID) string { return claudecode.MessageUUID(g.run.Run, id) }

// message registers a written user message of the run.
func (g *restartRig) message(t *testing.T, id agent.MessageID, text string) {
	t.Helper()
	if _, _, err := g.store.RecordMessage(g.ctx, g.run.Run, port.Message{ID: id, Purpose: agent.PurposeUser, Text: text}); err != nil {
		t.Fatal(err)
	}
	if err := g.store.RecordMessageWritten(g.ctx, g.run.Run, id, g.clock.Now()); err != nil {
		t.Fatal(err)
	}
}

func (g *restartRig) recover(t *testing.T) {
	t.Helper()
	if err := g.r.Recover(g.ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
}

// settle waits until the run's processing line follows the output at its
// end and has handled what it read.
func (g *restartRig) settle(t *testing.T) {
	t.Helper()
	g.exec.await(t, "the line to read all output", func() bool {
		end := fakeStreamEnd(g.exec.commands[g.cmd].output[agent.OutputStdout])
		return slices.ContainsFunc(g.exec.calls, func(c call) bool {
			return c.Method == "Next" && c.Args[0] == g.cmd && c.Args[1] == end && c.Args[2] == true
		})
	})
	w, ok := g.r.lineOf(g.ctx, g.run.Run)
	if !ok {
		t.Fatal("the run has no processing line")
	}
	if err := w.(*line).do(g.ctx, func(context.Context) {}); err != nil {
		t.Fatalf("line request: %v", err)
	}
}

func (g *restartRig) stdin(t *testing.T) []inputCall { return g.exec.stdinOf(t, g.cmd) }

// confirmed lists the messages confirmations were recorded for, in order.
func (g *restartRig) confirmed() []agent.MessageID {
	var out []agent.MessageID
	for _, c := range g.store.callsOf("RecordMessageConfirmed") {
		out = append(out, c.Args[1].(agent.MessageID))
	}
	return out
}

// TestRecoverRunningRebuildsAcks checks that the replay confirms the first
// input and a user message it echoes, records only the confirmation the
// store lacks, and leaves a message it does not echo uncertain.
func TestRecoverRunningRebuildsAcks(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.message(t, "m1", "one")
	g.message(t, "m2", "two")
	if err := g.store.RecordMessageConfirmed(g.ctx, g.run.Run, "first-input", g.clock.Now()); err != nil {
		t.Fatal(err)
	}
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant, outEcho(g.uuid("m1")), outAssistant)
	g.recover(t)
	g.settle(t)
	if got := g.confirmed(); !slices.Equal(got, []agent.MessageID{"first-input", "m1"}) {
		t.Errorf("confirmations recorded for %v; want the test's of the first input, then m1's once", got)
	}
	if d, err := g.r.Send(g.ctx, g.run.Run, "m3", "three"); err != nil || d != agent.DeliveryNotDelivered {
		t.Errorf("Send = %q, %v; want not delivered while m2 is uncertain", d, err)
	}
	checkStdin(t, g.stdin(t))
}

// TestRecoverUnconfirmedFirstInputCloses checks that a first input the
// replay does not confirm closes stdin at once.
func TestRecoverUnconfirmedFirstInputCloses(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit)
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t), "close")
}

// TestRecoverTurnEndedCloses checks that a replay ending with a turn end and
// nothing pending closes stdin at once.
func TestRecoverTurnEndedCloses(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, g.done()...)
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t), "close")
}

// TestRecoverBackgroundTasksKeepOpen checks that a background task the
// replay shows running keeps stdin open until it ends.
func TestRecoverBackgroundTasksKeepOpen(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant, outBackground1, outResult)
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t))
	g.out(t, outSubagent, outBackground0, outInit, outHandBackEcho, outAssistant, outResult)
	g.settle(t)
	checkStdin(t, g.stdin(t), "close")
}

// TestRecoverFirstMCPServers checks that the replay's first init decides the
// MCP start check: deepflow failed there gets an interrupt request and the
// close, a later failure nothing.
func TestRecoverFirstMCPServers(t *testing.T) {
	for _, tc := range []struct {
		name         string
		first, later string
		stopped      bool
	}{
		{"failed first", outInitFailed, outInit, true},
		{"connected first", outInit, outInitFailed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newRestartRig(t, agent.KindEngineer)
			g.out(t, tc.first, outEcho(g.uuid("first-input")), outAssistant, tc.later)
			g.recover(t)
			g.settle(t)
			in := g.stdin(t)
			if !tc.stopped {
				checkStdin(t, in)
				return
			}
			if len(in) != 2 || in[1].Data != nil {
				t.Fatalf("%d stdin calls; want an interrupt request, then the close", len(in))
			}
			checkInterrupt(t, in[0].Data)
		})
	}
}

// TestRecoverNoReplayWrites checks that the replay acts on nothing before the
// saved end, so an early turn end closes nothing, and that the line goes on
// at the unfinished last line, feeding no line twice.
func TestRecoverNoReplayWrites(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	saved := append(g.done(), outInit)
	g.out(t, saved...)
	g.exec.appendOutput(t, g.cmd, agent.OutputStdout, outAssistant[:20])
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t))
	g.exec.appendOutput(t, g.cmd, agent.OutputStdout, outAssistant[20:]+"\n"+outResult2+"\n")
	g.settle(t)
	checkStdin(t, g.stdin(t), "close")
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	if o := recorded(t, g.rig, g.run.Run); inputTokens(o.Cumulative) != 30 {
		t.Errorf("end value %+v; want the last result's", o.Cumulative)
	}
	partial := int64(len(strings.Join(saved, "\n")) + 1)
	opens := g.exec.callsOf("OpenOutput")
	if len(opens) != 2 || opens[0].Args[3] != false || opens[1].Args[2] != partial || opens[1].Args[3] != true {
		t.Errorf("OpenOutput calls %+v; want the replay's, then following from offset %d", opens, partial)
	}
	if logs := g.logs.String(); strings.Contains(logs, "undecodable") {
		t.Errorf("a line was fed in parts:\n%s", logs)
	}
}

// TestRecoverBackendUnreachableWaits checks that a running command whose
// backend exec cannot reach is left running and asked again at the retry
// interval.
func TestRecoverBackendUnreachableWaits(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
	g.exec.withCommand(t, g.cmd, func(c *execCommand) { c.status.BackendReachable = false })
	g.recover(t)
	g.timers(t, 1)
	if n := len(g.exec.callsOf("OpenOutput")); n != 0 {
		t.Fatalf("%d OpenOutput calls while the backend is unreachable", n)
	}
	g.exec.withCommand(t, g.cmd, func(c *execCommand) { c.status.BackendReachable = true })
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	g.settle(t)
	if n := len(g.exec.callsOf("Command")); n != 2 {
		t.Errorf("%d Command calls; want 2", n)
	}
}

// TestRecoverOneRunFailureDoesNotBlock checks that a run whose command state
// cannot be read is logged by class and retried while another run resumes.
func TestRecoverOneRunFailureDoesNotBlock(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
	other, err := g.store.BeginRun(g.ctx, port.BeginRun{
		Key: "key-other", Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](), FirstInput: "first-input",
		New: &port.NewSession{Kind: agent.KindEngineer, Launch: port.LaunchConfig{WorkDir: outcomeWorkDir}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := ids.New[ids.CommandID]()
	g.exec.addCommand(cmd, port.CommandSpec{Run: other.Run})
	if err := g.store.RecordCommand(g.ctx, other.Run, cmd, ""); err != nil {
		t.Fatal(err)
	}
	g.exec.appendOutput(t, cmd, agent.OutputStdout, outInit+"\n"+outEcho(claudecode.MessageUUID(other.Run, "first-input"))+"\n")
	g.exec.fail("Command", errBoom)
	g.recover(t)
	g.exec.await(t, "the other run's line", func() bool {
		return slices.ContainsFunc(g.exec.calls, func(c call) bool { return c.Method == "OpenOutput" && c.Args[0] == cmd && c.Args[3] == true })
	})
	g.timers(t, 1)
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	g.settle(t)
	if logs := g.logs.String(); !strings.Contains(logs, string(g.run.Run)) || !strings.Contains(logs, "retrying") || strings.Contains(logs, errBoom.Error()) {
		t.Errorf("no log line naming the run and retrying by class:\n%s", logs)
	}
}

// TestRecoverEndedJudges checks that an ended command is replayed and judged
// from the replay and the result file, nothing written to stdin.
func TestRecoverEndedJudges(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.message(t, "m1", "one")
	g.out(t, g.done()...)
	g.validResult()
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	g.recover(t)
	o := recorded(t, g.rig, g.run.Run)
	if o.Outcome.Kind != agent.OutcomeValidResult || o.Model != "claude-haiku-5-5" || inputTokens(o.Cumulative) != 3 ||
		!slices.Equal(o.Outcome.UnconfirmedMessages, []agent.MessageID{"m1"}) {
		t.Errorf("outcome %+v; want a valid result with the replay's model, end value and unconfirmed m1", o)
	}
	checkStdin(t, g.stdin(t))
}

// TestRecoverEndedSuspendsFirst checks that a command that ended with exit
// code 137 or none has its sandbox suspended before the outcome.
func TestRecoverEndedSuspendsFirst(t *testing.T) {
	for name, code := range map[string]*int{"exit 137": exitCode(exitKilled), "no exit code": nil} {
		t.Run(name, func(t *testing.T) {
			g := newRestartRig(t, agent.KindEngineer)
			g.out(t, g.done()...)
			g.exec.endCommand(t, g.cmd, port.EndExited, code)
			g.recover(t)
			g.exec.await(t, "the credential's deletion", func() bool { return countLocked(&g.exec.recorder, "DeleteCredential") > 0 })
			checkSteps(t, g.outcomeRig, "SuspendSandbox", "RecordOutcome", "DeleteCredential")
		})
	}
}

// TestRecoverLost checks that a command exec ended as lost is lost.
func TestRecoverLost(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit)
	g.exec.endCommand(t, g.cmd, port.EndLost, nil)
	g.recover(t)
	if o := recorded(t, g.rig, g.run.Run); o.Outcome.Kind != agent.OutcomeLost {
		t.Errorf("outcome %+v; want lost", o.Outcome)
	}
}

// TestRecoverUnknownCommandLost checks that a command exec has no record of
// is lost, with no read of its output.
func TestRecoverUnknownCommandLost(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.exec.mu.Lock()
	delete(g.exec.commands, g.cmd)
	g.exec.mu.Unlock()
	g.recover(t)
	if o := recorded(t, g.rig, g.run.Run); o.Outcome.Kind != agent.OutcomeLost {
		t.Errorf("outcome %+v; want lost", o.Outcome)
	}
	if n := len(g.exec.callsOf("OpenOutput")); n != 0 {
		t.Errorf("%d OpenOutput calls", n)
	}
}

// TestRecoverEndedArchitectReplyOnly checks that a reply-only architect run
// found ended ends its session and destroys the sandbox.
func TestRecoverEndedArchitectReplyOnly(t *testing.T) {
	g := newRestartRig(t, agent.KindArchitect, func(g *outcomeRig) { g.resumeEnded(t, agent.EndedReplyOnly) })
	g.out(t, g.done()...)
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	g.recover(t)
	g.exec.await(t, "the sandbox's destruction", func() bool { return g.exec.sandboxState[g.sandbox] == sandboxDestroyed })
	if o := recorded(t, g.rig, g.run.Run); o.SessionAfter != agent.SessionEnded {
		t.Errorf("session after the run %q; want ended", o.SessionAfter)
	}
}

// newGapRig returns a restartRig whose run has the written user messages m1
// "one" and m2 "two" and whose saved output confirms the first input and
// then has a gap.
func newGapRig(t *testing.T) *restartRig {
	t.Helper()
	g := newRestartRig(t, agent.KindEngineer)
	g.message(t, "m1", "one")
	g.message(t, "m2", "two")
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
	g.exec.appendGap(t, g.cmd, agent.OutputStdout, 100)
	return g
}

// TestRecoverGapUsesTranscript checks the transcript as evidence after a gap:
// a message it shows read is confirmed, one only queued stays uncertain, and
// its ended turn closes stdin.
func TestRecoverGapUsesTranscript(t *testing.T) {
	g := newGapRig(t)
	g.transcript(t, trUserOne, trQueuedTwo, trEnded)
	g.recover(t)
	g.settle(t)
	if got := g.confirmed(); !slices.Equal(got, []agent.MessageID{"first-input", "m1"}) {
		t.Errorf("confirmations recorded for %v; want the echoed first input's, then m1's", got)
	}
	checkStdin(t, g.stdin(t), "close")
}

// TestRecoverGapResultFileEndsTurn checks that a valid result file counts as
// the end of a turn hidden by a gap.
func TestRecoverGapResultFileEndsTurn(t *testing.T) {
	g := newGapRig(t)
	g.validResult()
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t), "close")
}

// TestRecoverGapUndecidedKeepsRunning checks that without evidence the run
// stays running with stdin open.
func TestRecoverGapUndecidedKeepsRunning(t *testing.T) {
	g := newGapRig(t)
	g.transcript(t, trWorking)
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t))
	if rec, _ := g.store.runOf(g.run.Run); rec.rec.Outcome != nil {
		t.Errorf("outcome %+v", rec.rec.Outcome)
	}
}

// TestRecoverGapTranscriptErrorKeepsOpen checks that a transcript read that
// fails after a gap is no evidence that the turn ended: stdin stays open.
func TestRecoverGapTranscriptErrorKeepsOpen(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
	g.exec.appendGap(t, g.cmd, agent.OutputStdout, 100)
	g.store.mu.Lock()
	g.store.sessions[g.run.Session].launch.WorkDir = "relative/work"
	g.store.mu.Unlock()
	g.recover(t)
	g.settle(t)
	checkStdin(t, g.stdin(t))
	if logs := g.logs.String(); !strings.Contains(logs, "failed to read the transcript") {
		t.Errorf("no log line of the failed transcript read:\n%s", logs)
	}
}

// TestRecoverDeliversRecordedStop checks the stop levels recorded before a
// restart on a command that still runs: a stop whose message was not
// registered gets the message once, and an interrupt already recorded is not
// delivered again.
func TestRecoverDeliversRecordedStop(t *testing.T) {
	t.Run("stop message not registered", func(t *testing.T) {
		g := newRestartRig(t, agent.KindEngineer)
		if _, err := g.store.RecordStop(g.ctx, g.run.Run, port.StopLevelStop, g.clock.Now()); err != nil {
			t.Fatal(err)
		}
		g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
		g.recover(t)
		g.store.await(t, "the stop message", func() bool {
			return slices.ContainsFunc(g.store.calls, func(c call) bool {
				return c.Method == "RecordMessage" && c.Args[1].(port.Message).Purpose == agent.PurposeStop
			})
		})
		g.exec.await(t, "a write to stdin", func() bool { return len(g.exec.commands[g.cmd].stdin) > 0 })
		if err := g.r.Close(); err != nil {
			t.Fatal(err)
		}
		var stops []port.Message
		for _, c := range g.store.callsOf("RecordMessage") {
			if m := c.Args[1].(port.Message); m.Purpose == agent.PurposeStop {
				stops = append(stops, m)
			}
		}
		if len(stops) != 1 {
			t.Fatalf("stop messages registered %+v; want one", stops)
		}
		checkStdin(t, g.stdin(t), userLine(t, stopMessage, g.uuid(stops[0].ID)))
	})
	t.Run("interrupt recorded", func(t *testing.T) {
		g := newRestartRig(t, agent.KindEngineer)
		if _, err := g.store.RecordStop(g.ctx, g.run.Run, port.StopLevelInterrupt, g.clock.Now()); err != nil {
			t.Fatal(err)
		}
		g.out(t, g.done()...)
		rs, err := g.store.RunState(g.ctx, g.run.Run)
		if err != nil {
			t.Fatal(err)
		}
		g.r.resumeLine(g.ctx, rs, firstInput(rs))
		g.settle(t)
		checkStdin(t, g.stdin(t), "close")
		if logs := g.logs.String(); strings.Contains(logs, "failed to deliver") {
			t.Errorf("the interrupt recorded before the restart was delivered again:\n%s", logs)
		}
	})
}

// TestRecoverRedoInvalidEnds checks that a redo that fails for a reason no
// retry changes, here a stored memory directory the launch refuses, ends
// the run at once: not started, or stopped when a stop was recorded, with
// no retry and no command asked for.
func TestRecoverRedoInvalidEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop bool
	}{{"not started", false}, {"stop recorded", true}} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			st, _ := failedStart(t, g)
			if tc.stop {
				if err := g.r.RequestStop(g.ctx, st.Run); err != nil {
					t.Fatal(err)
				}
			}
			g.store.mu.Lock()
			g.store.sessions[st.Session].launch.MemoryDir = "relative/memory"
			g.store.mu.Unlock()
			restartAndRecover(t, g.rig)
			if tc.stop {
				if o := recorded(t, g.rig, st.Run); o.Outcome.Kind != agent.OutcomeStopped {
					t.Errorf("outcome %+v; want stopped", o.Outcome)
				}
			} else {
				g.store.await(t, "the run's end", func() bool { return countLocked(&g.store.recorder, "RecordNotStarted") > 0 })
				c := g.store.callsOf("RecordNotStarted")
				if len(c) != 1 || c[0].Args[1] != agent.NotStartedSandboxUnavailable || c[0].Args[3] == "" {
					t.Errorf("RecordNotStarted calls %+v; want one, sandbox_unavailable with a detail", c)
				}
			}
			if n := len(g.exec.callsOf("StartCommand")); n != 1 {
				t.Errorf("%d StartCommand calls; want only the failed start's", n)
			}
			if logs := g.logs.String(); strings.Contains(logs, "retrying") {
				t.Errorf("the redo was retried:\n%s", logs)
			}
		})
	}
}

// sessionsHook runs after, when set, once Sessions has listed.
type sessionsHook struct {
	Store
	after func()
}

func (s *sessionsHook) Sessions(ctx context.Context, tx *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	out, err := s.Store.Sessions(ctx, tx, q)
	if s.after != nil {
		s.after()
	}
	return out, err
}

// pausedSession registers an idle session of kind, with a running sandbox,
// whose only run ended with outcome.
func pausedSession(t *testing.T, g *rig, kind agent.SessionKind, outcome agent.OutcomeKind) (ids.SessionID, ids.SandboxID) {
	t.Helper()
	b, err := g.store.BeginRun(g.ctx, port.BeginRun{
		Key: ids.IdempotencyKey("key-" + ids.New[ids.RunID]()), Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](),
		New: &port.NewSession{Kind: kind},
	})
	if err == nil {
		err = g.store.RecordOutcome(g.ctx, port.OutcomeInput{Run: b.Run, Outcome: agent.Outcome{Kind: outcome}, SessionAfter: agent.SessionIdle})
	}
	if err != nil {
		t.Fatal(err)
	}
	return b.Session, withSandbox(t, g, b.Session)
}

// TestRecoverClosesAndSuspends checks the missed suspensions: an idle
// session's sandbox is suspended, a suspended one asked again, a reviewer's
// valid result left running, and a session running again by then left as
// it is.
func TestRecoverClosesAndSuspends(t *testing.T) {
	g := newRig(t)
	_, reviewer := pausedSession(t, g, agent.KindReviewer, agent.OutcomeValidResult)
	again, running := pausedSession(t, g, agent.KindEngineer, agent.OutcomeNoResult)
	_, idle := pausedSession(t, g, agent.KindEngineer, agent.OutcomeNoResult)
	_, suspended := pausedSession(t, g, agent.KindEngineer, agent.OutcomeNoResult)
	if err := g.exec.SuspendSandbox(g.ctx, suspended); err != nil {
		t.Fatal(err)
	}
	hook := &sessionsHook{Store: g.store}
	hook.after = func() {
		hook.after = nil
		if _, err := g.store.BeginRun(g.ctx, port.BeginRun{Key: "key-again", Session: again, Run: ids.New[ids.RunID]()}); err != nil {
			t.Error(err)
		}
	}
	cfg := g.config()
	cfg.Store = hook
	r := newRunner(t, cfg)
	if err := r.Recover(g.ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	r.wg.Wait()
	var asked []ids.SandboxID
	for _, c := range g.exec.callsOf("SuspendSandbox")[1:] {
		asked = append(asked, c.Args[0].(ids.SandboxID))
	}
	slices.Sort(asked)
	want := []ids.SandboxID{idle, suspended}
	slices.Sort(want)
	if !slices.Equal(asked, want) {
		t.Errorf("suspensions %v; want the idle and the suspended session's %v", asked, want)
	}
	if s, v := g.exec.sandboxStateOf(reviewer), g.exec.sandboxStateOf(running); s != sandboxRunning || v != sandboxRunning {
		t.Errorf("reviewer's sandbox %s, running session's %s; want both running", s, v)
	}
	if logs := g.logs.String(); strings.Contains(logs, "level=WARN") {
		t.Errorf("warnings:\n%s", logs)
	}
}

// follow starts a launched processing line on the run's command, whose end
// runs the end procedure.
func (g *restartRig) follow(t *testing.T) {
	t.Helper()
	run, first := g.run.Run, g.first
	if !g.r.followRun(g.ctx, lineSpec{
		Run: run, Session: g.run.Session, Kind: g.kind, Command: g.cmd,
		First: port.Message{ID: "first-input", Purpose: agent.PurposeFirstInput, Text: first},
		End:   func(ctx context.Context, f *claudecode.Follower) { g.r.endRun(ctx, run, first, f) },
	}) {
		t.Fatal("followRun refused the run")
	}
}

// TestLineGapEvidenceWhenIdle checks that a following line takes the gap
// evidence once the output stays idle for the retry interval after a gap,
// and not when output comes within it.
func TestLineGapEvidenceWhenIdle(t *testing.T) {
	g := newRestartRig(t, agent.KindEngineer)
	g.follow(t)
	g.out(t, outInit, outEcho(g.uuid("first-input")), outAssistant)
	g.settle(t)
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryWritten {
		t.Fatalf("Send = %q, %v; want written", d, err)
	}
	g.transcript(t, trUserOne, trEnded)
	g.exec.appendGap(t, g.cmd, agent.OutputStdout, 10)
	g.out(t, outAssistant)
	g.settle(t)
	g.timers(t, 1)
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	g.settle(t)
	if n := len(g.store.callsOf("RunState")); n != 0 {
		t.Fatalf("%d RunState calls after output followed the gap; want none", n)
	}
	g.exec.appendGap(t, g.cmd, agent.OutputStdout, 10)
	g.settle(t)
	g.timers(t, 2)
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	g.exec.await(t, "the close", func() bool { return len(g.exec.commands[g.cmd].stdin) == 3 })
	first := userLine(t, g.first, g.uuid("first-input"))
	checkStdin(t, g.stdin(t), first, userLine(t, "one", g.uuid("m1")), "close")
	if got, n := g.confirmed(), len(g.store.callsOf("RunState")); !slices.Equal(got, []agent.MessageID{"first-input", "m1"}) || n != 1 {
		t.Errorf("confirmations for %v after %d RunState calls; want the first input's and m1's after one", got, n)
	}
}

// failedStart starts an engineer session whose command exec fails to start,
// which leaves its run registered without a command as a service stopped
// during the launch leaves it.
func failedStart(t *testing.T, g *launchRig, creds ...string) (agent.Started, agent.StartRequest) {
	t.Helper()
	g.exec.fail("StartCommand", errBoom)
	req := g.request("key-1", agent.KindEngineer, creds...)
	if _, err := g.r.Start(g.ctx, req); !errors.Is(err, errBoom) {
		t.Fatalf("Start = %v; want the exec failure", err)
	}
	session := sessionIDFromKey(testTenant, req.Key)
	return agent.Started{Session: session, Run: sessionOf(t, g.rig, session).Runs[0]}, req
}

// restartAndRecover gives g a new Runner over the same fakes, as a service
// restart does, and recovers.
func restartAndRecover(t *testing.T, g *rig) {
	t.Helper()
	if err := g.r.Close(); err != nil {
		t.Fatal(err)
	}
	g.r = newRunner(t, g.config())
	if err := g.r.Recover(g.ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
}

// commandOf waits until run has a command and returns it.
func commandOf(t *testing.T, g *rig, run ids.RunID) ids.CommandID {
	t.Helper()
	g.store.await(t, "the run's command", func() bool { return g.store.runs[run].rec.CommandID != "" })
	rec, _ := g.store.runOf(run)
	return rec.rec.CommandID
}

// TestRecoverNoCommandID checks the redo of a run without a command: no
// credential check, the stored command under the run's key with the token's
// name, the token credential kept or replaced, the first input written, and
// a repeated Start with the same key answered with the redo's start.
func TestRecoverNoCommandID(t *testing.T) {
	for _, tc := range []struct {
		name    string
		drop    bool
		creates int
	}{
		{"credential present", false, 1},
		{"credential absent", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			st, req := failedStart(t, g, "BUILD_TOKEN")
			if tc.drop {
				cs, _ := g.creds.List(g.ctx, credential.ListQuery{})
				for _, c := range cs {
					_ = g.creds.Delete(g.ctx, c.ID, credential.DeleteOptions{Force: true})
				}
			}
			cmd := ids.New[ids.CommandID]()
			g.exec.scriptStart(startResult{start: port.CommandStart{ID: cmd, Unknown: true, Reason: "backend unreachable"}})
			restartAndRecover(t, g.rig)
			want := agent.Started{Session: st.Session, Run: st.Run, Unknown: true, UnknownReason: "backend unreachable"}
			if again := g.start(t, req); again != want {
				t.Errorf("repeated Start = %+v; want %+v", again, want)
			}
			specs := g.commandSpecs()
			if len(specs) != 2 || specs[1].Key != ids.IdempotencyKey(st.Run) || !slices.Equal(specs[1].Args, specs[0].Args) ||
				!slices.Contains(specs[1].Credentials, tokenVariable(st.Run)) {
				t.Errorf("command specs %+v; want the stored command again under the run's key with the token", specs)
			}
			if n := len(g.exec.callsOf("CheckCredentials")); n != 1 {
				t.Errorf("%d CheckCredentials calls; want only the first launch's", n)
			}
			creates := g.creds.callsOf("Create")
			value := string(creates[len(creates)-1].Args[0].(credential.Spec).Fields[valueField])
			digest := "fake-digest-" + strings.TrimPrefix(value, "fake-run-token-value-")
			if d := g.store.digestOf(st.Run); d != digest || len(creates) != tc.creates {
				t.Errorf("digest %q after %d credentials; want %q, the registered token's, after %d", d, len(creates), digest, tc.creates)
			}
			g.exec.await(t, "the first input", func() bool { return len(g.exec.commands[cmd].stdin) > 0 })
			if in := g.exec.stdinOf(t, cmd); !strings.Contains(string(in[0].Data), messageFilePath(launchRoot, st.Session, st.Run)) {
				t.Errorf("stdin %q; want the first input", in[0].Data)
			}
		})
	}
}

// TestRecoverNoCommandStopRequested checks that a redo with a stop,
// interrupt or termination recorded starts the command and delivers it after
// the first input, and that a certain refusal ends the run stopped.
func TestRecoverNoCommandStopRequested(t *testing.T) {
	for _, tc := range lateStops {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			st, _ := failedStart(t, g)
			if err := tc.stop(g, st.Run); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			restartAndRecover(t, g.rig)
			cmd := commandOf(t, g.rig, st.Run)
			g.exec.await(t, "the delivery", func() bool {
				return countLocked(&g.exec.recorder, "Cancel") > 0 || len(g.exec.commands[cmd].stdin) > 1
			})
			checkDelivered(t, g, st, tc)
		})
	}
	t.Run("refused", func(t *testing.T) {
		g := newLaunchRig(t)
		st, _ := failedStart(t, g)
		if err := g.r.RequestStop(g.ctx, st.Run); err != nil {
			t.Fatal(err)
		}
		g.exec.scriptStart(startResult{err: &port.StartRefusedError{Reason: agent.NotStartedSandboxUnavailable}})
		restartAndRecover(t, g.rig)
		if o := recorded(t, g.rig, st.Run); o.Outcome.Kind != agent.OutcomeStopped {
			t.Errorf("outcome %+v; want stopped", o.Outcome)
		}
		if n := len(g.store.callsOf("RecordNotStarted")); n != 0 {
			t.Errorf("%d RecordNotStarted calls", n)
		}
	})
}

// TestRecoverRedoMCPNotConnected checks that a redone run whose first init
// lists deepflow failed is interrupted and closed and ends without a result.
func TestRecoverRedoMCPNotConnected(t *testing.T) {
	g := newLaunchRig(t)
	st, _ := failedStart(t, g)
	restartAndRecover(t, g.rig)
	cmd := commandOf(t, g.rig, st.Run)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, outInitFailed+"\n")
	g.exec.await(t, "the interrupt and the close", func() bool { return len(g.exec.commands[cmd].stdin) >= 3 })
	in := g.exec.stdinOf(t, cmd)
	checkInterrupt(t, in[1].Data)
	if in[2].Data != nil {
		t.Errorf("third stdin call %q; want the close", in[2].Data)
	}
	g.exec.endCommand(t, cmd, port.EndExited, exitCode(0))
	if o := recorded(t, g.rig, st.Run); o.Outcome.Kind != agent.OutcomeNoResult {
		t.Errorf("outcome %+v; want no result", o.Outcome)
	}
}
