package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Output lines of a run whose deepflow MCP server connected.
const (
	outInit        = `{"type":"system","subtype":"init","model":"claude-haiku-5-5","mcp_servers":[{"name":"deepflow","status":"connected"}]}`
	outInitFailed  = `{"type":"system","subtype":"init","model":"claude-haiku-5-5","mcp_servers":[{"name":"deepflow","status":"failed"}]}`
	outAssistant   = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"ok"}]},"parent_tool_use_id":null}`
	outSubagent    = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"sub-done"}]},"parent_tool_use_id":"toolu_1"}`
	outResult      = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","modelUsage":{"claude-haiku-5-5":{"inputTokens":3,"outputTokens":5,"cacheReadInputTokens":7,"cacheCreationInputTokens":11}},"total_cost_usd":0.001}`
	outBackground1 = `{"type":"system","subtype":"background_tasks_changed","tasks":[{"id":"t1"}]}`
	outBackground0 = `{"type":"system","subtype":"background_tasks_changed","tasks":[]}`
	// outHandBackEcho is the echo Claude Code writes when a background
	// subagent hands its conclusion back to the main session.
	outHandBackEcho = `{"type":"user","message":{"role":"user","content":"Another Claude session sent a message"},"parent_tool_use_id":null,` +
		`"uuid":"00000000-0000-4000-8000-000000000001","isReplay":true,"isSynthetic":true,"origin":{"kind":"peer"}}`
)

func outEcho(uuid string) string {
	return `{"type":"user","message":{"role":"user","content":"hi"},"isReplay":true,"uuid":"` + uuid + `"}`
}

// watchExec is the exec fake whose output readers log each Next call, with
// the offset it reads from and whether the reader follows, in the fake's
// call log.
type watchExec struct{ *execFake }

func (w watchExec) OpenOutput(ctx context.Context, id ids.CommandID, stream agent.OutputStream, from int64, follow bool) (port.OutputReader, error) {
	rd, err := w.execFake.OpenOutput(ctx, id, stream, from, follow)
	if err != nil {
		return nil, err
	}
	return &watchReader{OutputReader: rd, f: w.execFake, cmd: id, pos: from, follow: follow}, nil
}

type watchReader struct {
	port.OutputReader
	f      *execFake
	cmd    ids.CommandID
	pos    int64
	follow bool
}

func (r *watchReader) Next(ctx context.Context) (agent.OutputItem, error) {
	r.f.mu.Lock()
	_ = r.f.record(ctx, "Next", r.cmd, r.pos, r.follow)
	r.f.mu.Unlock()
	it, err := r.OutputReader.Next(ctx)
	if err == nil {
		r.pos = fakeItemEnd(it)
	}
	return it, err
}

// timerClock is a manual clock that logs each timer in the exec fake's call
// log once the timer is armed.
type timerClock struct {
	*clocktest.Manual
	log *execFake
}

func (c timerClock) NewTimer(d time.Duration) clock.Timer {
	tm := c.Manual.NewTimer(d)
	c.log.mu.Lock()
	defer c.log.mu.Unlock()
	_ = c.log.record(context.Background(), "NewTimer", d)
	return tm
}

// countLocked counts the calls of method; f.mu is held.
func countLocked(f *recorder, method string) int {
	n := 0
	for _, c := range f.calls {
		if c.Method == method {
			n++
		}
	}
	return n
}

// lineRig is a rig with a running command of a new engineer run, whose
// Runner uses watchExec and timerClock.
type lineRig struct {
	*rig
	run   port.BegunRun
	cmd   ids.CommandID
	first port.Message
	ends  chan *claudecode.Follower
}

func newLineRig(t *testing.T) *lineRig {
	t.Helper()
	g := &lineRig{rig: newRig(t), ends: make(chan *claudecode.Follower, 2)}
	cfg := g.config()
	cfg.Exec = watchExec{g.exec}
	cfg.Clock = timerClock{Manual: g.clock, log: g.exec}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	g.r = r
	t.Cleanup(func() { _ = r.Close() })
	g.run = g.beginRun(t)
	g.cmd = ids.New[ids.CommandID]()
	g.exec.addCommand(g.cmd, port.CommandSpec{Run: g.run.Run})
	if err := g.store.RecordCommand(g.ctx, g.run.Run, g.cmd, ""); err != nil {
		t.Fatal(err)
	}
	g.first = port.Message{
		ID: "first-input", Purpose: agent.PurposeFirstInput,
		Text: "Read the message file at /srv/project/.workflow/sessions/s/r/message.md and follow it.",
	}
	return g
}

// start starts the run's processing line; its end callback sends the
// Follower to g.ends.
func (g *lineRig) start(t *testing.T) {
	t.Helper()
	spec := lineSpec{
		Run: g.run.Run, Session: g.run.Session, Kind: agent.KindEngineer, Command: g.cmd, First: g.first,
		End: func(_ context.Context, f *claudecode.Follower) { g.ends <- f },
	}
	if !g.r.followRun(g.ctx, spec) {
		t.Fatal("followRun refused the run")
	}
}

// out appends lines, each ending in a newline, to the command's stdout.
func (g *lineRig) out(t *testing.T, lines ...string) {
	t.Helper()
	if len(lines) > 0 {
		g.exec.appendOutput(t, g.cmd, agent.OutputStdout, strings.Join(lines, "\n")+"\n")
	}
}

// stdin waits until the command's stdin log has n entries and returns it.
func (g *lineRig) stdin(t *testing.T, n int) []inputCall {
	t.Helper()
	g.exec.await(t, fmt.Sprintf("%d stdin calls", n), func() bool { return len(g.exec.commands[g.cmd].stdin) >= n })
	return g.exec.stdinOf(t, g.cmd)
}

// settle waits until the line has read all stdout appended so far and
// finished handling it.
func (g *lineRig) settle(t *testing.T) {
	t.Helper()
	g.exec.await(t, "the line to read all output", func() bool {
		end := fakeStreamEnd(g.exec.commands[g.cmd].output[agent.OutputStdout])
		for _, c := range g.exec.calls {
			if c.Method == "Next" && c.Args[0] == g.cmd && c.Args[1] == end {
				return true
			}
		}
		return false
	})
	g.sync(t)
}

// sync returns once the line has finished what it was doing.
func (g *lineRig) sync(t *testing.T) {
	t.Helper()
	w, ok := g.r.lineOf(g.ctx, g.run.Run)
	if !ok {
		t.Fatal("the run has no processing line")
	}
	if err := w.(*line).do(g.ctx, func(context.Context) {}); err != nil {
		t.Fatalf("line request: %v", err)
	}
}

// timers waits until n timers were armed.
func (g *lineRig) timers(t *testing.T, n int) {
	t.Helper()
	g.exec.await(t, fmt.Sprintf("%d timers", n), func() bool { return countLocked(&g.exec.recorder, "NewTimer") >= n })
}

// confirmations waits until the store has n confirmations.
func (g *lineRig) confirmations(t *testing.T, n int) []call {
	t.Helper()
	g.store.await(t, fmt.Sprintf("%d confirmations", n), func() bool {
		return countLocked(&g.store.recorder, "RecordMessageConfirmed") >= n
	})
	return g.store.callsOf("RecordMessageConfirmed")
}

// end ends the command and returns the Follower the end callback got.
func (g *lineRig) end(t *testing.T) *claudecode.Follower {
	t.Helper()
	code := 0
	g.exec.endCommand(t, g.cmd, port.EndExited, &code)
	return receive(t, "the end callback", g.ends)
}

// closeRunner closes the Runner and checks that no end callback is left.
func (g *lineRig) closeRunner(t *testing.T) {
	t.Helper()
	if err := g.r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := len(g.ends); n != 0 {
		t.Errorf("%d end callbacks after the expected ones", n)
	}
}

func (g *lineRig) uuid(id agent.MessageID) string { return claudecode.MessageUUID(g.run.Run, id) }

func userLine(t *testing.T, text, uuid string) string {
	t.Helper()
	b, err := claudecode.UserLine(text, uuid)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// checkStdin compares the stdin log with want: a line's text, or "close".
func checkStdin(t *testing.T, got []inputCall, want ...string) {
	t.Helper()
	var texts []string
	for _, c := range got {
		if c.Data == nil {
			texts = append(texts, "close")
		} else {
			texts = append(texts, string(c.Data))
		}
	}
	if strings.Join(texts, "|") != strings.Join(want, "|") {
		t.Errorf("stdin:\n%q\nwant:\n%q", texts, want)
	}
}

func checkNoEnd(t *testing.T, g *lineRig) {
	t.Helper()
	select {
	case <-g.ends:
		t.Fatal("the end callback fired while the command runs")
	default:
	}
}

const samplesDir = "../claudecode/testdata"

// sampleOutput returns the stdout lines of a Claude Code sample. The samples
// were recorded without deepflow's MCP server configured, so the first init
// event is given a connected deepflow server.
func sampleOutput(t *testing.T, file string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(samplesDir, file))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	var ev map[string]any
	if err = json.Unmarshal([]byte(lines[0]), &ev); err != nil || ev["subtype"] != "init" {
		t.Fatalf("%s: the first line is not an init event (%v)", file, err)
	}
	ev["mcp_servers"] = []map[string]string{{"name": agent.MCPServerName, "status": "connected"}}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	lines[0] = string(b)
	return lines
}

// sampleWrite is a message the manifest says was written after stdout line
// After (-1: before any).
type sampleWrite struct {
	After int
	Text  string
}

// sampleWrites returns the message writes of a sample in order.
func sampleWrites(t *testing.T, file string) []sampleWrite {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(samplesDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files []struct {
			File    string `json:"file"`
			Actions []struct {
				After  int    `json:"after_stdout_line"`
				Action string `json:"action"`
				Kind   string `json:"kind"`
				Bytes  string `json:"bytes"`
			} `json:"stdin_and_signals"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, f := range m.Files {
		if f.File != file {
			continue
		}
		var out []sampleWrite
		for _, a := range f.Actions {
			if a.Action != "write" || a.Kind != "message" {
				continue
			}
			var msg struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			}
			if err := json.Unmarshal([]byte(a.Bytes), &msg); err != nil {
				t.Fatal(err)
			}
			out = append(out, sampleWrite{a.After, msg.Message.Content})
		}
		return out
	}
	t.Fatalf("%s is not in the manifest", file)
	return nil
}

// TestLineWritesFirstInputThenFollows checks the first stdin write and that
// its echo records the confirmation at the clock's time.
func TestLineWritesFirstInputThenFollows(t *testing.T) {
	g := newLineRig(t)
	startedAt := g.clock.Now()
	g.start(t)
	checkStdin(t, g.stdin(t, 1), userLine(t, g.first.Text, g.uuid(g.first.ID)))
	g.sync(t)
	if ws := g.store.callsOf("RecordMessageWritten"); len(ws) != 1 || ws[0].Args[1] != g.first.ID || !ws[0].Args[2].(time.Time).Equal(startedAt) {
		t.Errorf("RecordMessageWritten calls %+v, want one for the first input at %v", ws, startedAt)
	}

	g.clock.Advance(time.Minute)
	g.out(t, outInit, outEcho(g.uuid(g.first.ID)))
	c := g.confirmations(t, 1)[0]
	if c.Args[0] != g.run.Run || c.Args[1] != g.first.ID || !c.Args[2].(time.Time).Equal(g.clock.Now()) || c.Tenant != testTenant {
		t.Errorf("RecordMessageConfirmed %+v, want run %s, message %s at %v in %s", c, g.run.Run, g.first.ID, g.clock.Now(), testTenant)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestLineRetriesFirstInputWhileStarting checks that a not-written first
// input is retried at the retry interval while the command runs and no
// longer once it ended.
func TestLineRetriesFirstInputWhileStarting(t *testing.T) {
	notWritten := inputResult{result: port.InputNotWritten}
	t.Run("retried while running", func(t *testing.T) {
		g := newLineRig(t)
		g.exec.scriptWrites(t, g.cmd, notWritten, notWritten)
		g.start(t)
		g.stdin(t, 1)
		g.timers(t, 1)
		if n := len(g.exec.callsOf("Command")); n != 0 {
			t.Errorf("%d Command calls before the retry interval passed", n)
		}
		g.clock.Advance(g.r.cfg.Settings.RetryInterval)
		g.stdin(t, 2)
		g.timers(t, 2)
		g.clock.Advance(g.r.cfg.Settings.RetryInterval)
		first := userLine(t, g.first.Text, g.uuid(g.first.ID))
		in := g.stdin(t, 3)
		checkStdin(t, in, first, first, first)
		if in[0].Result != port.InputNotWritten || in[1].Result != port.InputNotWritten || in[2].Result != port.InputWritten {
			t.Errorf("stdin results %+v", in)
		}
		if n := len(g.exec.callsOf("Command")); n != 2 {
			t.Errorf("%d Command calls, want one before each retry", n)
		}
		g.end(t)
		g.closeRunner(t)
	})
	t.Run("stopped once ended", func(t *testing.T) {
		g := newLineRig(t)
		g.exec.scriptWrites(t, g.cmd, notWritten, notWritten)
		g.start(t)
		g.stdin(t, 1)
		g.timers(t, 1)
		g.end(t)
		g.clock.Advance(g.r.cfg.Settings.RetryInterval)
		g.closeRunner(t)
		if in := g.exec.stdinOf(t, g.cmd); len(in) != 1 {
			t.Errorf("stdin %+v, want only the first attempt", in)
		}
	})
}

// TestLineRetriesCloseWhileRunning checks that a close exec did not make is
// retried at the retry interval while the command runs.
func TestLineRetriesCloseWhileRunning(t *testing.T) {
	g := newLineRig(t)
	g.exec.scriptCloses(t, g.cmd, inputResult{result: port.InputNotWritten})
	g.start(t)
	g.stdin(t, 1)
	g.out(t, outInit, outEcho(g.uuid(g.first.ID)), outAssistant, outResult)
	in := g.stdin(t, 2)
	if in[1].Data != nil || in[1].Result != port.InputNotWritten {
		t.Fatalf("second stdin call %+v, want a close that was not made", in[1])
	}
	g.timers(t, 1)
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	if in := g.stdin(t, 3); in[2].Data != nil || in[2].Result != port.InputWritten {
		t.Errorf("third stdin call %+v, want the close", in[2])
	}
	if n := len(g.exec.callsOf("Command")); n != 1 {
		t.Errorf("%d Command calls, want one before the retry", n)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestLineClosesAfterLastAck replays stdin-three-messages.jsonl with the
// manifest's writes: stdin is closed after the last result with nothing
// pending, never before.
func TestLineClosesAfterLastAck(t *testing.T) {
	const file = "stdin-three-messages.jsonl"
	g := newLineRig(t)
	lines := sampleOutput(t, file)
	writes := sampleWrites(t, file)
	last := len(lines) - 1
	g.start(t)
	g.stdin(t, 1)

	want := []string{userLine(t, g.first.Text, g.uuid(g.first.ID))}
	next := 0
	for i, w := range writes[1:] {
		g.out(t, lines[next:w.After+1]...)
		next = w.After + 1
		id := agent.MessageID(fmt.Sprintf("message-%d", i+1))
		if d, err := g.r.Send(g.ctx, g.run.Run, id, w.Text); err != nil || d != agent.DeliveryWritten {
			t.Fatalf("Send %s = %q, %v; want written", id, d, err)
		}
		want = append(want, userLine(t, w.Text, g.uuid(id)))
	}
	g.out(t, lines[next:last]...)
	g.settle(t)
	g.confirmations(t, len(writes))
	checkStdin(t, g.exec.stdinOf(t, g.cmd), want...)

	g.out(t, lines[last])
	checkStdin(t, g.stdin(t, len(want)+1), append(want, "close")...)
	checkNoEnd(t, g)
	if f := g.end(t); len(f.Summary().Pending) != 0 {
		t.Errorf("pending at the end: %+v", f.Summary().Pending)
	}
	g.closeRunner(t)
}

// TestLineWaitsForBackgroundTasks replays usage-background-subagent.jsonl:
// no close at the first result while a background task runs, a close at the
// turn end after the task count fell to zero.
func TestLineWaitsForBackgroundTasks(t *testing.T) {
	g := newLineRig(t)
	lines := sampleOutput(t, "usage-background-subagent.jsonl")
	first := userLine(t, g.first.Text, g.uuid(g.first.ID))
	g.start(t)
	g.stdin(t, 1)

	g.out(t, lines[:14]...)
	g.settle(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), first)
	g.out(t, lines[14:24]...)
	g.settle(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), first)
	g.out(t, lines[24])
	checkStdin(t, g.stdin(t, 2), first, "close")
	g.end(t)
	g.closeRunner(t)
}

// TestLineReadsUntilExit feeds a hand-back turn after the close: the end
// callback fires once, after the output ended, at no result event.
func TestLineReadsUntilExit(t *testing.T) {
	g := newLineRig(t)
	first := userLine(t, g.first.Text, g.uuid(g.first.ID))
	g.start(t)
	g.stdin(t, 1)

	g.out(t, outInit, outEcho(g.uuid(g.first.ID)), outAssistant, outBackground1, outResult)
	g.settle(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), first)
	g.out(t, outSubagent, outBackground0, outInit, outHandBackEcho, outAssistant, outResult)
	checkStdin(t, g.stdin(t, 2), first, "close")
	g.settle(t)
	checkNoEnd(t, g)
	g.out(t, outInit, outResult)
	g.settle(t)
	checkNoEnd(t, g)

	s := g.end(t).Summary()
	if s.Inits != 3 || s.Results != 3 || s.BackgroundTasks != 0 || len(s.Pending) != 0 {
		t.Errorf("summary at the end: %+v", s)
	}
	g.closeRunner(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), first, "close")
}

// TestLineUncertainFirstInputCloses checks that a first input whose write
// result is unknown closes stdin at once.
func TestLineUncertainFirstInputCloses(t *testing.T) {
	g := newLineRig(t)
	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
	g.start(t)
	checkStdin(t, g.stdin(t, 2), userLine(t, g.first.Text, g.uuid(g.first.ID)), "close")
	if ws := g.store.callsOf("RecordMessageWritten"); len(ws) != 0 {
		t.Errorf("RecordMessageWritten %+v for an unknown write", ws)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestLineUncertainWriteBlocks checks that a user message whose write result
// is unknown blocks later writes until its echo.
func TestLineUncertainWriteBlocks(t *testing.T) {
	g := newLineRig(t)
	g.start(t)
	g.stdin(t, 1)
	g.out(t, outInit, outEcho(g.uuid(g.first.ID)), outAssistant)
	g.settle(t)

	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryUnknown {
		t.Fatalf("Send m1 = %q, %v; want unknown", d, err)
	}
	if d, err := g.r.Send(g.ctx, g.run.Run, "m2", "two"); err != nil || d != agent.DeliveryNotDelivered {
		t.Fatalf("Send m2 = %q, %v; want not delivered", d, err)
	}
	g.out(t, outEcho(g.uuid("m1")))
	g.confirmations(t, 2)
	g.sync(t)
	if d, err := g.r.Send(g.ctx, g.run.Run, "m3", "three"); err != nil || d != agent.DeliveryWritten {
		t.Fatalf("Send m3 = %q, %v; want written", d, err)
	}
	checkStdin(t, g.exec.stdinOf(t, g.cmd),
		userLine(t, g.first.Text, g.uuid(g.first.ID)), userLine(t, "one", g.uuid("m1")), userLine(t, "three", g.uuid("m3")))
	g.end(t)
	g.closeRunner(t)
}

// checkInterrupt checks that data is an interrupt request with a request id.
func checkInterrupt(t *testing.T, data []byte) {
	t.Helper()
	var req struct {
		Type      string `json:"type"`
		RequestID string `json:"request_id"`
		Request   struct {
			Subtype string `json:"subtype"`
		} `json:"request"`
	}
	if err := json.Unmarshal(data, &req); err != nil || req.Type != "control_request" || req.Request.Subtype != "interrupt" || req.RequestID == "" {
		t.Errorf("stdin line %q is not an interrupt request (%v)", data, err)
	}
}

// TestLineStopsWhenMCPNotConnected checks that a first init listing deepflow
// as failed makes the line write an interrupt request and close stdin,
// record no stop and write nothing else.
func TestLineStopsWhenMCPNotConnected(t *testing.T) {
	g := newLineRig(t)
	g.start(t)
	g.stdin(t, 1)
	g.out(t, outInitFailed, outEcho(g.uuid(g.first.ID)), outAssistant)
	in := g.stdin(t, 3)
	checkInterrupt(t, in[1].Data)
	if in[2].Data != nil {
		t.Errorf("third stdin call %q, want the close", in[2].Data)
	}
	g.settle(t)
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryNotDelivered {
		t.Errorf("Send after the close = %q, %v; want not delivered", d, err)
	}
	g.out(t, outResult)
	g.settle(t)
	if got := g.exec.stdinOf(t, g.cmd); len(got) != 3 {
		t.Errorf("stdin has %d calls, want the first input, the interrupt and the close", len(got))
	}
	if c := g.store.callsOf("RecordStop"); len(c) != 0 {
		t.Errorf("RecordStop %+v", c)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestLineIgnoresLaterInitMCP checks that a later init listing deepflow as
// failed writes nothing.
func TestLineIgnoresLaterInitMCP(t *testing.T) {
	g := newLineRig(t)
	g.start(t)
	g.stdin(t, 1)
	g.out(t, outInit, outEcho(g.uuid(g.first.ID)), outAssistant, outInitFailed, outAssistant)
	g.settle(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), userLine(t, g.first.Text, g.uuid(g.first.ID)))
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryWritten {
		t.Errorf("Send = %q, %v; want written", d, err)
	}
	g.end(t)
	g.closeRunner(t)
}
