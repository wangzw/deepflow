package runner

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// liveRig returns a lineRig whose line wrote the first input and saw it
// confirmed in a running turn.
func liveRig(t *testing.T) *lineRig {
	t.Helper()
	g := newLineRig(t)
	g.start(t)
	g.stdin(t, 1)
	g.out(t, outInit, outEcho(g.uuid(g.first.ID)), outAssistant)
	g.confirmations(t, 1)
	g.settle(t)
	return g
}

// registered returns the message id registered on run with purpose p.
func registered(g *lineRig, run ids.RunID, p agent.MessagePurpose) []port.Message {
	var out []port.Message
	for _, c := range g.store.callsOf("RecordMessage") {
		if m := c.Args[1].(port.Message); c.Args[0] == run && m.Purpose == p {
			out = append(out, m)
		}
	}
	return out
}

func stopLevels(g *lineRig) []port.StopLevel {
	var out []port.StopLevel
	for _, c := range g.store.callsOf("RecordStop") {
		out = append(out, c.Args[1].(port.StopLevel))
	}
	return out
}

// TestSendWrittenAndConfirmed checks validation, a written message, its
// confirmation, and that repeats write nothing.
func TestSendWrittenAndConfirmed(t *testing.T) {
	g := liveRig(t)
	for _, c := range []struct {
		id   agent.MessageID
		text string
	}{{"", "hello"}, {"bad id", "hello"}, {"m1", " \n"}, {"m1", "\xff"}} {
		if _, err := g.r.Send(g.ctx, g.run.Run, c.id, c.text); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("Send(%q, %q) error %v, want ErrInvalidRequest", c.id, c.text, err)
		}
	}
	if ms := registered(g, g.run.Run, agent.PurposeUser); len(ms) != 0 {
		t.Errorf("invalid messages registered: %+v", ms)
	}

	g.clock.Advance(time.Minute)
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "hello"); err != nil || d != agent.DeliveryWritten {
		t.Fatalf("Send = %q, %v; want written", d, err)
	}
	if ms := registered(g, g.run.Run, agent.PurposeUser); len(ms) != 1 || ms[0] != (port.Message{ID: "m1", Purpose: agent.PurposeUser, Text: "hello"}) {
		t.Errorf("registered %+v", ms)
	}
	if r, _ := g.store.runOf(g.run.Run); !r.messages[1].WrittenAt.Equal(g.clock.Now()) {
		t.Errorf("message state %+v, want written at %v", r.messages[1], g.clock.Now())
	}
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "hello"); err != nil || d != agent.DeliveryWritten {
		t.Errorf("repeated Send = %q, %v; want written", d, err)
	}
	g.out(t, outEcho(g.uuid("m1")))
	g.confirmations(t, 2)
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "hello"); err != nil || d != agent.DeliveryConfirmed {
		t.Errorf("Send after the echo = %q, %v; want confirmed", d, err)
	}
	checkStdin(t, g.exec.stdinOf(t, g.cmd), userLine(t, g.first.Text, g.uuid(g.first.ID)), userLine(t, "hello", g.uuid("m1")))
	g.end(t)
	g.closeRunner(t)
}

// TestSendNotDelivered checks a closed stdin, an unconfirmed uncertain write
// and a run without a line: the message is registered and nothing written.
func TestSendNotDelivered(t *testing.T) {
	check := func(t *testing.T, g *lineRig, run ids.RunID, writes int) {
		t.Helper()
		if d, err := g.r.Send(g.ctx, run, "late", "hello"); err != nil || d != agent.DeliveryNotDelivered {
			t.Errorf("Send = %q, %v; want not delivered", d, err)
		}
		if d, err := g.r.Send(g.ctx, run, "late", "hello"); err != nil || d != agent.DeliveryNotDelivered {
			t.Errorf("repeated Send = %q, %v; want not delivered", d, err)
		}
		if ms := registered(g, run, agent.PurposeUser); len(ms) == 0 || ms[len(ms)-1].ID != "late" {
			t.Errorf("registered %+v, want the message", ms)
		}
		if n := len(g.exec.callsOf("WriteInput")); n != writes {
			t.Errorf("%d WriteInput calls, want %d", n, writes)
		}
	}
	t.Run("after the close", func(t *testing.T) {
		g := liveRig(t)
		g.out(t, outResult)
		g.stdin(t, 2)
		g.settle(t)
		check(t, g, g.run.Run, 1)
	})
	t.Run("during an uncertain write", func(t *testing.T) {
		g := liveRig(t)
		g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
		if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryUnknown {
			t.Fatalf("Send = %q, %v; want unknown", d, err)
		}
		check(t, g, g.run.Run, 2)
		if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryUnknown {
			t.Errorf("repeated Send of the uncertain message = %q, %v; want unknown", d, err)
		}
	})
	t.Run("without a line", func(t *testing.T) {
		g := newLineRig(t)
		check(t, g, g.beginRun(t).Run, 0)
	})
}

// TestRequestStopQueuedAfterFirstInput checks that a stop requested while
// the first input waits for its retry is written right after it.
func TestRequestStopQueuedAfterFirstInput(t *testing.T) {
	g := newLineRig(t)
	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputNotWritten})
	g.start(t)
	g.stdin(t, 1)
	g.timers(t, 1)
	if err := g.r.RequestStop(g.ctx, g.run.Run); err != nil {
		t.Fatalf("RequestStop: %v", err)
	}
	stops := registered(g, g.run.Run, agent.PurposeStop)
	if len(stops) != 1 || stops[0].Text != stopMessage {
		t.Fatalf("stop messages registered %+v", stops)
	}
	if r, _ := g.store.runOf(g.run.Run); r.rec.StopRequestedAt.IsZero() {
		t.Error("no stop time recorded")
	}
	if n := len(g.exec.stdinOf(t, g.cmd)); n != 1 {
		t.Errorf("%d stdin calls before the first input was written", n)
	}
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	first := userLine(t, g.first.Text, g.uuid(g.first.ID))
	checkStdin(t, g.stdin(t, 3), first, first, userLine(t, stopMessage, g.uuid(stops[0].ID)))
	g.end(t)
	g.closeRunner(t)
}

// TestRequestStopIdempotent checks that a repeated stop writes nothing more.
func TestRequestStopIdempotent(t *testing.T) {
	g := liveRig(t)
	for range 2 {
		if err := g.r.RequestStop(g.ctx, g.run.Run); err != nil {
			t.Fatalf("RequestStop: %v", err)
		}
	}
	stops := registered(g, g.run.Run, agent.PurposeStop)
	if len(stops) != 1 {
		t.Fatalf("stop messages registered %+v", stops)
	}
	g.sync(t)
	checkStdin(t, g.exec.stdinOf(t, g.cmd), userLine(t, g.first.Text, g.uuid(g.first.ID)), userLine(t, stopMessage, g.uuid(stops[0].ID)))
	if got := stopLevels(g); !reflect.DeepEqual(got, []port.StopLevel{port.StopLevelStop, port.StopLevelStop}) {
		t.Errorf("RecordStop levels %q", got)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestRequestStopDuringUncertainWrite checks that a stop during an
// unconfirmed uncertain write is recorded and not written.
func TestRequestStopDuringUncertainWrite(t *testing.T) {
	g := liveRig(t)
	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryUnknown {
		t.Fatalf("Send = %q, %v; want unknown", d, err)
	}
	if err := g.r.RequestStop(g.ctx, g.run.Run); err != nil {
		t.Fatalf("RequestStop: %v", err)
	}
	if r, _ := g.store.runOf(g.run.Run); r.rec.StopRequestedAt.IsZero() {
		t.Error("no stop time recorded")
	}
	if stops := registered(g, g.run.Run, agent.PurposeStop); len(stops) != 0 {
		t.Errorf("stop messages registered %+v", stops)
	}
	g.sync(t)
	if n := len(g.exec.stdinOf(t, g.cmd)); n != 2 {
		t.Errorf("%d stdin calls, want the first input and the uncertain message", n)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestInterruptWritesControlRequest checks the interrupt request, its record
// and that a repeat writes nothing more.
func TestInterruptWritesControlRequest(t *testing.T) {
	g := liveRig(t)
	for range 2 {
		if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || err != nil {
			t.Fatalf("Interrupt = %+v, %v", o, err)
		}
	}
	in := g.exec.stdinOf(t, g.cmd)
	if len(in) != 2 {
		t.Fatalf("stdin %+v, want the first input and one interrupt request", in)
	}
	checkInterrupt(t, in[1].Data)
	if r, _ := g.store.runOf(g.run.Run); !r.rec.Interrupted {
		t.Error("the interrupt is not recorded")
	}
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryWritten {
		t.Errorf("Send after the interrupt = %q, %v; want written", d, err)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestInterruptNotDelivered checks agent.ErrNotDelivered with nothing
// recorded for a closed stdin, an unconfirmed uncertain write and a command
// without a line.
func TestInterruptNotDelivered(t *testing.T) {
	check := func(t *testing.T, g *lineRig, run ids.RunID, writes int) {
		t.Helper()
		if o, err := g.r.Interrupt(g.ctx, run); o != nil || !errors.Is(err, agent.ErrNotDelivered) {
			t.Errorf("Interrupt = %+v, %v; want ErrNotDelivered", o, err)
		}
		if levels := stopLevels(g); len(levels) != 0 {
			t.Errorf("RecordStop levels %q", levels)
		}
		if n := len(g.exec.callsOf("WriteInput")); n != writes {
			t.Errorf("%d WriteInput calls, want %d", n, writes)
		}
	}
	t.Run("closed stdin", func(t *testing.T) {
		g := liveRig(t)
		g.out(t, outResult)
		g.stdin(t, 2)
		g.settle(t)
		check(t, g, g.run.Run, 1)
	})
	t.Run("uncertain write", func(t *testing.T) {
		g := liveRig(t)
		g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
		if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryUnknown {
			t.Fatalf("Send = %q, %v; want unknown", d, err)
		}
		check(t, g, g.run.Run, 2)
	})
	t.Run("no line", func(t *testing.T) {
		g := newLineRig(t)
		check(t, g, g.run.Run, 0)
	})
}

// TestInterruptUncertainClosesStdin checks that an interrupt request whose
// write result is unknown closes stdin at once.
func TestInterruptUncertainClosesStdin(t *testing.T) {
	g := liveRig(t)
	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputUnknown})
	if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || err != nil {
		t.Fatalf("Interrupt = %+v, %v", o, err)
	}
	in := g.stdin(t, 3)
	checkInterrupt(t, in[1].Data)
	if in[2].Data != nil {
		t.Errorf("third stdin call %q, want the close", in[2].Data)
	}
	if d, err := g.r.Send(g.ctx, g.run.Run, "m1", "one"); err != nil || d != agent.DeliveryNotDelivered {
		t.Errorf("Send after the close = %q, %v; want not delivered", d, err)
	}
	g.end(t)
	g.closeRunner(t)
}

// TestInterruptNotWrittenWritesAgain checks that an interrupt request exec
// did not write gives agent.ErrNotDelivered with the interrupt recorded, and
// that the next Interrupt writes the request again.
func TestInterruptNotWrittenWritesAgain(t *testing.T) {
	g := liveRig(t)
	g.exec.scriptWrites(t, g.cmd, inputResult{result: port.InputNotWritten})
	if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || !errors.Is(err, agent.ErrNotDelivered) {
		t.Fatalf("Interrupt = %+v, %v; want ErrNotDelivered", o, err)
	}
	if r, _ := g.store.runOf(g.run.Run); !r.rec.Interrupted {
		t.Error("the interrupt is not recorded")
	}
	if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || err != nil {
		t.Fatalf("second Interrupt = %+v, %v", o, err)
	}
	in := g.exec.stdinOf(t, g.cmd)
	if len(in) != 3 || in[1].Result != port.InputNotWritten || in[2].Result != port.InputWritten {
		t.Fatalf("stdin %+v, want the first input, the interrupt request not written and written again", in)
	}
	checkInterrupt(t, in[1].Data)
	checkInterrupt(t, in[2].Data)
	g.end(t)
	g.closeRunner(t)
}

// TestQueuedInterruptNotWrittenWritesAgain checks that an interrupt request
// queued behind a first input that waits for its retry, and then not written
// by exec, is logged and written again by the next Interrupt.
func TestQueuedInterruptNotWrittenWritesAgain(t *testing.T) {
	g := newLineRig(t)
	notWritten := inputResult{result: port.InputNotWritten}
	g.exec.scriptWrites(t, g.cmd, notWritten, inputResult{result: port.InputWritten}, notWritten)
	g.start(t)
	g.stdin(t, 1)
	g.timers(t, 1)
	if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || err != nil {
		t.Fatalf("Interrupt while the first input waits = %+v, %v", o, err)
	}
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	in := g.stdin(t, 3)
	if in[1].Result != port.InputWritten || in[2].Result != port.InputNotWritten {
		t.Fatalf("stdin %+v, want the first input written on its retry and the queued interrupt request not written", in)
	}
	checkInterrupt(t, in[2].Data)
	g.sync(t)
	if line := logLine(g, "interrupt request was not written"); !strings.Contains(line, "run="+string(g.run.Run)) {
		t.Errorf("log line %q does not name the run", line)
	}
	if o, err := g.r.Interrupt(g.ctx, g.run.Run); o != nil || err != nil {
		t.Fatalf("second Interrupt = %+v, %v", o, err)
	}
	in = g.exec.stdinOf(t, g.cmd)
	if len(in) != 4 || in[3].Result != port.InputWritten {
		t.Fatalf("stdin has %d calls, want the second Interrupt to write the request again", len(in))
	}
	checkInterrupt(t, in[3].Data)
	g.end(t)
	g.closeRunner(t)
}

// TestRequestStopNotWrittenLogged checks that a queued stop message exec did
// not write is logged by run, message and result, without its text.
func TestRequestStopNotWrittenLogged(t *testing.T) {
	g := newLineRig(t)
	notWritten := inputResult{result: port.InputNotWritten}
	g.exec.scriptWrites(t, g.cmd, notWritten, inputResult{result: port.InputWritten}, notWritten)
	g.start(t)
	g.stdin(t, 1)
	g.timers(t, 1)
	if err := g.r.RequestStop(g.ctx, g.run.Run); err != nil {
		t.Fatalf("RequestStop: %v", err)
	}
	stops := registered(g, g.run.Run, agent.PurposeStop)
	if len(stops) != 1 {
		t.Fatalf("stop messages registered %+v", stops)
	}
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	if in := g.stdin(t, 3); in[2].Result != port.InputNotWritten {
		t.Fatalf("stdin %+v, want the stop message not written", in)
	}
	g.sync(t)
	line := logLine(g, "stop message was not written")
	for _, want := range []string{"run=" + string(g.run.Run), "message=" + string(stops[0].ID), "result=" + string(port.InputNotWritten)} {
		if !strings.Contains(line, want) {
			t.Errorf("log line %q lacks %s", line, want)
		}
	}
	if strings.Contains(g.logs.String(), stopMessage) {
		t.Error("the log carries the stop message's text")
	}
	g.end(t)
	g.closeRunner(t)
}

// logLine returns the first log line that contains msg, or "" when none does.
func logLine(g *lineRig, msg string) string {
	for l := range strings.Lines(g.logs.String()) {
		if strings.Contains(l, msg) {
			return l
		}
	}
	return ""
}

// TestTerminateUsesCancel checks that termination is recorded and cancels
// the command, again on a repeat, and that a cancel error is returned.
func TestTerminateUsesCancel(t *testing.T) {
	g := newLineRig(t)
	for range 2 {
		if o, err := g.r.Terminate(g.ctx, g.run.Run); o != nil || err != nil {
			t.Fatalf("Terminate = %+v, %v", o, err)
		}
	}
	if r, _ := g.store.runOf(g.run.Run); !r.rec.TerminatedByUser {
		t.Error("the termination is not recorded")
	}
	cancels := g.exec.callsOf("Cancel")
	if len(cancels) != 2 || cancels[0].Args[0] != g.cmd || cancels[0].Tenant != testTenant {
		t.Errorf("Cancel calls %+v, want two of the run's command", cancels)
	}
	g.exec.fail("Cancel", errBoom)
	if _, err := g.r.Terminate(g.ctx, g.run.Run); !errors.Is(err, errBoom) {
		t.Errorf("Terminate error %v, want the cancel error", err)
	}
}

// TestControlsWithoutCommand checks that stop, interrupt and terminate of a
// run without a command are only recorded.
func TestControlsWithoutCommand(t *testing.T) {
	g := newLineRig(t)
	run := g.beginRun(t).Run
	if err := g.r.RequestStop(g.ctx, run); err != nil {
		t.Errorf("RequestStop: %v", err)
	}
	if o, err := g.r.Interrupt(g.ctx, run); o != nil || err != nil {
		t.Errorf("Interrupt = %+v, %v", o, err)
	}
	if o, err := g.r.Terminate(g.ctx, run); o != nil || err != nil {
		t.Errorf("Terminate = %+v, %v", o, err)
	}
	r, _ := g.store.runOf(run)
	if r.rec.StopRequestedAt.IsZero() || !r.rec.Interrupted || !r.rec.TerminatedByUser {
		t.Errorf("run record %+v, want every stop level recorded", r.rec)
	}
	if stops := registered(g, run, agent.PurposeStop); len(stops) != 0 {
		t.Errorf("stop messages registered %+v", stops)
	}
	if m := g.exec.methods(); len(m) != 0 {
		t.Errorf("exec calls %q", m)
	}
}

// TestControlsAfterOutcome checks that a run with an outcome returns it and
// records no stop.
func TestControlsAfterOutcome(t *testing.T) {
	g := newLineRig(t)
	want := agent.Outcome{Kind: agent.OutcomeNoResult, Problems: []string{"no result file"}}
	if err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{Run: g.run.Run, Outcome: want, EndedAt: g.clock.Now(), SessionAfter: agent.SessionIdle}); err != nil {
		t.Fatal(err)
	}
	if err := g.r.RequestStop(g.ctx, g.run.Run); err != nil {
		t.Errorf("RequestStop: %v", err)
	}
	for name, op := range map[string]func() (*agent.Outcome, error){
		"Interrupt": func() (*agent.Outcome, error) { return g.r.Interrupt(g.ctx, g.run.Run) },
		"Terminate": func() (*agent.Outcome, error) { return g.r.Terminate(g.ctx, g.run.Run) },
	} {
		if o, err := op(); err != nil || o == nil || !reflect.DeepEqual(*o, want) {
			t.Errorf("%s = %+v, %v; want the stored outcome", name, o, err)
		}
	}
	if levels := stopLevels(g); len(levels) != 0 {
		t.Errorf("RecordStop levels %q", levels)
	}
	if m := g.exec.methods(); len(m) != 0 {
		t.Errorf("exec calls %q", m)
	}
}

// TestControlsUnknownRun checks agent.ErrUnknownRun from every control.
func TestControlsUnknownRun(t *testing.T) {
	g := newLineRig(t)
	run := ids.New[ids.RunID]()
	if _, err := g.r.Send(g.ctx, run, "m1", "hello"); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("Send error %v", err)
	}
	if err := g.r.RequestStop(g.ctx, run); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("RequestStop error %v", err)
	}
	if _, err := g.r.Interrupt(g.ctx, run); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("Interrupt error %v", err)
	}
	if _, err := g.r.Terminate(g.ctx, run); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("Terminate error %v", err)
	}
}
