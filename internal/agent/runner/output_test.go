package runner

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

func lineEvent(text string, offset int64) outputEvent {
	return outputEvent{line: []byte(text), offset: offset}
}

// TestOutputSplitsLinesAndGaps checks the splitting of output items into
// lines, and that a gap reaches the Follower of a line.
func TestOutputSplitsLinesAndGaps(t *testing.T) {
	t.Run("splitter", func(t *testing.T) {
		s := splitter{max: maxLineSize}
		var got []outputEvent
		got = append(got, s.push(agent.OutputItem{Offset: 0, Data: []byte(`{"a":1}` + "\n" + `{"b"`)})...)
		got = append(got, s.push(agent.OutputItem{Offset: 12, Data: []byte(`:2}` + "\n" + `{"c":3}` + "\n" + `{"d":4}` + "\n" + `{"e"`)})...)
		got = append(got, s.push(agent.OutputItem{Offset: 36, Gap: &agent.Gap{From: 36, To: 46}})...)
		got = append(got, s.push(agent.OutputItem{Offset: 46, Data: []byte(`:5}` + "\n" + `{"f":6}` + "\n" + `{"g"`)})...)
		got = append(got, s.end()...)
		want := []outputEvent{
			lineEvent(`{"a":1}`, 0), lineEvent(`{"b":2}`, 8), lineEvent(`{"c":3}`, 16), lineEvent(`{"d":4}`, 24),
			{gap: true, offset: 36},
			lineEvent(`:5}`, 46), lineEvent(`{"f":6}`, 50), lineEvent(`{"g"`, 58),
			{end: true},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("events:\n%+v\nwant:\n%+v", got, want)
		}
	})
	t.Run("too long", func(t *testing.T) {
		s := splitter{max: 8}
		var got []outputEvent
		got = append(got, s.push(agent.OutputItem{Offset: 0, Data: []byte("0123456")})...)
		got = append(got, s.push(agent.OutputItem{Offset: 7, Data: []byte("789\nok\n0123456789")})...)
		got = append(got, s.end()...)
		want := []outputEvent{{tooLong: true, offset: 0}, lineEvent("ok", 11), {tooLong: true, offset: 14}, {end: true}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("events:\n%+v\nwant:\n%+v", got, want)
		}
	})
	t.Run("line", func(t *testing.T) {
		g := newLineRig(t)
		g.start(t)
		g.stdin(t, 1)
		echo := outEcho(g.uuid(g.first.ID))
		g.exec.appendOutput(t, g.cmd, agent.OutputStdout, outInit[:20])
		g.exec.appendOutput(t, g.cmd, agent.OutputStdout, outInit[20:]+"\nnot json at all\n"+echo+"\n"+outAssistant[:10])
		g.exec.appendGap(t, g.cmd, agent.OutputStdout, 100)
		s := g.end(t).Summary()
		if s.Inits != 1 || !s.LastTurnInGap || len(s.Pending) != 0 {
			t.Errorf("summary %+v, want one init, the last turn in a gap and the first input confirmed", s)
		}
		g.closeRunner(t)
		logs := g.logs.String()
		if !strings.Contains(logs, "undecodable") || !strings.Contains(logs, string(g.run.Run)) || !strings.Contains(logs, "offset=") {
			t.Errorf("no log line naming the undecodable line's run and offset:\n%s", logs)
		}
		if strings.Contains(logs, "not json") {
			t.Errorf("the log holds output text:\n%s", logs)
		}
	})
}

// TestOutputReopensAfterReadError checks that a read error reopens the stream
// at the last offset after the retry interval, keeping the partial line.
func TestOutputReopensAfterReadError(t *testing.T) {
	g := newLineRig(t)
	events := make(chan outputEvent)
	ctx, cancel := context.WithCancel(g.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.r.readOutput(ctx, g.run.Run, g.cmd, 0, events)
	}()
	defer func() {
		cancel()
		<-done
	}()

	g.exec.appendOutput(t, g.cmd, agent.OutputStdout, `{"a":1}`+"\n"+`{"b"`)
	if ev := receive(t, "the first line", events); !reflect.DeepEqual(ev, lineEvent(`{"a":1}`, 0)) {
		t.Fatalf("first event %+v", ev)
	}
	g.exec.failRead(t, g.cmd, agent.OutputStdout, errBoom)
	g.timers(t, 1)
	g.exec.appendOutput(t, g.cmd, agent.OutputStdout, `:2}`+"\n")
	if n := len(g.exec.callsOf("OpenOutput")); n != 1 {
		t.Errorf("%d OpenOutput calls before the retry interval passed", n)
	}
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	if ev := receive(t, "the joined line", events); !reflect.DeepEqual(ev, lineEvent(`{"b":2}`, 8)) {
		t.Fatalf("second event %+v", ev)
	}
	opens := g.exec.callsOf("OpenOutput")
	if len(opens) != 2 || opens[1].Args[2] != int64(12) || opens[1].Args[3] != true {
		t.Errorf("OpenOutput calls %+v, want a second one following from offset 12", opens)
	}
	code := 0
	g.exec.endCommand(t, g.cmd, port.EndExited, &code)
	if ev := receive(t, "the end", events); !ev.end {
		t.Errorf("last event %+v, want the end", ev)
	}
	if logs := g.logs.String(); strings.Contains(logs, errBoom.Error()) {
		t.Errorf("the log holds the error text:\n%s", logs)
	}
}

// TestOutputUnknownCommandEnds checks that exec no longer knowing the command,
// at a read or at the open, ends the output with the end event instead of
// reopening the stream; a partial line is dropped.
func TestOutputUnknownCommandEnds(t *testing.T) {
	for _, atOpen := range []bool{false, true} {
		t.Run(map[bool]string{false: "read", true: "open"}[atOpen], func(t *testing.T) {
			g := newLineRig(t)
			cmd := g.cmd
			if atOpen {
				cmd = ids.New[ids.CommandID]()
			}
			events := make(chan outputEvent)
			done := make(chan struct{})
			go func() {
				defer close(done)
				g.r.readOutput(g.ctx, g.run.Run, cmd, 0, events)
			}()
			if !atOpen {
				g.exec.appendOutput(t, g.cmd, agent.OutputStdout, `{"a":1}`+"\n"+`{"b"`)
				if ev := receive(t, "the first line", events); !reflect.DeepEqual(ev, lineEvent(`{"a":1}`, 0)) {
					t.Fatalf("first event %+v", ev)
				}
				g.exec.failRead(t, g.cmd, agent.OutputStdout, fmt.Errorf("exec: %w", port.ErrUnknownCommand))
			}
			if ev := receive(t, "the end", events); !reflect.DeepEqual(ev, outputEvent{end: true}) {
				t.Errorf("event %+v, want the end", ev)
			}
			receive(t, "readOutput to return", done)
			if n := len(g.exec.callsOf("OpenOutput")); n != 1 {
				t.Errorf("%d OpenOutput calls, want 1", n)
			}
		})
	}
}
