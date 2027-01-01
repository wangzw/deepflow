package runner

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Stdout lines of an assistant run and the live items they give.
const (
	liveHello = `{"type":"stream_event","parent_tool_use_id":null,"event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}}`
	liveWorld = `{"type":"stream_event","parent_tool_use_id":null,"event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}}`
	liveQuery = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_9","name":"mcp__deepflow__query_get","input":{"kind":"runs"}}]},"parent_tool_use_id":null}`
)

var (
	itemHello = agent.LiveItem{Kind: agent.LiveText, Text: "hello"}
	itemWorld = agent.LiveItem{Kind: agent.LiveText, Text: " world"}
	itemQuery = agent.LiveItem{Kind: agent.LiveToolCall, Server: "deepflow", Tool: "query_get", Input: json.RawMessage(`{"kind":"runs"}`)}
)

// readRun registers the first run of a new session of kind and, with
// command, a running command of the exec fake recorded for it.
func readRun(t *testing.T, g *rig, kind agent.SessionKind, command bool) (ids.RunID, ids.CommandID) {
	t.Helper()
	b, err := g.store.BeginRun(g.ctx, port.BeginRun{
		Key: ids.IdempotencyKey("key-" + ids.New[ids.RunID]()), Session: ids.New[ids.SessionID](),
		New: &port.NewSession{Kind: kind, Owner: agent.Owner{Project: ids.New[ids.ProjectID]()}},
		Run: ids.New[ids.RunID](), FirstInput: "first-input",
	})
	if err != nil {
		t.Fatalf("BeginRun: %v", err)
	}
	if !command {
		return b.Run, ""
	}
	cmd := ids.New[ids.CommandID]()
	g.exec.addCommand(cmd, port.CommandSpec{Run: b.Run})
	if err := g.store.RecordCommand(g.ctx, b.Run, cmd, ""); err != nil {
		t.Fatal(err)
	}
	return b.Run, cmd
}

// opensOf returns the offsets the output readers of cmd were opened at.
func opensOf(g *rig, cmd ids.CommandID) []int64 {
	var out []int64
	for _, c := range g.exec.callsOf("OpenOutput") {
		if c.Args[0] == cmd {
			out = append(out, c.Args[2].(int64))
		}
	}
	return out
}

// following reports, with the exec fake's mu held, whether a following
// reader of cmd was opened.
func following(f *execFake, cmd ids.CommandID) func() bool {
	return func() bool {
		for _, c := range f.calls {
			if c.Method == "OpenOutput" && c.Args[0] == cmd && c.Args[3] == true {
				return true
			}
		}
		return false
	}
}

func checkEqual[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

type liveResult struct {
	chunk agent.LiveChunk
	err   error
}

// liveAsync calls LiveOutput with wait on a goroutine.
func liveAsync(ctx context.Context, g *rig, run ids.RunID, from int64) <-chan liveResult {
	ch := make(chan liveResult, 1)
	go func() {
		c, err := g.r.LiveOutput(ctx, run, from, true)
		ch <- liveResult{c, err}
	}()
	return ch
}

// TestRunOutputSlices checks that the saved output is returned in slices of at
// most the limit, gaps included, and ends only at the end of an ended command.
func TestRunOutputSlices(t *testing.T) {
	g := newRig(t)
	run, cmd := readRun(t, g, agent.KindEngineer, true)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, "0123456789")
	g.exec.appendGap(t, cmd, agent.OutputStdout, 5)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, "abcde")
	g.exec.appendOutput(t, cmd, agent.OutputStderr, "err")
	read := func(stream agent.OutputStream, from int64, limit int, want agent.Output) {
		t.Helper()
		out, err := g.r.RunOutput(g.ctx, run, stream, from, limit)
		if err != nil {
			t.Fatalf("RunOutput(%s, %d, %d): %v", stream, from, limit, err)
		}
		checkEqual(t, "output", out, want)
	}
	read(agent.OutputStdout, 0, 4, agent.Output{Items: []agent.OutputItem{{Offset: 0, Data: []byte("0123")}}, Next: 4})
	read(agent.OutputStdout, 4, 8, agent.Output{Items: []agent.OutputItem{
		{Offset: 4, Data: []byte("456789")}, {Offset: 10, Gap: &agent.Gap{From: 10, To: 15}}, {Offset: 15, Data: []byte("ab")},
	}, Next: 17})
	read(agent.OutputStdout, 17, 100, agent.Output{Items: []agent.OutputItem{{Offset: 17, Data: []byte("cde")}}, Next: 20})
	g.exec.endCommand(t, cmd, port.EndExited, exitCode(0))
	read(agent.OutputStdout, 20, 100, agent.Output{Next: 20, Ended: true})
	read(agent.OutputStderr, 0, 100, agent.Output{Items: []agent.OutputItem{{Offset: 0, Data: []byte("err")}}, Next: 3, Ended: true})
}

// TestRunOutputNoCommand checks that a run without a command has no output,
// which ends once the run has an outcome.
func TestRunOutputNoCommand(t *testing.T) {
	g := newRig(t)
	run, _ := readRun(t, g, agent.KindEngineer, false)
	out, err := g.r.RunOutput(g.ctx, run, agent.OutputStdout, 7, 10)
	if err != nil {
		t.Fatal(err)
	}
	checkEqual(t, "running", out, agent.Output{Next: 7})
	if err = g.store.RecordNotStarted(g.ctx, run, agent.NotStartedNoCapacity, nil, ""); err != nil {
		t.Fatal(err)
	}
	if out, err = g.r.RunOutput(g.ctx, run, agent.OutputStdout, 7, 10); err != nil {
		t.Fatal(err)
	}
	checkEqual(t, "ended", out, agent.Output{Next: 7, Ended: true})
	if calls := g.exec.methods(); len(calls) != 0 {
		t.Errorf("exec calls %v, want none", calls)
	}
}

// TestRunOutputRejects checks the requests RunOutput refuses.
func TestRunOutputRejects(t *testing.T) {
	g := newRig(t)
	run, _ := readRun(t, g, agent.KindEngineer, true)
	for _, tc := range []struct {
		name   string
		run    ids.RunID
		stream agent.OutputStream
		from   int64
		limit  int
		want   error
	}{
		{"zero limit", run, agent.OutputStdout, 0, 0, agent.ErrInvalidRequest},
		{"negative limit", run, agent.OutputStdout, 0, -1, agent.ErrInvalidRequest},
		{"negative position", run, agent.OutputStdout, -1, 10, agent.ErrInvalidRequest},
		{"unknown stream", run, "stdin", 0, 10, agent.ErrInvalidRequest},
		{"unknown run", ids.New[ids.RunID](), agent.OutputStdout, 0, 10, agent.ErrUnknownRun},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := g.r.RunOutput(g.ctx, tc.run, tc.stream, tc.from, tc.limit); !errors.Is(err, tc.want) {
				t.Errorf("error %v, want %v", err, tc.want)
			}
		})
	}
}

// TestLiveOutputFollow checks that live items are returned from the given
// position and that a waiting call returns when items arrive, the output ends
// or ctx ends.
func TestLiveOutputFollow(t *testing.T) {
	t.Run("no command yet", func(t *testing.T) {
		g := newOutcomeRig(t, agent.KindAssistant)
		waiting := liveAsync(g.ctx, g.rig, g.run.Run, 0)
		g.timers(t, 1)
		g.cmd = ids.New[ids.CommandID]()
		g.exec.addCommand(g.cmd, port.CommandSpec{Run: g.run.Run})
		if err := g.store.RecordCommand(g.ctx, g.run.Run, g.cmd, ""); err != nil {
			t.Fatal(err)
		}
		g.clock.Advance(defaultRetryInterval)
		g.exec.await(t, "a following reader", following(g.exec, g.cmd))
		g.out(t, liveHello)
		res := receive(t, "the waiting call", waiting)
		checkEqual(t, "items", res, liveResult{chunk: agent.LiveChunk{Items: []agent.LiveItem{itemHello}, Next: 1}})
	})

	g := newRig(t)
	run, cmd := readRun(t, g, agent.KindAssistant, true)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, outInit+"\n"+liveHello+"\n"+liveQuery+"\n")
	c, err := g.r.LiveOutput(g.ctx, run, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	checkEqual(t, "after 1", c, agent.LiveChunk{Items: []agent.LiveItem{itemQuery}, Next: 2})

	waiting := liveAsync(g.ctx, g, run, 2)
	g.exec.await(t, "a following reader", following(g.exec, cmd))
	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveWorld+"\n")
	res := receive(t, "the waiting call", waiting)
	checkEqual(t, "appended", res, liveResult{chunk: agent.LiveChunk{Items: []agent.LiveItem{itemWorld}, Next: 3}})

	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveHello)
	g.exec.endCommand(t, cmd, port.EndExited, exitCode(0))
	if c, err = g.r.LiveOutput(g.ctx, run, 3, true); err != nil {
		t.Fatal(err)
	}
	checkEqual(t, "at the end", c, agent.LiveChunk{Items: []agent.LiveItem{itemHello}, Next: 4, Ended: true})

	run2, cmd2 := readRun(t, g, agent.KindAssistant, true)
	ctx, cancel := context.WithCancel(g.ctx)
	waiting = liveAsync(ctx, g, run2, 0)
	g.exec.await(t, "a following reader", following(g.exec, cmd2))
	cancel()
	if res := receive(t, "the canceled call", waiting); !errors.Is(res.err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", res.err)
	}
}

// TestLiveOutputFromCache checks that a later call reads on from the cached
// position, and from 0 when the position asked for lies before it or the output
// was read to the end.
func TestLiveOutputFromCache(t *testing.T) {
	g := newRig(t)
	run, cmd := readRun(t, g, agent.KindAssistant, true)
	whole := liveHello + "\n" + liveQuery + "\n"
	g.exec.appendOutput(t, cmd, agent.OutputStdout, whole+liveWorld[:10])
	read := func(from int64, want agent.LiveChunk) {
		t.Helper()
		c, err := g.r.LiveOutput(g.ctx, run, from, false)
		if err != nil {
			t.Fatal(err)
		}
		checkEqual(t, "chunk", c, want)
	}
	read(0, agent.LiveChunk{Items: []agent.LiveItem{itemHello, itemQuery}, Next: 2})
	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveWorld[10:]+"\n")
	read(2, agent.LiveChunk{Items: []agent.LiveItem{itemWorld}, Next: 3})
	read(1, agent.LiveChunk{Items: []agent.LiveItem{itemQuery, itemWorld}, Next: 3})
	g.exec.endCommand(t, cmd, port.EndExited, exitCode(0))
	read(3, agent.LiveChunk{Next: 3, Ended: true})
	read(3, agent.LiveChunk{Next: 3, Ended: true})
	end := int64(len(whole) + len(liveWorld) + 1)
	checkEqual(t, "reader offsets", opensOf(g, cmd), []int64{0, int64(len(whole)), 0, end, 0})
}

// cacheLive reads run's live output without waiting, which leaves its
// position cached while the command runs.
func cacheLive(t *testing.T, g *rig, run ids.RunID) {
	t.Helper()
	if _, err := g.r.LiveOutput(g.ctx, run, 0, false); err != nil {
		t.Fatal(err)
	}
	if !cached(g, run) {
		t.Fatal("no live output position cached while the command runs")
	}
}

// cached reports whether a live output position of run is cached.
func cached(g *rig, run ids.RunID) bool {
	g.r.live.mu.Lock()
	defer g.r.live.mu.Unlock()
	_, ok := g.r.live.pos[keyOf(g.ctx, run)]
	return ok
}

// TestLiveOutputDroppedWhenRunEnds checks that the end procedure leaves no
// cached live output position of its run, for a run ended through its line
// and for runs a restart judges lost, and that a read under way when the run
// ends does not cache its position afterwards.
func TestLiveOutputDroppedWhenRunEnds(t *testing.T) {
	t.Run("read under way", func(t *testing.T) {
		var c liveCache
		key := runKey{run: ids.New[ids.RunID]()}
		c.at(key, 0)
		c.drop(key)
		c.keep(key, livePos{items: 1, offset: 10}, false)
		if len(c.pos) != 0 {
			t.Errorf("cached entries %d after the run ended during the read, want 0", len(c.pos))
		}
	})
	t.Run("ended", func(t *testing.T) {
		g := newOutcomeRig(t, agent.KindAssistant)
		g.start(t)
		g.out(t, outInit, liveHello)
		cacheLive(t, g.rig, g.run.Run)
		g.exit(t, port.EndExited, exitCode(0))
		if cached(g.rig, g.run.Run) {
			t.Error("a live output position is cached after the run ended")
		}
	})
	for name, lose := range map[string]func(t *testing.T, g *restartRig){
		"lost at restart": func(t *testing.T, g *restartRig) { g.exec.endCommand(t, g.cmd, port.EndLost, nil) },
		"unknown at restart": func(_ *testing.T, g *restartRig) {
			g.exec.mu.Lock()
			defer g.exec.mu.Unlock()
			delete(g.exec.commands, g.cmd)
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newRestartRig(t, agent.KindAssistant)
			g.out(t, outInit, liveHello)
			cacheLive(t, g.rig, g.run.Run)
			lose(t, g)
			g.recover(t)
			if o := recorded(t, g.rig, g.run.Run); o.Outcome.Kind != agent.OutcomeLost {
				t.Errorf("outcome %+v; want lost", o.Outcome)
			}
			_ = g.r.Close() // waits for the end procedure to return
			if cached(g.rig, g.run.Run) {
				t.Error("a live output position is cached after the run was judged lost")
			}
		})
	}
}

// TestLiveOutputEndedReadFailureDrops checks that a read that starts on a run
// whose command had ended drops the run's position even when it fails.
func TestLiveOutputEndedReadFailureDrops(t *testing.T) {
	g := newRig(t)
	run, cmd := readRun(t, g, agent.KindAssistant, true)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, outInit+"\n"+liveHello+"\n")
	cacheLive(t, g, run)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveWorld+"\n")
	g.exec.endCommand(t, cmd, port.EndExited, exitCode(0))
	g.exec.failRead(t, cmd, agent.OutputStdout, errBoom)
	if _, err := g.r.LiveOutput(g.ctx, run, 1, false); err == nil {
		t.Fatal("LiveOutput succeeded; want the read failure")
	}
	if cached(g, run) {
		t.Error("a live output position is cached after a failed read of an ended run")
	}
}

// TestLiveOutputGapDropsPartialLine checks that a gap drops the line it cuts.
func TestLiveOutputGapDropsPartialLine(t *testing.T) {
	g := newRig(t)
	run, cmd := readRun(t, g, agent.KindAssistant, true)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveHello+"\n"+liveWorld[:40])
	g.exec.appendGap(t, cmd, agent.OutputStdout, 8)
	g.exec.appendOutput(t, cmd, agent.OutputStdout, liveWorld[48:]+"\n"+liveQuery+"\n")
	c, err := g.r.LiveOutput(g.ctx, run, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	checkEqual(t, "chunk", c, agent.LiveChunk{Items: []agent.LiveItem{itemHello, itemQuery}, Next: 2})
}

// TestLiveOutputRejects checks the requests LiveOutput refuses.
func TestLiveOutputRejects(t *testing.T) {
	g := newRig(t)
	engineer, _ := readRun(t, g, agent.KindEngineer, true)
	assistant, _ := readRun(t, g, agent.KindAssistant, true)
	for _, tc := range []struct {
		name string
		run  ids.RunID
		from int64
		want error
	}{
		{"not an assistant", engineer, 0, agent.ErrKindNotAllowed},
		{"negative position", assistant, -1, agent.ErrInvalidRequest},
		{"unknown run", ids.New[ids.RunID](), 0, agent.ErrUnknownRun},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := g.r.LiveOutput(g.ctx, tc.run, tc.from, false); !errors.Is(err, tc.want) {
				t.Errorf("error %v, want %v", err, tc.want)
			}
		})
	}
}
