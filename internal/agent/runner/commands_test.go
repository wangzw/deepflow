package runner

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const commandAt = "2027-01-01T05:05:08Z"

func userEntry(t *testing.T, text string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"type": "user", "message": map[string]string{"role": "user", "content": text}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func bashEntry(t *testing.T, id, command string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"type": "assistant", "timestamp": commandAt, "message": map[string]any{
		"content": []any{map[string]any{"type": "tool_use", "id": id, "name": "Bash", "input": map[string]string{"command": command}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// record stores entries as the main record of g's session.
func (g *outcomeRig) record(entries ...string) {
	g.files[transcript.Path(outcomeWorkDir, g.run.Session)] = &fstest.MapFile{Data: []byte(strings.Join(entries, "\n") + "\n")}
}

func (g *outcomeRig) command(t *testing.T) {
	t.Helper()
	if err := g.store.RecordCommand(g.ctx, g.run.Run, ids.New[ids.CommandID](), ""); err != nil {
		t.Fatal(err)
	}
}

func commandsOf(t *testing.T, g *outcomeRig, run ids.RunID) agent.TranscriptCommands {
	t.Helper()
	got, err := g.r.RunCommands(g.ctx, run)
	if err != nil {
		t.Fatalf("RunCommands: %v", err)
	}
	return got
}

func bashCommand(id, command string) agent.TranscriptCommand {
	at, _ := time.Parse(time.RFC3339, commandAt)
	return agent.TranscriptCommand{ToolUseID: id, At: at, Command: command, Result: agent.CommandUnknown}
}

// TestRunCommandsRead checks that each run of a session gets the commands of
// its own part of the transcript.
func TestRunCommandsRead(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.command(t)
	first, firstText := g.run.Run, g.first
	err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{Run: first, Outcome: agent.Outcome{Kind: agent.OutcomeValidResult}, SessionAfter: agent.SessionIdle})
	if err != nil {
		t.Fatal(err)
	}
	g.begin(t, port.BeginRun{Session: g.run.Session})
	g.command(t)
	g.record(userEntry(t, firstText), bashEntry(t, "t1", "make test"), userEntry(t, g.first), bashEntry(t, "t2", "go vet"))
	checkEqual(t, "first run", commandsOf(t, g, first), agent.TranscriptCommands{Run: first, Commands: []agent.TranscriptCommand{bashCommand("t1", "make test")}})
	checkEqual(t, "later run", commandsOf(t, g, g.run.Run), agent.TranscriptCommands{Run: g.run.Run, Commands: []agent.TranscriptCommand{bashCommand("t2", "go vet")}})
}

// TestRunCommandsUnreadable checks when a run's commands are unreadable, with a
// reason that carries no path or source text, and when a missing part means an
// empty list.
func TestRunCommandsUnreadable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		prepare    func(t *testing.T, g *outcomeRig)
		unreadable bool
	}{
		{"record unreadable", func(t *testing.T, g *outcomeRig) {
			g.command(t)
			g.transcript(t)
			g.records.FailRead(transcript.Path(outcomeWorkDir, g.run.Session), errors.New("read "+outcomeWorkDir+"/x: SECRET"))
		}, true},
		{"no record", func(t *testing.T, g *outcomeRig) { g.command(t) }, true},
		{"no part of the run", func(t *testing.T, g *outcomeRig) { g.command(t); g.record(userEntry(t, "another input")) }, true},
		{"no command", func(t *testing.T, g *outcomeRig) {}, false},
		{"session never began", func(t *testing.T, g *outcomeRig) {
			g.command(t)
			if err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{
				Run: g.run.Run, Outcome: agent.Outcome{Kind: agent.OutcomeNoResult, SessionNotBegun: true}, SessionAfter: agent.SessionIdle,
			}); err != nil {
				t.Fatal(err)
			}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newOutcomeRig(t, agent.KindEngineer)
			tc.prepare(t, g)
			got := commandsOf(t, g, g.run.Run)
			if got.Run != g.run.Run || got.Unreadable != tc.unreadable || (got.Reason != "") != tc.unreadable || len(got.Commands) != 0 {
				t.Errorf("RunCommands %+v, want unreadable %t with a reason and no commands", got, tc.unreadable)
			}
			if strings.Contains(got.Reason, "/") || strings.Contains(got.Reason, "SECRET") {
				t.Errorf("reason %q carries a path or the source's text", got.Reason)
			}
		})
	}
}

// TestRunCommandsWhole checks that a long command is returned whole.
func TestRunCommandsWhole(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.command(t)
	long := "echo " + strings.Repeat("x", 295)
	g.transcript(t, bashEntry(t, "t1", long))
	checkEqual(t, "commands", commandsOf(t, g, g.run.Run).Commands, []agent.TranscriptCommand{bashCommand("t1", long)})
}

// TestRunCommandsUnknownRun checks that an unknown run is refused.
func TestRunCommandsUnknownRun(t *testing.T) {
	g := newRig(t)
	if _, err := g.r.RunCommands(g.ctx, ids.New[ids.RunID]()); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("error %v, want agent.ErrUnknownRun", err)
	}
}
