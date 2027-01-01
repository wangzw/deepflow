package transcript

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
)

// The sample of a main Bash call exiting 3 and a foreground subagent whose
// Bash call exits 4.
const (
	exitSession  = "01a2cf7e-3c81-7efa-9bfe-d85f423d1725"
	exitAgent    = "a71ea41d90b262e8c"
	exitMain     = "-work-project/" + exitSession + ".jsonl"
	exitDir      = "-work-project/" + exitSession + "/subagents"
	exitMeta     = exitDir + "/agent-" + exitAgent + ".meta.json"
	exitSubagent = exitDir + "/agent-" + exitAgent + ".jsonl"
)

// constructedDir is the subagents directory of unknownSession's main record.
const constructedDir = "-work-project/" + string(unknownSession) + "/subagents"

// secondLine records "second", the first input of a run after firstMark's.
const secondLine = `{"type":"queue-operation","operation":"enqueue","timestamp":"2027-01-01T05:05:30.000Z","content":"second"}`

const (
	success = agent.CommandSuccess
	failure = agent.CommandFailure
	unknown = agent.CommandUnknown
)

func bashCall(t *testing.T, id, executor, at, command string, result agent.CommandResult) agent.TranscriptCommand {
	t.Helper()
	return agent.TranscriptCommand{ToolUseID: id, Executor: executor, At: ts(t, at), Command: command, Result: result}
}

// readCommands reads the run m selects of a sample record, which must be
// readable.
func readCommands(t *testing.T, r sampleRecord, m Mark) []agent.TranscriptCommand {
	t.Helper()
	c, err := ReadCommands(context.Background(), r.records(), sampleWorkDir, r.Session, m)
	if err != nil {
		t.Fatal(err)
	}
	if c.Status != StatusRead || c.Location != (Location{Rel: r.Rel, Found: true}) || c.Reason != "" {
		t.Fatalf("%s: status %q, location %+v, reason %q", r.File, c.Status, c.Location, c.Reason)
	}
	return c.List
}

func checkCommands(t *testing.T, got, want []agent.TranscriptCommand) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("commands:\n got %+v\nwant %+v", got, want)
	}
}

func jsonText(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func bashLine(id, at, command string) string {
	return `{"type":"assistant","timestamp":"` + at + `","message":{"content":[{"type":"tool_use","id":"` + id +
		`","name":"Bash","input":{"command":` + jsonText(command) + `}}],"stop_reason":"tool_use"}}`
}

func agentLine(id, at string) string {
	return `{"type":"assistant","timestamp":"` + at + `","message":{"content":[{"type":"tool_use","id":"` + id +
		`","name":"Agent","input":{"prompt":"SECRET"}}],"stop_reason":"tool_use"}}`
}

// resultLine is a user entry with one tool result; denial is its
// toolDenialKind, omitted when empty.
func resultLine(id string, isError bool, denial, text string) string {
	kind := ""
	if denial != "" {
		kind = `,"toolDenialKind":` + jsonText(denial)
	}
	return `{"type":"user","timestamp":"2027-01-01T05:06:00.000Z","message":{"content":[{"type":"tool_result","tool_use_id":"` + id +
		`","is_error":` + strconv.FormatBool(isError) + `,"content":` + jsonText(text) + `}]}` + kind + `}`
}

func metaFile(toolUseID string) string {
	return `{"agentType":"general-purpose","toolUseId":"` + toolUseID + `","spawnDepth":1}`
}

func lines(ls ...string) string { return strings.Join(ls, "\n") + "\n" }

// constructedSession returns a source holding the main record of
// unknownSession, started in sampleWorkDir, made of main, and files named
// relative to its subagents directory.
func constructedSession(main []string, files map[string]string) *agenttest.SessionRecords {
	fsys := fstest.MapFS{Path(sampleWorkDir, unknownSession): {Data: []byte(lines(main...))}}
	for name, data := range files {
		fsys[constructedDir+"/"+name] = &fstest.MapFile{Data: []byte(data)}
	}
	return agenttest.NewSessionRecords(fsys)
}

func readConstructedCommands(t *testing.T, src *agenttest.SessionRecords, m Mark) Commands {
	t.Helper()
	c, err := ReadCommands(context.Background(), src, sampleWorkDir, unknownSession, m)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// exitFiles returns the files of the exit-status sample, without those named
// in omit, as a file system rooted like testdata/config/projects.
func exitFiles(t *testing.T, omit ...string) fstest.MapFS {
	t.Helper()
	fsys := fstest.MapFS{}
	for _, rel := range []string{exitMain, exitMeta, exitSubagent} {
		data, err := fs.ReadFile(os.DirFS("testdata/config/projects"), rel)
		if err != nil {
			t.Fatal(err)
		}
		fsys[rel] = &fstest.MapFile{Data: data}
	}
	for _, rel := range omit {
		delete(fsys, rel)
	}
	return fsys
}

// TestCommands checks the commands of the main session and of a foreground
// subagent, their order, the calls made to the source, and the errors of
// ReadCommands.
func TestCommands(t *testing.T) {
	ctx := context.Background()
	exit := configSample(t, exitSession)

	t.Run("main session and foreground subagent", func(t *testing.T) {
		src := exit.records()
		c, err := ReadCommands(ctx, src, sampleWorkDir, exit.Session, exit.mark(0))
		if err != nil || c.Status != StatusRead || c.Location != (Location{Rel: exitMain, Found: true}) || c.Reason != "" {
			t.Fatalf("%+v, %v", c, err)
		}
		checkCommands(t, c.List, []agent.TranscriptCommand{
			bashCall(t, "toolu_01MWs5NAJzuFqCciiWiMkJJh", "", "2027-01-01T04:24:49.859Z", "echo out-main; echo err-main >&2; exit 3", failure),
			bashCall(t, "toolu_01WeHzVzUH5w5j8bnZxDB72Z", exitAgent, "2027-01-01T04:24:52.315Z", "echo out-sub; exit 4", failure),
		})
		checkCalls(t, src, readCall(exitMain), readCall(exitMain), listCall(exitDir), readCall(exitMeta), readCall(exitSubagent))
	})

	t.Run("the executor is the subagent's agentId", func(t *testing.T) {
		if got := entriesByLine(t, exitSubagent)[15]; got.agentID != exitAgent || len(got.toolUses) != 1 || got.toolUses[0].id != "toolu_01WeHzVzUH5w5j8bnZxDB72Z" {
			t.Fatalf("line 15: %+v", got)
		}
	})

	t.Run("successful commands", func(t *testing.T) {
		absorbed := configSample(t, "01a2cf5e-8425-7dbe-be1e-27f5d5a70676")
		checkCommands(t, readCommands(t, absorbed, absorbed.mark(0)),
			[]agent.TranscriptCommand{bashCall(t, "toolu_01QPnxdYzhzQjhVpHZpdfhJp", "", "2027-01-01T03:50:29.332Z", "sleep 20 && echo step-1-done", success)})
		wrapUp := configSample(t, "01a2cf60-59e0-7c22-aae9-1ac96969ad28")
		checkCommands(t, readCommands(t, wrapUp, wrapUp.mark(0)),
			[]agent.TranscriptCommand{bashCall(t, "toolu_015rMnAYpn7pHy8VdjA1EHQz", "", "2027-01-01T03:52:10.561Z", "echo d1-done", success)})
	})

	t.Run("every run of every sample is readable", func(t *testing.T) {
		for _, r := range samples(t) {
			for i := range r.Runs {
				for _, cmd := range readCommands(t, r, r.mark(i)) {
					if !cmd.Result.Valid() || cmd.At.IsZero() || cmd.ToolUseID == "" || cmd.Command == "" {
						t.Errorf("%s run %d: %+v", r.File, i+1, cmd)
					}
				}
			}
		}
	})

	t.Run("constructed: ordered by time, then tool use id", func(t *testing.T) {
		c := readConstructedCommands(t, constructedSession([]string{
			enqueueLine, userLine,
			bashLine("t-b", "2027-01-01T05:05:09.000Z", "echo b"),
			bashLine("t-c", "2027-01-01T05:05:08.000Z", "echo c"),
			bashLine("t-a", "2027-01-01T05:05:09.000Z", "echo a"),
		}, nil), firstMark)
		checkCommands(t, c.List, []agent.TranscriptCommand{
			bashCall(t, "t-c", "", "2027-01-01T05:05:08.000Z", "echo c", unknown),
			bashCall(t, "t-a", "", "2027-01-01T05:05:09.000Z", "echo a", unknown),
			bashCall(t, "t-b", "", "2027-01-01T05:05:09.000Z", "echo b", unknown),
		})
	})

	t.Run("invalid arguments", func(t *testing.T) {
		for i, c := range []struct {
			workDir string
			m       Mark
		}{
			{"work/project", exit.mark(0)},
			{sampleWorkDir + "/", exit.mark(0)},
			{sampleWorkDir, Mark{}},
			{sampleWorkDir, Mark{FirstInput: "first", Later: []string{""}}},
		} {
			src := exit.records()
			if _, err := ReadCommands(ctx, src, c.workDir, exit.Session, c.m); !errors.Is(err, agent.ErrInvalidRequest) {
				t.Errorf("case %d: %v", i, err)
			}
			checkCalls(t, src)
		}
		if _, err := ReadCommands(ctx, exit.records(), sampleWorkDir, "not-a-session", exit.mark(0)); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("invalid session: %v", err)
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ReadCommands(cctx, exit.records(), sampleWorkDir, exit.Session, exit.mark(0)); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled: %v", err)
		}
	})
}

// TestCommandsStopped checks that a command stopped by an interrupt, in the
// main session or in a foreground subagent, has an unknown result.
func TestCommandsStopped(t *testing.T) {
	bash := configSample(t, "01a2cf75-144b-73df-bb60-e304e9575bb2")
	sub := configSample(t, "01a2cf75-144b-78be-b905-b94fc72c68af")

	t.Run("interrupt during Bash", func(t *testing.T) {
		checkCommands(t, readCommands(t, bash, bash.mark(0)), []agent.TranscriptCommand{
			bashCall(t, "toolu_01SWwufSZMtzmSSMjkkQcCfx", "", "2027-01-01T04:16:01.827Z", "sleep 60 && echo i1-done", unknown),
		})
		checkCommands(t, readCommands(t, bash, bash.mark(1)), nil)
	})

	t.Run("interrupt during a subagent the main record does not name", func(t *testing.T) {
		const agentID = "a453026c80dcf3e64"
		data, err := fs.ReadFile(os.DirFS("testdata/config/projects"), sub.Rel)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(agentID)) {
			t.Fatalf("the main record names subagent %s", agentID)
		}
		checkCommands(t, readCommands(t, sub, sub.mark(0)), []agent.TranscriptCommand{
			bashCall(t, "toolu_016qfuN6C8PSftHCnpED4JbH", agentID, "2027-01-01T04:16:36.832Z", "sleep 60 && echo i3-sub-done", unknown),
		})
		checkCommands(t, readCommands(t, sub, sub.mark(1)), nil)
	})

	const rejected = "The user doesn't want to proceed with this tool use. The tool use was rejected."
	results := []struct {
		name, denial, text string
		isError            bool
		want               agent.CommandResult
	}{
		{"constructed: an error result", "", "Exit code 1\nSECRET", true, failure},
		{"constructed: a rejection without its denial kind", "", rejected, true, failure},
		{"constructed: another text with the rejection's denial kind", "user-rejected", "Exit code 1", true, failure},
		{"constructed: a rejection", "user-rejected", rejected, true, unknown},
		{"constructed: a rejection that is not an error", "user-rejected", rejected, false, success},
	}
	for _, c := range results {
		t.Run(c.name, func(t *testing.T) {
			got := readConstructedCommands(t, constructedSession([]string{
				enqueueLine, userLine,
				bashLine("t1", "2027-01-01T05:05:08.000Z", "echo hi"),
				resultLine("t1", c.isError, c.denial, c.text),
			}, nil), firstMark)
			checkCommands(t, got.List, []agent.TranscriptCommand{bashCall(t, "t1", "", "2027-01-01T05:05:08.000Z", "echo hi", c.want)})
		})
	}
}

// TestCommandsCutOff checks that a command cut off by SIGTERM, one left
// without a result by SIGKILL and one given the synthetic result after SIGKILL
// have unknown results.
func TestCommandsCutOff(t *testing.T) {
	cases := []struct {
		name string
		r    sampleRecord
		want agent.TranscriptCommand
	}{
		{
			"SIGTERM during Bash", configSample(t, "01a2cf75-144c-765e-a857-b319903c6e7b"),
			bashCall(t, "toolu_01CR4z4HLjM3DS7gQzeQXXam", "", "2027-01-01T04:16:51.668Z", "sleep 60 && echo t1-done", unknown),
		},
		{
			"SIGTERM during Bash, before the resume", midrunSample(t, "after-sigterm"),
			bashCall(t, "toolu_01CR4z4HLjM3DS7gQzeQXXam", "", "2027-01-01T04:16:51.668Z", "sleep 60 && echo t1-done", unknown),
		},
		{
			"SIGTERM with a queued message", configSample(t, "01a2cf87-1b8e-7a88-a5aa-26bedb93c22a"),
			bashCall(t, "toolu_01XBKyRwNUdie7GDZr6whCJX", "", "2027-01-01T04:34:30.423Z", "sleep 60 && echo q2-term-with-queued", unknown),
		},
		{
			"SIGKILL during Bash, no result", midrunSample(t, "after-sigkill"),
			bashCall(t, "toolu_01NXCEKqQMKjhAdSD8Hq5AsE", "", "2027-01-01T04:17:07.810Z", "sleep 60 && echo k1-done", unknown),
		},
		{
			"SIGKILL during Bash, synthetic result", configSample(t, "01a2cf75-144c-71eb-adce-f4fc027746fb"),
			bashCall(t, "toolu_01NXCEKqQMKjhAdSD8Hq5AsE", "", "2027-01-01T04:17:07.810Z", "sleep 60 && echo k1-done", unknown),
		},
		{
			"SIGKILL with a queued message, no result", midrunSample(t, "after-sigkill-with-queued"),
			bashCall(t, "toolu_01YXspN9aLg2KgJogA8eBZ34", "", "2027-01-01T04:34:21.862Z", "sleep 60 && echo q1-kill-with-queued", unknown),
		},
		{
			"SIGKILL with a queued message, synthetic result", configSample(t, "01a2cf86-fa78-7fd9-b380-32db581e99fb"),
			bashCall(t, "toolu_01YXspN9aLg2KgJogA8eBZ34", "", "2027-01-01T04:34:21.862Z", "sleep 60 && echo q1-kill-with-queued", unknown),
		},
		{
			"exit on a parse error during Bash", configSample(t, "01a2cf61-243f-7e30-b775-245c6ed294d1"),
			bashCall(t, "toolu_01PzZwWVBx4n1NCsrpjRfU7S", "", "2027-01-01T03:53:02.194Z", "sleep 20 && echo g-step-1-done", unknown),
		},
		{
			"two live processes: the last result counts", configSample(t, "01a2cf75-144e-75a6-b312-cc0817a98502"),
			bashCall(t, "toolu_0116nwt1gduXzaWTrqwkmc57", "", "2027-01-01T04:18:01.058Z", "sleep 40 && echo z3-done", success),
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkCommands(t, readCommands(t, c.r, c.r.mark(0)), []agent.TranscriptCommand{c.want})
		})
	}
}

// TestCommandsBackgroundSubagent checks that the command of a background
// subagent belongs to the run that spawned it.
func TestCommandsBackgroundSubagent(t *testing.T) {
	r := configSample(t, "01a2cf66-3fbb-70c3-a1de-032ed70a967f")
	checkCommands(t, readCommands(t, r, r.mark(0)), []agent.TranscriptCommand{
		bashCall(t, "toolu_01CUFUM1nkQRxgEZVdRcdo7w", "a4937eb43dc3d7920", "2027-01-01T03:59:56.024Z", "echo sub-done", success),
	})
}

// TestCommandsRunParts checks that each run of a session gets the commands of
// its own part, including a command whose result a later run wrote.
func TestCommandsRunParts(t *testing.T) {
	k := configSample(t, sessionK)
	completed := midrunSample(t, "after-sigkill-completed-run")
	first := bashCall(t, "toolu_01FrNohk2tuFdw2xgNopxHtN", "", "2027-01-01T05:05:09.706Z", "echo k2-first", success)
	secondA := bashCall(t, "toolu_011PFevEcMsCRJ4pwpedsmym", "", "2027-01-01T05:05:19.380Z", "echo k2-second-a", success)
	secondB := bashCall(t, "toolu_016bCZjwt84aZ2nF9h8UmaMb", "", "2027-01-01T05:05:20.517Z", "sleep 40 && echo k2-second-b", unknown)
	third := bashCall(t, "toolu_01AjRHk4GUqB5KmR31p4R4ph", "", "2027-01-01T05:06:04.437Z", "echo k2-third", success)
	cases := []struct {
		name string
		r    sampleRecord
		m    Mark
		want []agent.TranscriptCommand
	}{
		{"session K run 1", k, k.mark(0), []agent.TranscriptCommand{first}},
		{"session K run 2 killed", k, k.mark(1), []agent.TranscriptCommand{secondA, secondB}},
		{"session K run 3 resumed", k, k.mark(2), []agent.TranscriptCommand{third}},
		{"session K run 2 without later first inputs", k, Mark{FirstInput: k.Runs[1].FirstInput}, []agent.TranscriptCommand{secondA, secondB, third}},
		{"session K run 1 before the resume", completed, completed.mark(0), []agent.TranscriptCommand{first}},
		{"session K run 2 before the resume", completed, completed.mark(1), []agent.TranscriptCommand{secondA, secondB}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkCommands(t, readCommands(t, c.r, c.m), c.want)
		})
	}

	t.Run("constructed: a result written in the next run's part", func(t *testing.T) {
		c := readConstructedCommands(t, constructedSession([]string{
			enqueueLine, userLine,
			bashLine("t1", "2027-01-01T05:05:08.000Z", "echo hi"),
			secondLine,
			resultLine("t1", false, "", "hi"),
		}, nil), Mark{FirstInput: "first", Later: []string{"second"}})
		checkCommands(t, c.List, []agent.TranscriptCommand{bashCall(t, "t1", "", "2027-01-01T05:05:08.000Z", "echo hi", success)})
	})

	t.Run("mark not in the record", func(t *testing.T) {
		c, err := ReadCommands(context.Background(), k.records(), sampleWorkDir, k.Session, Mark{FirstInput: "a first input in no record"})
		if err != nil || c.Status != StatusNoRun || c.Location != (Location{Rel: k.Rel, Found: true}) || c.Reason != "" || c.List != nil {
			t.Fatalf("%+v, %v", c, err)
		}
	})
}

// TestCommandsNestedSubagent checks that subagents spawned by a subagent of
// the run are attributed to the run, and subagents of another run are not.
func TestCommandsNestedSubagent(t *testing.T) {
	main := []string{
		enqueueLine, userLine,
		agentLine("spawn-b1", "2027-01-01T05:05:08.000Z"),
		resultLine("spawn-b1", false, "", "done"),
		secondLine,
		agentLine("spawn-c3", "2027-01-01T05:05:31.000Z"),
	}
	files := map[string]string{
		"agent-b1.meta.json": metaFile("spawn-b1"),
		"agent-b1.jsonl": lines(
			agentLine("spawn-a2", "2027-01-01T05:05:08.500Z"),
			bashLine("bash-b1", "2027-01-01T05:05:09.000Z", "echo b1"),
			resultLine("bash-b1", false, "", "b1"),
		),
		"agent-a2.meta.json": metaFile("spawn-a2"),
		"agent-a2.jsonl": lines(
			agentLine("spawn-z9", "2027-01-01T05:05:09.500Z"),
			bashLine("bash-a2", "2027-01-01T05:05:10.000Z", "exit 1"),
			resultLine("bash-a2", true, "", "Exit code 1"),
		),
		"agent-z9.meta.json": metaFile("spawn-z9"),
		"agent-z9.jsonl":     lines(bashLine("bash-z9", "2027-01-01T05:05:11.000Z", "sleep 60")),
		"agent-c3.meta.json": metaFile("spawn-c3"),
		"agent-c3.jsonl":     lines(`{"type":"user","SECRET`, bashLine("bash-c3", "2027-01-01T05:05:32.000Z", "echo c3")),
	}
	src := constructedSession(main, files)
	c := readConstructedCommands(t, src, Mark{FirstInput: "first", Later: []string{"second"}})
	if c.Status != StatusRead || c.Reason != "" {
		t.Fatalf("status %q, reason %q", c.Status, c.Reason)
	}
	checkCommands(t, c.List, []agent.TranscriptCommand{
		bashCall(t, "bash-b1", "b1", "2027-01-01T05:05:09.000Z", "echo b1", success),
		bashCall(t, "bash-a2", "a2", "2027-01-01T05:05:10.000Z", "exit 1", failure),
		bashCall(t, "bash-z9", "z9", "2027-01-01T05:05:11.000Z", "sleep 60", unknown),
	})
	for _, call := range src.Calls() {
		if call.Rel == constructedDir+"/agent-c3.jsonl" {
			t.Fatalf("read the record of a subagent of another run")
		}
	}

	t.Run("the other run", func(t *testing.T) {
		c := readConstructedCommands(t, constructedSession(main, files), Mark{FirstInput: "second"})
		want := constructedDir + "/agent-c3.jsonl: line 1: not valid JSON at byte 22"
		if c.Status != StatusUnreadable || c.Reason != want || c.List != nil {
			t.Fatalf("status %q, reason %q, list %+v", c.Status, c.Reason, c.List)
		}
	})
}

// TestCommandsUnreadable checks that a subagent directory that cannot be
// listed, a subagent that cannot be attributed, a spawned subagent's record
// that cannot be read and a malformed Bash call make the commands unreadable,
// and that an unknown session has no record.
func TestCommandsUnreadable(t *testing.T) {
	ctx := context.Background()
	exit := configSample(t, exitSession)
	boom := errors.New("sandbox gone")
	loc := Location{Rel: exitMain, Found: true}
	unreadable := func(t *testing.T, c Commands, err error, at Location, reason string) {
		t.Helper()
		if err != nil || c.Status != StatusUnreadable || c.Location != at || c.Reason != reason || c.List != nil {
			t.Fatalf("%+v, %v; want reason %q", c, err, reason)
		}
		if strings.Contains(c.Reason, "SECRET") {
			t.Fatalf("reason %q quotes a line", c.Reason)
		}
	}
	readExit := func(t *testing.T, src *agenttest.SessionRecords) (Commands, error) {
		t.Helper()
		return ReadCommands(ctx, src, sampleWorkDir, exit.Session, exit.mark(0))
	}

	t.Run("listing fails", func(t *testing.T) {
		src := exit.records()
		src.FailList(exitDir, boom)
		c, err := readExit(t, src)
		unreadable(t, c, err, loc, exitDir+": cannot list: sandbox gone")
	})

	t.Run("constructed: a missing meta file", func(t *testing.T) {
		c, err := readExit(t, agenttest.NewSessionRecords(exitFiles(t, exitMeta)))
		unreadable(t, c, err, loc, exitMeta+": missing, so the subagent cannot be attributed")
	})

	t.Run("a meta file that cannot be read", func(t *testing.T) {
		src := exit.records()
		src.FailRead(exitMeta, boom)
		c, err := readExit(t, src)
		unreadable(t, c, err, loc, exitMeta+": sandbox gone")
	})

	metas := []struct {
		name, data, reason string
	}{
		{"constructed: a meta file that is not JSON", `{"toolUseId":"SECRET`, "not valid JSON at byte 20"},
		{"constructed: a meta file that is not an object", `["SECRET"]`, "not a JSON object"},
		{"constructed: a meta file without toolUseId", `{"agentType":"SECRET"}`, "field toolUseId is missing"},
		{"constructed: a meta file with a toolUseId of the wrong type", `{"toolUseId":7}`, "field toolUseId has the wrong type"},
	}
	for _, m := range metas {
		t.Run(m.name, func(t *testing.T) {
			fsys := exitFiles(t)
			fsys[exitMeta] = &fstest.MapFile{Data: []byte(m.data)}
			c, err := readExit(t, agenttest.NewSessionRecords(fsys))
			unreadable(t, c, err, loc, exitMeta+": "+m.reason)
		})
	}

	t.Run("constructed: a broken subagent line", func(t *testing.T) {
		fsys := exitFiles(t)
		ls := strings.SplitAfter(string(fsys[exitSubagent].Data), "\n")
		fsys[exitSubagent].Data = []byte(strings.Join(ls[:2], "") + `{"type":"user","SECRET` + "\n" + strings.Join(ls[2:], ""))
		c, err := readExit(t, agenttest.NewSessionRecords(fsys))
		unreadable(t, c, err, loc, exitSubagent+": line 3: not valid JSON at byte 22")
	})

	t.Run("a subagent record that fails while read", func(t *testing.T) {
		src := exit.records()
		src.FailReadAfter(exitSubagent, 100, boom)
		c, err := readExit(t, src)
		unreadable(t, c, err, loc, exitSubagent+": line 1: sandbox gone")
	})

	t.Run("constructed: a spawned subagent without a record", func(t *testing.T) {
		c, err := readExit(t, agenttest.NewSessionRecords(exitFiles(t, exitSubagent)))
		if err != nil || c.Status != StatusUnreadable || c.List != nil || !strings.HasPrefix(c.Reason, exitSubagent+": ") {
			t.Fatalf("%+v, %v", c, err)
		}
	})

	t.Run("the main record fails while read", func(t *testing.T) {
		src := exit.records()
		src.FailReadAfter(exitMain, 100, boom)
		c, err := readExit(t, src)
		unreadable(t, c, err, loc, exitMain+": line 1: sandbox gone")
	})

	rel := Path(sampleWorkDir, unknownSession)
	for _, c := range []struct {
		name, line, reason string
	}{
		{"constructed: a Bash call without an id", `{"type":"assistant","timestamp":"2027-01-01T05:05:08.000Z","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"SECRET"}}]}}`, "line 3: Bash tool use without an id"},
		{"constructed: a Bash call without a timestamp", `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"SECRET"}}]}}`, "line 3: Bash tool use without a timestamp"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := readConstructedCommands(t, constructedSession([]string{enqueueLine, userLine, c.line}, nil), firstMark)
			unreadable(t, got, nil, Location{Rel: rel, Found: true}, rel+": "+c.reason)
		})
	}

	t.Run("unknown session", func(t *testing.T) {
		c, err := ReadCommands(ctx, exit.records(), sampleWorkDir, unknownSession, exit.mark(0))
		if err != nil || c.Status != StatusNoRecord || c.Location != (Location{}) || c.Reason != "" || c.List != nil {
			t.Fatalf("%+v, %v", c, err)
		}
	})
}
