package transcript

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
)

// Lines of constructed runs whose first input is "first" (enqueueLine and
// userLine).
const (
	dequeueLine   = `{"type":"queue-operation","operation":"dequeue","timestamp":"2027-01-01T05:05:07.461Z"}`
	endTurnLine   = `{"type":"assistant","message":{"content":[{"type":"text","text":"done"}],"stop_reason":"end_turn"},"uuid":"a1"}`
	maxTokensLine = `{"type":"assistant","message":{"content":[{"type":"text","text":"cut"}],"stop_reason":"max_tokens"},"uuid":"a2"}`
	fullCostLine  = `{"type":"cost-state","totalCostUSD":0.5,"modelUsage":{"m":{"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4}}}`
)

var firstMark = Mark{FirstInput: "first"}

// constructedRun returns a source holding the main record of unknownSession,
// started in sampleWorkDir, made of lines.
func constructedRun(lines ...string) *agenttest.SessionRecords {
	return agenttest.NewSessionRecords(fstest.MapFS{
		Path(sampleWorkDir, unknownSession): {Data: []byte(strings.Join(lines, "\n") + "\n")},
	})
}

// readConstructed reads the run firstMark selects from src.
func readConstructed(t *testing.T, src *agenttest.SessionRecords) Run {
	t.Helper()
	run, err := ReadRun(context.Background(), src, sampleWorkDir, unknownSession, firstMark)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// readRun reads run i of a sample record, which must be readable.
func readRun(t *testing.T, r sampleRecord, i int) Run {
	t.Helper()
	return readMarked(t, r, r.mark(i))
}

func readMarked(t *testing.T, r sampleRecord, m Mark) Run {
	t.Helper()
	run, err := ReadRun(context.Background(), r.records(), sampleWorkDir, r.Session, m)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != StatusRead || run.Location != (Location{Rel: r.Rel, Found: true}) || run.Reason != "" {
		t.Fatalf("%s: status %q, location %+v, reason %q", r.File, run.Status, run.Location, run.Reason)
	}
	return run
}

func messages(ms ...sampleMessage) []Message {
	out := make([]Message, 0, len(ms))
	for _, m := range ms {
		out = append(out, Message(m))
	}
	return out
}

func haiku(input, output, cacheRead, cacheWrite int64) []agent.ModelUsage {
	return []agent.ModelUsage{{
		Model:  "claude-haiku-5-5",
		Tokens: agent.Tokens{Input: input, Output: output, CacheRead: cacheRead, CacheWrite: cacheWrite},
	}}
}

// TestEndValue checks the usage a run's part leaves in its last cumulative
// record, and that a part without one leaves none.
func TestEndValue(t *testing.T) {
	k := configSample(t, sessionK)
	completed := midrunSample(t, "after-sigkill-completed-run")
	kRun1 := &agent.Usage{Models: haiku(4, 92, 46641, 16379), Cost: 3789}
	cases := []struct {
		name string
		r    sampleRecord
		run  int
		want *agent.Usage
	}{
		{"session K run 1", k, 0, kRun1},
		{"session K run 2 killed", k, 1, nil},
		{"session K run 3 resumed", k, 2, &agent.Usage{Models: haiku(8, 177, 110460, 16727), Cost: 4539}},
		{"session K run 1 before the resume", completed, 0, kRun1},
		{"session K run 2 before the resume", completed, 1, nil},
		{"record before the SIGTERM cut-off", midrunSample(t, "after-sigterm"), 0, &agent.Usage{Models: haiku(2, 117, 15191, 16109), Cost: 3432}},
		{"exit on a parse error", configSample(t, "01a2cf61-243f-7e30-b775-245c6ed294d1"), 0, &agent.Usage{Models: haiku(2, 97, 15191, 16112), Cost: 3423}},
		{"authentication failure", configSample(t, "01a2cf68-2f10-7df3-a398-829c3285a3f4"), 0, &agent.Usage{Models: []agent.ModelUsage{}}},
		{"killed during Bash", midrunSample(t, "after-sigkill"), 0, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := readRun(t, c.r, c.run).EndValue; !reflect.DeepEqual(got, c.want) {
				t.Fatalf("end value = %+v, want %+v", got, c.want)
			}
		})
	}

	t.Run("constructed: the last record, models sorted by name", func(t *testing.T) {
		run := readConstructed(t, constructedRun(
			enqueueLine, dequeueLine, userLine,
			`{"type":"cost-state","totalCostUSD":0.25,"modelUsage":{}}`,
			`{"type":"cost-state","totalCostUSD":1.5,"hasUnknownModelCost":true,"modelUsage":{`+
				`"m-b":{"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4},`+
				`"m-a":{"inputTokens":5,"outputTokens":6,"cacheReadInputTokens":7,"cacheCreationInputTokens":8}}}`,
		))
		want := &agent.Usage{Models: []agent.ModelUsage{
			{Model: "m-a", Tokens: agent.Tokens{Input: 5, Output: 6, CacheRead: 7, CacheWrite: 8}},
			{Model: "m-b", Tokens: agent.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}},
		}, Cost: 1_500_000}
		if run.Status != StatusRead || !reflect.DeepEqual(run.EndValue, want) {
			t.Fatalf("%q: end value = %+v, want %+v", run.Status, run.EndValue, want)
		}
	})
}

// TestLastTurn checks how the last turn of a run's part is read from its last
// conversation entry.
func TestLastTurn(t *testing.T) {
	k := configSample(t, sessionK)
	interruptBash := configSample(t, "01a2cf75-144b-73df-bb60-e304e9575bb2")
	ended := Turn{End: TurnEnded}
	interrupted := Turn{End: TurnInterrupted}
	open := Turn{End: TurnOpen}
	cases := []struct {
		name string
		r    sampleRecord
		run  int
		want Turn
	}{
		{"session K run 1", k, 0, ended},
		{"killed during the second command", k, 1, open},
		{"wrap-up turn of a message", configSample(t, "01a2cf60-59e0-7c22-aae9-1ac96969ad28"), 0, ended},
		{"interrupt during Bash", interruptBash, 0, interrupted},
		{"answer after the interrupt", interruptBash, 1, ended},
		{"interrupt during text", configSample(t, "01a2cf75-144b-71f5-88f6-f38d8973e6c6"), 0, interrupted},
		{"interrupt during a subagent", configSample(t, "01a2cf75-144b-78be-b905-b94fc72c68af"), 0, interrupted},
		{"authentication failure", configSample(t, "01a2cf68-2f10-7df3-a398-829c3285a3f4"), 0, Turn{End: TurnAPIError, ErrorCode: "authentication_failed"}},
		{"server error after retries", configSample(t, "01a2cf6b-0e5e-787e-8673-66170feb0557"), 0, Turn{End: TurnAPIError, ErrorCode: "server_error"}},
		{"killed during Bash", midrunSample(t, "after-sigkill"), 0, open},
		{"cut off by SIGTERM", midrunSample(t, "after-sigterm"), 0, open},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := readRun(t, c.r, c.run).Turn; got != c.want {
				t.Fatalf("turn = %+v, want %+v", got, c.want)
			}
		})
	}

	t.Run("part holding only an enqueue", func(t *testing.T) {
		queued := midrunSample(t, "queued-unread")
		if got := readMarked(t, queued, Mark{FirstInput: queued.Runs[0].Messages[0].Text}).Turn; got != open {
			t.Fatalf("turn = %+v", got)
		}
	})

	constructed := []struct {
		name  string
		lines []string
		want  Turn
	}{
		{"constructed: a system entry last", []string{enqueueLine, userLine, endTurnLine, systemLine}, open},
		{"constructed: stop reason max_tokens", []string{enqueueLine, userLine, maxTokensLine}, open},
		{"constructed: sidechain and bookkeeping entries skipped", []string{
			enqueueLine, userLine, endTurnLine,
			`{"type":"assistant","isSidechain":true,"message":{"content":[],"stop_reason":"tool_use"},"uuid":"a3"}`,
			`{"type":"user","isSidechain":true,"message":{"content":"sub"},"uuid":"u2"}`,
			fullCostLine, `{"type":"queue-operation","operation":"enqueue","content":"next"}`, skippedLine,
		}, ended},
	}
	for _, c := range constructed {
		t.Run(c.name, func(t *testing.T) {
			run := readConstructed(t, constructedRun(c.lines...))
			if run.Status != StatusRead || run.Turn != c.want {
				t.Fatalf("%q: turn = %+v, want %+v (%s)", run.Status, run.Turn, c.want, run.Reason)
			}
		})
	}

	t.Run("turn ends", func(t *testing.T) {
		for _, e := range []TurnEnd{TurnEnded, TurnInterrupted, TurnAPIError, TurnOpen} {
			if !e.Valid() {
				t.Errorf("%q is not valid", e)
			}
		}
		if TurnEnd("").Valid() || TurnEnd("closed").Valid() {
			t.Error("an unknown turn end is valid")
		}
	})
}

// TestDelivery checks whether messages written to a run were read, only
// queued or never arrived, by uuid and by counted text.
func TestDelivery(t *testing.T) {
	read, queued, missing := ReadingRead, ReadingQueued, ReadingMissing

	t.Run("every first input read", func(t *testing.T) {
		for _, r := range samples(t) {
			for i, run := range r.Runs {
				if got := readRun(t, r, i).Delivery([]Message{{Text: run.FirstInput}}); !slices.Equal(got, []Reading{read}) {
					t.Errorf("%s run %d: first input %v", r.File, i, got)
				}
			}
		}
	})

	twoMessages := configSample(t, "01a2cf5e-8425-7dbe-be1e-27f5d5a70676")
	alpha, beta := twoMessages.Runs[0].Messages[0], twoMessages.Runs[0].Messages[1]
	if alpha.UUID != "" || beta.UUID == "" {
		t.Fatalf("messages of %s: %+v", twoMessages.File, twoMessages.Runs[0].Messages)
	}
	wrapUp := configSample(t, "01a2cf60-59e0-7c22-aae9-1ac96969ad28")
	queuedWord := configSample(t, "01a2cf86-fa78-7fd9-b380-32db581e99fb")
	cases := []struct {
		name string
		r    sampleRecord
		run  int
		msgs []Message
		want []Reading
	}{
		{"absorbed mid-turn", twoMessages, 0, messages(alpha, beta), []Reading{read, read}},
		{"by the client uuid alone", twoMessages, 0, []Message{{Text: "a text in no record", UUID: beta.UUID}}, []Reading{read}},
		{"by text without the uuid", twoMessages, 0, []Message{{Text: beta.Text}}, []Reading{read}},
		{"one enqueued, one not arrived", midrunSample(t, "queued-unread"), 0, messages(alpha, beta), []Reading{queued, missing}},
		{"read at wrap-up", wrapUp, 0, messages(wrapUp.Runs[0].Messages...), []Reading{read}},
		{"queued before the kill", midrunSample(t, "after-sigkill-with-queued"), 0, messages(queuedWord.Runs[0].Messages...), []Reading{queued}},
		{"still queued after the resume", queuedWord, 0, messages(queuedWord.Runs[0].Messages...), []Reading{queued}},
		{"not in the resumed run", queuedWord, 1, messages(queuedWord.Runs[0].Messages...), []Reading{missing}},
		{"first input of the resumed run", queuedWord, 1, []Message{{Text: queuedWord.Runs[1].FirstInput}}, []Reading{read}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := readRun(t, c.r, c.run).Delivery(c.msgs); !slices.Equal(got, c.want) {
				t.Fatalf("delivery = %v, want %v", got, c.want)
			}
		})
	}

	t.Run("constructed: equal texts counted", func(t *testing.T) {
		run := readConstructed(t, constructedRun(
			enqueueLine, dequeueLine, userLine,
			`{"type":"queue-operation","operation":"enqueue","content":"same"}`,
			`{"type":"queue-operation","operation":"enqueue","content":"same"}`,
			`{"type":"queue-operation","operation":"remove","content":"same","reason":"absorbed_mid_turn","commandUuid":"c1"}`,
		))
		same := Message{Text: "same"}
		cases := []struct {
			msgs []Message
			want []Reading
		}{
			{[]Message{same, same, same}, []Reading{read, queued, missing}},
			{[]Message{{Text: "same", UUID: "c1"}, same}, []Reading{read, queued}},
			{[]Message{{Text: "other", UUID: "c1"}, same, same}, []Reading{read, read, queued}},
			{[]Message{{Text: "same", UUID: "c2"}, same}, []Reading{read, queued}},
			{[]Message{{}, {Text: "first"}, {Text: "first"}}, []Reading{missing, read, missing}},
			{nil, []Reading{}},
		}
		for _, c := range cases {
			if got := run.Delivery(c.msgs); !slices.Equal(got, c.want) {
				t.Errorf("delivery of %+v = %v, want %v", c.msgs, got, c.want)
			}
		}
	})

	t.Run("unread run", func(t *testing.T) {
		k := configSample(t, sessionK)
		run, err := ReadRun(context.Background(), k.records(), sampleWorkDir, k.Session, Mark{FirstInput: "a first input in no record"})
		if err != nil || run.Status != StatusNoRun {
			t.Fatalf("%+v, %v", run, err)
		}
		if got := run.Delivery([]Message{{Text: k.Runs[0].FirstInput}}); !slices.Equal(got, []Reading{missing}) {
			t.Fatalf("delivery = %v", got)
		}
	})

	t.Run("readings", func(t *testing.T) {
		for _, r := range []Reading{read, queued, missing} {
			if !r.Valid() {
				t.Errorf("%q is not valid", r)
			}
		}
		if Reading("").Valid() || Reading("lost").Valid() {
			t.Error("an unknown reading is valid")
		}
	})
}

// TestReadRunStatus checks the status of a run without a record, without a
// part or with a record that cannot be read, and the errors of ReadRun.
func TestReadRunStatus(t *testing.T) {
	ctx := context.Background()
	k := configSample(t, sessionK)
	boom := errors.New("sandbox gone")
	open := Turn{End: TurnOpen}
	unread := func(t *testing.T, run Run) {
		t.Helper()
		if run.EndValue != nil || run.Turn != open {
			t.Fatalf("%q run keeps end value %+v and turn %+v", run.Status, run.EndValue, run.Turn)
		}
	}

	t.Run("unknown session", func(t *testing.T) {
		run, err := ReadRun(ctx, k.records(), sampleWorkDir, unknownSession, k.mark(0))
		if err != nil || run.Status != StatusNoRecord || run.Location != (Location{}) || run.Reason != "" {
			t.Fatalf("%+v, %v", run, err)
		}
		unread(t, run)
	})

	t.Run("mark not in the record", func(t *testing.T) {
		run, err := ReadRun(ctx, k.records(), sampleWorkDir, k.Session, Mark{FirstInput: "a first input in no record"})
		if err != nil || run.Status != StatusNoRun || run.Location != (Location{Rel: k.Rel, Found: true}) || run.Reason != "" {
			t.Fatalf("%+v, %v", run, err)
		}
		unread(t, run)
	})

	t.Run("reader fails after the cumulative record", func(t *testing.T) {
		data, err := os.ReadFile(k.Root + "/" + k.Rel)
		if err != nil {
			t.Fatal(err)
		}
		cut := 0
		for range 46 {
			cut += strings.IndexByte(string(data[cut:]), '\n') + 1
		}
		cut += 10
		src := k.records()
		src.FailReadAfter(k.Rel, cut, boom)
		run, err := ReadRun(ctx, src, sampleWorkDir, k.Session, k.mark(0))
		if err != nil || run.Status != StatusUnreadable || run.Location != (Location{Rel: k.Rel, Found: true}) ||
			run.Reason != k.Rel+": line 47: sandbox gone" {
			t.Fatalf("%+v, %v", run, err)
		}
		unread(t, run)
	})

	t.Run("listing fails", func(t *testing.T) {
		src := k.records()
		src.FailList("", boom)
		run, err := ReadRun(ctx, src, sampleWorkDir, unknownSession, k.mark(0))
		if err != nil || run.Status != StatusUnreadable || !strings.Contains(run.Reason, "sandbox gone") {
			t.Fatalf("%+v, %v", run, err)
		}
		unread(t, run)
	})

	rel := Path(sampleWorkDir, unknownSession)
	broken := []struct {
		name, line, reason string
	}{
		{"constructed: a broken line", `{"type":"user","SECRET`, "line 3: not valid JSON at byte 22"},
		{"constructed: no total cost", `{"type":"cost-state","modelUsage":{}}`, "line 3: cumulative record: field totalCostUSD is missing"},
		{"constructed: a negative cost", `{"type":"cost-state","totalCostUSD":-0.5,"modelUsage":{}}`, "line 3: cumulative record: field totalCostUSD is out of range"},
		{"constructed: an unrepresentable cost", `{"type":"cost-state","totalCostUSD":1e300,"modelUsage":{}}`, "line 3: cumulative record: field totalCostUSD is out of range"},
		{"constructed: no model usage", `{"type":"cost-state","totalCostUSD":0}`, "line 3: cumulative record: field modelUsage is missing"},
		{
			"constructed: a token count missing", `{"type":"cost-state","totalCostUSD":0,"modelUsage":{"SECRET":{"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":3}}}`,
			"line 3: cumulative record: a model in field modelUsage lacks a token count",
		},
		{
			"constructed: a negative token count", `{"type":"cost-state","totalCostUSD":0,"modelUsage":{"SECRET":{"inputTokens":1,"outputTokens":-2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4}}}`,
			"line 3: cumulative record: a model in field modelUsage has a negative token count",
		},
	}
	for _, c := range broken {
		t.Run(c.name, func(t *testing.T) {
			run := readConstructed(t, constructedRun(enqueueLine, userLine, c.line, endTurnLine))
			if run.Status != StatusUnreadable || run.Location != (Location{Rel: rel, Found: true}) || run.Reason != rel+": "+c.reason {
				t.Fatalf("%q at %+v: reason %q", run.Status, run.Location, run.Reason)
			}
			unread(t, run)
		})
	}

	t.Run("constructed: a malformed cumulative record outside the part", func(t *testing.T) {
		run := readConstructed(t, constructedRun(`{"type":"cost-state","totalCostUSD":0}`, enqueueLine, userLine, endTurnLine))
		if run.Status != StatusRead || run.EndValue != nil || run.Turn != (Turn{End: TurnEnded}) {
			t.Fatalf("%+v", run)
		}
	})

	t.Run("invalid arguments", func(t *testing.T) {
		for i, c := range []struct {
			workDir string
			m       Mark
		}{
			{"work/project", k.mark(0)},
			{sampleWorkDir + "/", k.mark(0)},
			{sampleWorkDir, Mark{}},
			{sampleWorkDir, Mark{FirstInput: "first", Later: []string{"first"}}},
		} {
			src := k.records()
			_, err := ReadRun(ctx, src, c.workDir, k.Session, c.m)
			if !errors.Is(err, agent.ErrInvalidRequest) {
				t.Errorf("case %d: %v", i, err)
			}
			checkCalls(t, src)
		}
		if _, err := ReadRun(ctx, k.records(), sampleWorkDir, "not-a-session", k.mark(0)); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("invalid session: %v", err)
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ReadRun(cctx, k.records(), sampleWorkDir, k.Session, k.mark(0)); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled: %v", err)
		}
	})

	t.Run("no reason quotes a line", func(t *testing.T) {
		for _, c := range broken {
			run := readConstructed(t, constructedRun(enqueueLine, userLine, c.line))
			if strings.Contains(run.Reason, "SECRET") {
				t.Errorf("%s: reason %q", c.name, run.Reason)
			}
		}
	})
}
