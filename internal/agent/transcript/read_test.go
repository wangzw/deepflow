package transcript

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/agenttest"
)

// Lines of constructed records; "SECRET" marks content no reason may quote.
const (
	enqueueLine = `{"type":"queue-operation","operation":"enqueue","timestamp":"2027-01-01T05:05:07.460Z","content":"first"}`
	userLine    = `{"type":"user","message":{"role":"user","content":"first"},"uuid":"u1","timestamp":"2027-01-01T05:05:07.577Z"}`
	skippedLine = `{"type":"attachment","attachment":{"note":"SECRET"}}`
	systemLine  = `{"type":"system","subtype":"api_error","error":{"status":500,"note":"SECRET"},"uuid":"s1","timestamp":"2027-01-01T04:00:44.385Z"}`
	costLine    = `{"type":"cost-state","totalCostUSD":0.5,"modelUsage":{"m":{"inputTokens":1,"outputTokens":2}}}`
	toolUseLine = `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"echo hi"}}],"stop_reason":"tool_use"}}`
)

const sessionK = "01a2cfa2-0f2a-7bc5-b8ab-857484a84c21"

func scanString(input string, limit int) ([]*entry, error) {
	var got []*entry
	err := scanLines(context.Background(), strings.NewReader(input), limit, func(e *entry) error {
		got = append(got, e)
		return nil
	})
	return got, err
}

func lineNumbers(entries []*entry) []int {
	var out []int
	for _, e := range entries {
		out = append(out, e.line)
	}
	return out
}

// jsonLine returns a skipped line of exactly size bytes.
func jsonLine(size int) string {
	const head, tail = `{"type":"attachment","pad":"`, `"}`
	return head + strings.Repeat("a", size-len(head)-len(tail)) + tail
}

func ts(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func ptr[T any](v T) *T { return &v }

// entriesByLine reads the record at rel of the configuration samples.
func entriesByLine(t *testing.T, rel string) map[int]*entry {
	t.Helper()
	src := agenttest.NewSessionRecords(os.DirFS("testdata/config/projects"))
	got := map[int]*entry{}
	err := readRecord(context.Background(), src, rel, func(e *entry) error {
		got[e.line] = e
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestReadLines checks the line rules of a record, the decoding of the
// entries later code reads, and that no reason quotes a line.
func TestReadLines(t *testing.T) {
	t.Run("format", func(t *testing.T) {
		cases := []struct {
			name      string
			input     string
			limit     int
			wantLines []int
			errLine   int
			problem   string
		}{
			{name: "each decoded type", input: strings.Join([]string{enqueueLine, skippedLine, userLine, systemLine, costLine, toolUseLine}, "\n") + "\n", wantLines: []int{1, 3, 4, 5, 6}},
			{name: "skipped whatever its shape", input: `{"type":"api-request-blob","message":12,"content":{"x":["SECRET"]},"timestamp":5}` + "\n"},
			{name: "line at the limit", input: jsonLine(200) + "\n" + userLine + "\n", limit: 200, wantLines: []int{2}},
			{name: "line over the limit", input: userLine + "\n" + jsonLine(201) + "\n", limit: 200, errLine: 2, problem: "longer than 200 bytes"},
			{name: "last line over the limit", input: userLine + "\n" + jsonLine(201), limit: 200, errLine: 2, problem: "longer than 200 bytes"},
			{name: "partial last line", input: enqueueLine + "\n" + `{"type":"user","message":{"content":"SECRET`, wantLines: []int{1}},
			{name: "complete last line without newline", input: enqueueLine + "\n" + userLine, wantLines: []int{1, 2}},
			{name: "broken line", input: enqueueLine + "\n" + `{"type":"user","message":SECRET}` + "\n" + userLine + "\n", errLine: 2, problem: "not valid JSON at byte"},
			{name: "broken last line with its newline", input: enqueueLine + "\n" + `{"type":"user","message":"SECRET` + "\n", errLine: 2, problem: "not valid JSON"},
			{name: "empty line", input: enqueueLine + "\n\n" + userLine + "\n", errLine: 2, problem: "not a JSON object"},
			{name: "array", input: `["SECRET"]` + "\n", errLine: 1, problem: "not a JSON object"},
			{name: "string", input: `"SECRET"` + "\n", errLine: 1, problem: "not a JSON object"},
			{name: "null", input: "null\n", errLine: 1, problem: "not a JSON object"},
			{name: "wrong field type", input: `{"type":"user","uuid":["SECRET"]}` + "\n", errLine: 1, problem: "field uuid has the wrong type"},
			{name: "wrong cost type", input: `{"type":"cost-state","totalCostUSD":"SECRET"}` + "\n", errLine: 1, problem: "field totalCostUSD has the wrong type"},
			{name: "fractional token count", input: `{"type":"cost-state","modelUsage":{"m":{"inputTokens":12345.678}}}` + "\n", errLine: 1, problem: "has the wrong type"},
			{name: "bad timestamp", input: `{"type":"assistant","timestamp":"SECRET"}` + "\n", errLine: 1, problem: "field timestamp is not an RFC 3339 time"},
			{name: "wrong block field type", input: `{"type":"user","message":{"content":[{"type":"tool_result","is_error":"SECRET"}]}}` + "\n", errLine: 1, problem: "field message.content"},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				limit := c.limit
				if limit == 0 {
					limit = maxLine
				}
				got, err := scanString(c.input, limit)
				if c.errLine == 0 {
					if err != nil {
						t.Fatal(err)
					}
					if lines := lineNumbers(got); !reflect.DeepEqual(lines, c.wantLines) {
						t.Fatalf("lines = %v, want %v", lines, c.wantLines)
					}
					return
				}
				var ue *unreadableError
				if !errors.As(err, &ue) || ue.line != c.errLine || !strings.Contains(ue.problem, c.problem) {
					t.Fatalf("error = %v, want line %d: %s", err, c.errLine, c.problem)
				}
				if msg := err.Error(); strings.Contains(msg, "SECRET") || strings.Contains(msg, "12345") {
					t.Fatalf("reason quotes the line: %s", msg)
				}
			})
		}
	})

	t.Run("shapes of constructed lines", func(t *testing.T) {
		got, err := scanString(strings.Join([]string{
			`{"type":"user","message":{"content":"` + strings.Repeat("a", 1<<20) + `"}}`,
			`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t","content":7}]}}`,
			`{"type":"queue-operation","operation":"enqueue","content":[1]}`,
			`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t","name":"X","input":"SECRET"}]}}`,
		}, "\n")+"\n", maxLine)
		if err != nil {
			t.Fatal(err)
		}
		if len(got[0].text) != 1<<20 || !got[0].hasText {
			t.Errorf("long text: %d bytes, hasText %v", len(got[0].text), got[0].hasText)
		}
		if want := []toolResult{{toolUseID: "t"}}; !reflect.DeepEqual(got[1].toolResults, want) {
			t.Errorf("tool results = %+v", got[1].toolResults)
		}
		if got[2].content != "" || got[2].operation != opEnqueue {
			t.Errorf("enqueue = %+v", got[2])
		}
		if want := []toolUse{{id: "t", name: "X"}}; !reflect.DeepEqual(got[3].toolUses, want) {
			t.Errorf("tool uses = %+v", got[3].toolUses)
		}
	})

	t.Run("every sample decodes", func(t *testing.T) {
		for _, r := range samples(t) {
			if err := readRecord(context.Background(), r.records(), r.Rel, func(*entry) error { return nil }); err != nil {
				t.Errorf("%s: %v", r.File, err)
			}
		}
		subagents, err := fs.Glob(os.DirFS("testdata/config/projects"), "*/*/subagents/*.jsonl")
		if err != nil || len(subagents) != 3 {
			t.Fatalf("subagent records = %v, %v", subagents, err)
		}
		for _, rel := range subagents {
			entriesByLine(t, rel)
		}
	})

	t.Run("decoded fields", func(t *testing.T) {
		k := configSample(t, sessionK)
		dir := "-work-project/"
		sub := dir + "01a2cf7e-3c81-7efa-9bfe-d85f423d1725/subagents/agent-a71ea41d90b262e8c.jsonl"
		cases := []struct {
			rel  string
			want entry
		}{
			{k.Rel, entry{line: 3, kind: typeQueue, timestamp: ts(t, "2027-01-01T05:05:07.460Z"), operation: opEnqueue, content: k.Runs[0].FirstInput}},
			{k.Rel, entry{
				line: 5, kind: typeUser, timestamp: ts(t, "2027-01-01T05:05:07.577Z"), uuid: "4506d446-a8b0-4c5a-96fc-8fa403ac0ae3",
				text: k.Runs[0].FirstInput, hasText: true,
			}},
			{k.Rel, entry{
				line: 32, kind: typeAssistant, timestamp: ts(t, "2027-01-01T05:05:09.706Z"), uuid: "17c3ed68-e955-478b-9b5b-fbacd52a2ffa",
				toolUses: []toolUse{{id: "toolu_01FrNohk2tuFdw2xgNopxHtN", name: "Bash", command: "echo k2-first"}}, stopReason: "tool_use",
			}},
			{k.Rel, entry{
				line: 33, kind: typeUser, timestamp: ts(t, "2027-01-01T05:05:09.747Z"), uuid: "ecc58999-5609-4db6-b78a-81af8ce28758",
				toolResults: []toolResult{{toolUseID: "toolu_01FrNohk2tuFdw2xgNopxHtN", text: "k2-first"}},
			}},
			{k.Rel, entry{line: 45, kind: typeCost, cost: &costState{
				TotalCostUSD: ptr(0.00378861),
				ModelUsage: map[string]modelUsage{"claude-haiku-5-5": {
					InputTokens: ptr[int64](4), OutputTokens: ptr[int64](92), CacheReadInputTokens: ptr[int64](46641), CacheCreationInputTokens: ptr[int64](16379),
				}},
			}}},
			{k.Rel, entry{
				line: 64, kind: typeUser, timestamp: ts(t, "2027-01-01T05:06:02.841Z"), uuid: "ef1adf10-ddee-4a3c-bbc7-008a0118c9f1",
				toolResults: []toolResult{{
					toolUseID: "toolu_016bCZjwt84aZ2nF9h8UmaMb", isError: true,
					text: "[Tool call interrupted: the session ended before this call's result was recorded, so its outcome is unknown. Check whether it took effect before relying on it or running it again.]",
				}},
				toolDenialKind: "interrupted",
			}},
			{dir + "01a2cf5e-8425-7dbe-be1e-27f5d5a70676.jsonl", entry{
				line: 40, kind: typeQueue, timestamp: ts(t, "2027-01-01T03:50:49.395Z"), operation: "remove",
				content: "Also append the word BETA to your final reply.", reason: "absorbed_mid_turn", commandUUID: "3f1b6f0e-5b1a-4c6e-9b53-0a6d2f7c1e42",
			}},
			{dir + "01a2cf68-2f10-7df3-a398-829c3285a3f4.jsonl", entry{
				line: 23, kind: typeAssistant, timestamp: ts(t, "2027-01-01T04:00:44.385Z"), uuid: "c40f5b47-6607-42bc-8e3b-84a24e945d0b",
				stopReason: "stop_sequence", isAPIErrorMessage: true, errorCode: "authentication_failed",
			}},
			{dir + "01a2cf6b-0e5e-787e-8673-66170feb0557.jsonl", entry{
				line: 20, kind: typeSystem, timestamp: ts(t, "2027-01-01T04:03:49.910Z"), uuid: "d24af439-ff87-4d9f-8aed-8844e5edc89c",
			}},
			{dir + "01a2cf75-144b-73df-bb60-e304e9575bb2.jsonl", entry{
				line: 34, kind: typeUser, timestamp: ts(t, "2027-01-01T04:16:06.849Z"), uuid: "da3a7fa0-b5d4-44bd-b6c4-51751fced52d",
				interruptedByCancel: true,
			}},
			{sub, entry{
				line: 15, kind: typeAssistant, timestamp: ts(t, "2027-01-01T04:24:52.315Z"), uuid: "d26a6bf0-72ec-4be6-848a-2d7fe3b60410",
				sidechain: true, agentID: "a71ea41d90b262e8c",
				toolUses: []toolUse{{id: "toolu_01WeHzVzUH5w5j8bnZxDB72Z", name: "Bash", command: "echo out-sub; exit 4"}}, stopReason: "tool_use",
			}},
			{sub, entry{
				line: 16, kind: typeUser, timestamp: ts(t, "2027-01-01T04:24:52.340Z"), uuid: "c13433f6-9a75-44ab-9271-571454dc94c6",
				sidechain: true, agentID: "a71ea41d90b262e8c",
				toolResults: []toolResult{{toolUseID: "toolu_01WeHzVzUH5w5j8bnZxDB72Z", isError: true, text: "Exit code 4\nout-sub"}},
			}},
		}
		read := map[string]map[int]*entry{}
		for _, c := range cases {
			if read[c.rel] == nil {
				read[c.rel] = entriesByLine(t, c.rel)
			}
			got := read[c.rel][c.want.line]
			if got == nil || !reflect.DeepEqual(*got, c.want) {
				t.Errorf("%s line %d:\n got %+v\nwant %+v", c.rel, c.want.line, got, c.want)
			}
		}

		handBack := entriesByLine(t, dir+"01a2cf7e-3c81-7efa-9bfe-d85f423d1725.jsonl")[47]
		if len(handBack.toolResults) != 1 || handBack.toolResults[0].toolUseID != "toolu_01RqVUFhRTgmtrRJBAK7R75M" ||
			handBack.toolResults[0].isError || !strings.HasPrefix(handBack.toolResults[0].text, "[Subagent hand-back]") ||
			!strings.HasSuffix(handBack.toolResults[0].text, "duration_ms: 2462</usage>") {
			t.Errorf("tool result with text blocks = %+v", handBack.toolResults)
		}
	})

	t.Run("source failures", func(t *testing.T) {
		ctx := context.Background()
		k := configSample(t, sessionK)
		boom := errors.New("sandbox gone")
		nop := func(*entry) error { return nil }

		src := k.records()
		src.FailRead(k.Rel, boom)
		err := readRecord(ctx, src, k.Rel, nop)
		var ue *unreadableError
		if !errors.As(err, &ue) || !errors.Is(err, boom) || err.Error() != k.Rel+": sandbox gone" {
			t.Fatalf("failed open = %v", err)
		}

		data, err := os.ReadFile(k.Root + "/" + k.Rel)
		if err != nil {
			t.Fatal(err)
		}
		const cut = 3000
		src = k.records()
		src.FailReadAfter(k.Rel, cut, boom)
		err = readRecord(ctx, src, k.Rel, nop)
		wantLine := strings.Count(string(data[:cut]), "\n") + 1
		if !errors.As(err, &ue) || !errors.Is(err, boom) || err.Error() != k.Rel+": line "+strconv.Itoa(wantLine)+": sandbox gone" {
			t.Fatalf("failed read = %v, want line %d", err, wantLine)
		}

		err = readRecord(ctx, k.records(), "-work-project/"+string(unknownSession)+".jsonl", nop)
		if !errors.As(err, &ue) {
			t.Fatalf("missing record = %v", err)
		}

		err = readRecord(ctx, k.records(), k.Rel, func(e *entry) error {
			if e.kind == typeCost {
				return e.malformed("bad cumulative record")
			}
			return nil
		})
		if err == nil || err.Error() != k.Rel+": line 45: bad cumulative record" {
			t.Fatalf("malformed = %v", err)
		}

		err = readRecord(ctx, k.records(), k.Rel, func(*entry) error { return boom })
		if !errors.Is(err, boom) || errors.As(err, &ue) {
			t.Fatalf("callback error = %v", err)
		}

		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if err = readRecord(cctx, k.records(), k.Rel, nop); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled = %v", err)
		}
		err = scanLines(cctx, strings.NewReader(userLine+"\n"), maxLine, nop)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled scan = %v", err)
		}
	})
}

// partBounds scans a run and returns, with the outcome, the first line in
// the run's part and the first line after it, 0 when there is none.
func partBounds(t *testing.T, src *agenttest.SessionRecords, r sampleRecord, m Mark) (runScan, int, int) {
	t.Helper()
	var firstIn, firstAfter int
	prev := beforePart
	out, err := scanRun(context.Background(), src, sampleWorkDir, r.Session, m, func(e *entry, pos position) error {
		if pos < prev {
			t.Fatalf("line %d: position %d after %d", e.line, pos, prev)
		}
		prev = pos
		if pos == inPart && firstIn == 0 {
			firstIn = e.line
		}
		if pos == afterPart && firstAfter == 0 {
			firstAfter = e.line
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out, firstIn, firstAfter
}

// TestRunParts checks how marks cut a record into the parts of its runs, and
// the outcome of a scan when there is no record, no part or a failure.
func TestRunParts(t *testing.T) {
	t.Run("consecutive runs", func(t *testing.T) {
		for _, r := range samples(t) {
			for i := range r.Runs {
				out, firstIn, firstAfter := partBounds(t, r.records(), r, r.mark(i))
				if out.status != StatusRead || out.loc != (Location{Rel: r.Rel, Found: true}) || firstIn == 0 {
					t.Fatalf("%s run %d: %+v, part from line %d", r.File, i, out, firstIn)
				}
				if i+1 < len(r.Runs) {
					_, nextIn, _ := partBounds(t, r.records(), r, r.mark(i+1))
					if firstAfter != nextIn {
						t.Errorf("%s run %d ends before line %d, run %d starts at %d", r.File, i, firstAfter, i+1, nextIn)
					}
				} else if firstAfter != 0 {
					t.Errorf("%s last run %d ends before line %d", r.File, i, firstAfter)
				}
			}
		}
	})

	k := configSample(t, sessionK)
	queued := configSample(t, "01a2cf86-fa78-7fd9-b380-32db581e99fb")
	twoMessages := configSample(t, "01a2cf5e-8425-7dbe-be1e-27f5d5a70676")
	cases := []struct {
		name              string
		r                 sampleRecord
		m                 Mark
		firstIn, firstEnd int
	}{
		{"session K run 1", k, k.mark(0), 3, 48},
		{"session K run 2", k, k.mark(1), 48, 61},
		{"session K run 3, synthetic result before its user entry", k, k.mark(2), 61, 0},
		{"session K run 2 before the resume", midrunSample(t, "after-sigkill-completed-run"), k.mark(1), 48, 0},
		{"orphan queued message stays in run 1", queued, queued.mark(0), 3, 33},
		{"run 2 after the orphan", queued, queued.mark(1), 33, 0},
		{"a later text cuts the part", twoMessages, Mark{FirstInput: twoMessages.Runs[0].FirstInput, Later: []string{twoMessages.Runs[0].Messages[0].Text}}, 3, 33},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, firstIn, firstAfter := partBounds(t, c.r.records(), c.r, c.m)
			if out.status != StatusRead || firstIn != c.firstIn || firstAfter != c.firstEnd {
				t.Fatalf("%+v: part from line %d to before %d, want %d to before %d", out, firstIn, firstAfter, c.firstIn, c.firstEnd)
			}
		})
	}

	t.Run("outcomes", func(t *testing.T) {
		ctx := context.Background()
		boom := errors.New("sandbox gone")
		called := 0
		count := func(*entry, position) error {
			called++
			return nil
		}

		out, err := scanRun(ctx, k.records(), sampleWorkDir, unknownSession, k.mark(0), count)
		if err != nil || out != (runScan{status: StatusNoRecord}) || called != 0 {
			t.Fatalf("unknown session: %+v, %v, %d calls", out, err, called)
		}

		out, firstIn, _ := partBounds(t, k.records(), k, Mark{FirstInput: "a first input in no record"})
		if out != (runScan{loc: Location{Rel: k.Rel, Found: true}, status: StatusNoRun}) || firstIn != 0 {
			t.Fatalf("mark not in the record: %+v", out)
		}

		src := k.records()
		src.FailList("", boom)
		out, err = scanRun(ctx, src, sampleWorkDir, unknownSession, k.mark(0), count)
		if err != nil || out.status != StatusUnreadable || !strings.Contains(out.reason, "sandbox gone") {
			t.Fatalf("listing error: %+v, %v", out, err)
		}

		src = k.records()
		src.FailReadAfter(k.Rel, 3000, boom)
		out, err = scanRun(ctx, src, sampleWorkDir, k.Session, k.mark(0), count)
		if err != nil || out.status != StatusUnreadable || out.loc.Rel != k.Rel || !strings.HasPrefix(out.reason, k.Rel+": line ") {
			t.Fatalf("read error: %+v, %v", out, err)
		}

		out, err = scanRun(ctx, k.records(), sampleWorkDir, k.Session, k.mark(0), func(e *entry, pos position) error {
			if e.kind == typeCost && pos == inPart {
				return e.malformed("bad cumulative record")
			}
			return nil
		})
		if err != nil || out.status != StatusUnreadable || out.reason != k.Rel+": line 45: bad cumulative record" {
			t.Fatalf("malformed entry: %+v, %v", out, err)
		}

		_, err = scanRun(ctx, k.records(), sampleWorkDir, k.Session, k.mark(0), func(*entry, position) error { return boom })
		if !errors.Is(err, boom) {
			t.Fatalf("callback error: %v", err)
		}

		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err = scanRun(cctx, k.records(), sampleWorkDir, k.Session, k.mark(0), count); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled: %v", err)
		}
	})

	t.Run("statuses", func(t *testing.T) {
		for _, s := range []Status{StatusRead, StatusNoRecord, StatusNoRun, StatusUnreadable} {
			if !s.Valid() {
				t.Errorf("%q is not valid", s)
			}
		}
		if Status("").Valid() || Status("lost").Valid() {
			t.Error("an unknown status is valid")
		}
	})
}
