package claudecode

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const followRun ids.RunID = "0190f3c4-5a6b-7c8d-9e0f-a1b2c3d4e5f7"

// mcp_servers entries as init events list the deepflow server when it was
// refused at connect and when it connected.
const (
	serverFailed    = `{"name":"deepflow","source":"dynamic","status":"failed"}`
	serverConnected = `{"name":"deepflow","status":"connected","source":"dynamic"}`
)

const (
	lineInit        = `{"type":"system","subtype":"init","model":"claude-haiku-5-5","mcp_servers":[` + serverConnected + `]}`
	lineAssistant   = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"ok"}]},"parent_tool_use_id":null}`
	lineResult      = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","modelUsage":{"claude-haiku-5-5":{"inputTokens":3,"outputTokens":5,"cacheReadInputTokens":7,"cacheCreationInputTokens":11}},"total_cost_usd":0.001}`
	lineBackground1 = `{"type":"system","subtype":"background_tasks_changed","tasks":[{"id":"t1"}]}`
	// lineHandBackEcho is the echo Claude Code writes when a background
	// subagent hands its conclusion back to the main session.
	lineHandBackEcho = `{"type":"user","message":{"role":"user","content":"Another Claude session sent a message"},"parent_tool_use_id":null,` +
		`"uuid":"00000000-0000-4000-8000-000000000001","isReplay":true,"isSynthetic":true,"origin":{"kind":"peer","from":"a0123456789abcdef"}}`
)

func initLine(servers ...string) string {
	return `{"type":"system","subtype":"init","model":"claude-haiku-5-5","mcp_servers":[` + strings.Join(servers, ",") + `]}`
}

// otherEchoUUID is carried by no registered message.
const otherEchoUUID = "00000000-0000-4000-8000-000000000002"

func echoLine(uuid string) string {
	return `{"type":"user","message":{"role":"user","content":"hi"},"isReplay":true,"uuid":"` + uuid + `"}`
}

func apiErrorLine(code, parent string) string {
	return `{"type":"assistant","message":{"role":"assistant","model":"<synthetic>","content":[{"type":"text","text":"API Error"}]},"parent_tool_use_id":` +
		parent + `,"error":"` + code + `","is_api_error_message":true}`
}

// rateLimitLine builds a rate_limit_event whose overall and overage statuses
// are rejected, with the given unifiedWindows members.
func rateLimitLine(windows ...string) string {
	return `{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":1798900000,"overageStatus":"rejected","unifiedWindows":{` +
		strings.Join(windows, ",") + `}}}`
}

func window(name, status string, resetsAt int64) string {
	return fmt.Sprintf(`%q:{"utilization":1,"resetsAt":%d,"status":%q}`, name, resetsAt, status)
}

func pendingMsg(id string, purpose agent.MessagePurpose, uncertain bool) Pending {
	m := agent.MessageID(id)
	return Pending{ID: m, UUID: MessageUUID(followRun, m), Purpose: purpose, Uncertain: uncertain}
}

func feed(t *testing.T, f *Follower, lines ...string) Step {
	t.Helper()
	var st Step
	for _, l := range lines {
		var err error
		if st, err = f.Line([]byte(l)); err != nil {
			t.Fatalf("Line(%s): %v", l, err)
		}
	}
	return st
}

// sampleWrites returns the messages a sample wrote, keyed by the stdout line
// they followed (-1 for before any). A message is registered when its line is
// complete, under the ids m0, m1, ... with the purposes first input then user,
// and the uuid the written line carries or else one from MessageUUID. A line
// that a malformed write took part in is not registered.
func sampleWrites(t *testing.T, s sample) map[int][]Pending {
	t.Helper()
	writes := map[int][]Pending{}
	var line string
	broken := false
	n := 0
	for _, a := range s.Actions {
		if a.Action != actionWrite || a.Kind == writeInterrupt {
			continue
		}
		line += a.Bytes
		broken = broken || a.Malformed()
		if !strings.HasSuffix(a.Bytes, "\n") {
			continue
		}
		if !broken {
			id := agent.MessageID(fmt.Sprintf("m%d", n))
			p := Pending{ID: id, UUID: MessageUUID(followRun, id), Purpose: agent.PurposeUser}
			if n == 0 {
				p.Purpose = agent.PurposeFirstInput
			}
			var msg struct {
				UUID string `json:"uuid"`
			}
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				t.Fatalf("%s: written line %q: %v", s.File, line, err)
			}
			if msg.UUID != "" {
				p.UUID = msg.UUID
			}
			writes[a.AfterStdoutLine] = append(writes[a.AfterStdoutLine], p)
			n++
		}
		line, broken = "", false
	}
	return writes
}

// replayed is a sample fed through a Follower. For each stdout line it holds
// the line's step, and the summary and ShouldClose after the line and the
// writes that followed it.
type replayed struct {
	f     *Follower
	steps []Step
	sums  []Summary
	close []bool
}

func replaySample(t *testing.T, file string) replayed {
	t.Helper()
	return replayWrites(t, file, sampleWrites(t, sampleEntry(t, file)))
}

func replayWrites(t *testing.T, file string, writes map[int][]Pending) replayed {
	t.Helper()
	r := replayed{f: NewFollower()}
	for _, p := range writes[-1] {
		r.f.Wrote(p)
	}
	for i, line := range sampleLines(t, file) {
		st, err := r.f.Line(line)
		if err != nil {
			t.Fatalf("%s line %d: %v", file, i, err)
		}
		for _, p := range writes[i] {
			r.f.Wrote(p)
		}
		r.steps = append(r.steps, st)
		r.sums = append(r.sums, r.f.Summary())
		r.close = append(r.close, r.f.ShouldClose())
	}
	return r
}

func (r replayed) closeLines() []int {
	var lines []int
	for i, c := range r.close {
		if c {
			lines = append(lines, i)
		}
	}
	return lines
}

func checkConfirmations(t *testing.T, file string, steps []Step, want map[int][]agent.MessageID) {
	t.Helper()
	for i, st := range steps {
		if !slices.Equal(st.Confirmed, want[i]) {
			t.Errorf("%s line %d confirmed %q, want %q", file, i, st.Confirmed, want[i])
		}
	}
}

// TestFollowerConfirmsInWriteOrder checks that echoes confirm the messages of
// stdin-three-messages in write order, with or without the client uuid.
func TestFollowerConfirmsInWriteOrder(t *testing.T) {
	const file = "stdin-three-messages.jsonl"
	want := map[int][]agent.MessageID{1: {"m0"}, 8: {"m1"}, 9: {"m2"}, 10: {"m3"}}
	r := replaySample(t, file)
	checkConfirmations(t, file, r.steps, want)
	if p := r.f.Summary().Pending; len(p) != 0 {
		t.Errorf("pending at the end = %v", p)
	}

	writes := sampleWrites(t, sampleEntry(t, file))
	for _, ps := range writes {
		for i := range ps {
			ps[i].UUID = MessageUUID(followRun, ps[i].ID)
		}
	}
	checkConfirmations(t, file, replayWrites(t, file, writes).steps, want)
}

// TestFollowerConfirmsByClientUUID checks that the echo carrying a message's
// uuid confirms that message and an echo carrying another uuid confirms the
// oldest pending message.
func TestFollowerConfirmsByClientUUID(t *testing.T) {
	const file = "stdin-two-messages-client-uuid.jsonl"
	writes := sampleWrites(t, sampleEntry(t, file))
	if got := writes[4]; len(got) != 2 || got[1].UUID != "3f1b6f0e-5b1a-4c6e-9b53-0a6d2f7c1e42" || got[0].UUID != MessageUUID(followRun, "m1") {
		t.Fatalf("writes after line 4 = %+v", got)
	}
	checkConfirmations(t, file, replaySample(t, file).steps, map[int][]agent.MessageID{1: {"m0"}, 9: {"m1"}, 10: {"m2"}})

	lines := sampleLines(t, file)
	f := NewFollower()
	for _, p := range writes[-1] {
		f.Wrote(p)
	}
	for i := 0; i <= 8; i++ {
		feed(t, f, string(lines[i]))
		for _, p := range writes[i] {
			f.Wrote(p)
		}
	}
	if st := feed(t, f, string(lines[10])); !slices.Equal(st.Confirmed, []agent.MessageID{"m2"}) {
		t.Errorf("echo of m2 first confirmed %q", st.Confirmed)
	}
	if st := feed(t, f, string(lines[9])); !slices.Equal(st.Confirmed, []agent.MessageID{"m1"}) {
		t.Errorf("echo of m1 second confirmed %q", st.Confirmed)
	}
}

// TestFollowerWaitsAtWrapUp checks that a written message still unconfirmed
// at a turn end keeps standard input open until the turn it starts ends.
func TestFollowerWaitsAtWrapUp(t *testing.T) {
	for _, tc := range []struct {
		file                    string
		firstResult, lastResult int
	}{
		{"stdin-message-at-wrap-up.jsonl", 9, 13},
		{"stdin-message-after-result.jsonl", 7, 11},
	} {
		r := replaySample(t, tc.file)
		if !r.steps[tc.firstResult].TurnEnded {
			t.Errorf("%s: line %d did not end a turn", tc.file, tc.firstResult)
		}
		if p := r.sums[tc.firstResult].Pending; len(p) != 1 || p[0].ID != "m1" || p[0].Uncertain {
			t.Errorf("%s: pending after line %d = %+v, want the written m1", tc.file, tc.firstResult, p)
		}
		if got := r.closeLines(); !slices.Equal(got, []int{tc.lastResult}) {
			t.Errorf("%s: ShouldClose at lines %v, want [%d]", tc.file, got, tc.lastResult)
		}
	}
}

// TestFollowerClosesAfterLastResult checks that a single-turn run should close
// at its result and not before.
func TestFollowerClosesAfterLastResult(t *testing.T) {
	for file, last := range map[string]int{"launch-haiku.jsonl": 7, "usage-session-a-run1.jsonl": 10} {
		if got := replaySample(t, file).closeLines(); !slices.Equal(got, []int{last}) {
			t.Errorf("%s: ShouldClose at lines %v, want [%d]", file, got, last)
		}
	}
}

// TestFollowerUncertainWriteBlocks checks that a write with an unknown outcome
// blocks further writes until confirmed and, unconfirmed at a turn end,
// closes standard input where a written message would wait.
func TestFollowerUncertainWriteBlocks(t *testing.T) {
	f := NewFollower()
	f.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, f, lineInit, echoLine(otherEchoUUID), lineAssistant)
	if !f.CanWrite() {
		t.Fatal("CanWrite false with nothing uncertain")
	}
	u1 := pendingMsg("u1", agent.PurposeUser, true)
	f.Wrote(u1)
	feed(t, f, lineAssistant)
	if f.CanWrite() {
		t.Error("CanWrite true while an uncertain write is unconfirmed")
	}
	if st := feed(t, f, echoLine(u1.UUID)); !slices.Equal(st.Confirmed, []agent.MessageID{"u1"}) {
		t.Errorf("echo confirmed %q, want u1", st.Confirmed)
	}
	if !f.CanWrite() {
		t.Error("CanWrite false after the uncertain write was confirmed")
	}

	f.Wrote(pendingMsg("u2", agent.PurposeUser, false))
	f.Wrote(pendingMsg("u3", agent.PurposeUser, true))
	if f.ShouldClose() {
		t.Error("ShouldClose true while the turn runs")
	}
	feed(t, f, lineBackground1, lineResult)
	if !f.ShouldClose() {
		t.Error("ShouldClose false with an uncertain write unconfirmed at the turn end")
	}

	g := NewFollower()
	g.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, g, lineInit, echoLine(otherEchoUUID), lineAssistant)
	g.Wrote(pendingMsg("u4", agent.PurposeUser, false))
	feed(t, g, lineResult)
	if g.ShouldClose() {
		t.Error("ShouldClose true with only a written message pending at the turn end")
	}
}

// TestFollowerUncertainFirstInputCloses checks that an unconfirmed first input
// with an unknown outcome closes standard input at once.
func TestFollowerUncertainFirstInputCloses(t *testing.T) {
	f := NewFollower()
	f.Wrote(pendingMsg("first", agent.PurposeFirstInput, true))
	if !f.ShouldClose() || f.CanWrite() {
		t.Errorf("before any output: ShouldClose %v CanWrite %v, want true false", f.ShouldClose(), f.CanWrite())
	}
	feed(t, f, lineInit)
	if !f.ShouldClose() {
		t.Error("ShouldClose false while the uncertain first input is unconfirmed")
	}
	feed(t, f, echoLine(otherEchoUUID))
	if f.ShouldClose() || !f.CanWrite() {
		t.Errorf("after the echo: ShouldClose %v CanWrite %v, want false true", f.ShouldClose(), f.CanWrite())
	}

	g := NewFollower()
	g.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	if g.ShouldClose() {
		t.Error("ShouldClose true for a written first input before any output")
	}
}

// TestFollowerWaitsForBackgroundTasks checks that a background subagent keeps
// standard input open past the first result until the turn after it ends.
func TestFollowerWaitsForBackgroundTasks(t *testing.T) {
	r := replaySample(t, "usage-background-subagent.jsonl")
	if !r.steps[13].TurnEnded || r.sums[13].BackgroundTasks != 1 {
		t.Errorf("line 13: turn ended %v, background tasks %d; want true 1", r.steps[13].TurnEnded, r.sums[13].BackgroundTasks)
	}
	if got := r.closeLines(); !slices.Equal(got, []int{24}) {
		t.Errorf("ShouldClose at lines %v, want [24]", got)
	}
	if n := r.f.Summary().BackgroundTasks; n != 0 {
		t.Errorf("background tasks at the end = %d", n)
	}
}

// TestFollowerInitAndResultAfterResult checks that the init and result events
// Claude Code emits after a turn's result when a background subagent returns
// are accepted, and that the last result gives the end value and the outcome.
// usage-background-subagent has one such turn; the constructed stream has the
// shape of a run that gave three results for one message: the subagent's
// hand-back turn, echoed as a synthetic message, then a further init and a
// result with no turns and no terminal_reason.
func TestFollowerInitAndResultAfterResult(t *testing.T) {
	const file = "usage-background-subagent.jsonl"
	r := replaySample(t, file)
	for _, c := range []struct {
		line, inits, results int
		ended                bool
	}{{13, 1, 1, true}, {22, 2, 1, false}, {24, 2, 2, true}} {
		if st, s := r.steps[c.line], r.sums[c.line]; st.TurnEnded != c.ended || s.Inits != c.inits || s.Results != c.results {
			t.Errorf("%s line %d: turn ended %v, inits %d, results %d; want %v %d %d",
				file, c.line, st.TurnEnded, s.Inits, s.Results, c.ended, c.inits, c.results)
		}
	}
	checkLastResultDecides(t, file, r.f.Summary(), string(sampleLines(t, file)[24]))

	const (
		lineSubagent     = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"sub-done"}]},"parent_tool_use_id":"toolu_1"}`
		lineBackground0  = `{"type":"system","subtype":"background_tasks_changed","tasks":[]}`
		usage            = `"modelUsage":{"claude-haiku-5-5":{"inputTokens":9,"outputTokens":40,"cacheReadInputTokens":70,"cacheCreationInputTokens":11}},"total_cost_usd":0.0074`
		lineHandBackDone = `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","num_turns":1,` + usage + `}`
		lineNoTurnResult = `{"type":"result","subtype":"success","is_error":false,"num_turns":0,` + usage + `}`
	)
	first := pendingMsg("first", agent.PurposeFirstInput, false)
	f := NewFollower()
	f.Wrote(first)
	feed(t, f, initLine(serverConnected), echoLine(first.UUID), lineAssistant, lineBackground1, lineResult)
	if f.ShouldClose() {
		t.Error("ShouldClose true at the first result while a background task runs")
	}
	feed(t, f, lineSubagent, lineBackground0, initLine(serverConnected))
	if st := feed(t, f, lineHandBackEcho); len(st.Confirmed) != 0 {
		t.Errorf("the hand-back echo confirmed %q with nothing pending", st.Confirmed)
	}
	if st := feed(t, f, lineAssistant, lineHandBackDone); !st.TurnEnded || !f.ShouldClose() {
		t.Errorf("hand-back result: turn ended %v, ShouldClose %v; want true true", st.TurnEnded, f.ShouldClose())
	}
	feed(t, f, initLine(serverConnected))
	if f.ShouldClose() {
		t.Error("ShouldClose true after the third init")
	}
	if st := feed(t, f, lineNoTurnResult); !st.TurnEnded || !f.ShouldClose() {
		t.Errorf("third result: turn ended %v, ShouldClose %v; want true true", st.TurnEnded, f.ShouldClose())
	}
	if s := f.Summary(); s.Inits != 3 || s.Results != 3 || s.BackgroundTasks != 0 || len(s.Pending) != 0 || s.APIError != "" || s.LastTurnInGap {
		t.Errorf("constructed: summary %+v", s)
	}
	checkLastResultDecides(t, "constructed", f.Summary(), lineNoTurnResult)
}

// checkLastResultDecides checks that the end value is the usage of last, the
// run's last result event, and that the run is judged by its result file.
func checkLastResultDecides(t *testing.T, name string, s Summary, last string) {
	t.Helper()
	var r resultFacts
	if err := json.Unmarshal([]byte(last), &r); err != nil {
		t.Fatal(err)
	}
	want, err := ParseModelUsage(r.ModelUsage, r.CostUSD)
	if err != nil {
		t.Fatal(err)
	}
	if got := EndValue(s); got == nil || !reflect.DeepEqual(*got, want) {
		t.Errorf("%s: end value %+v, want %+v", name, got, want)
	}
	o := Judge(Facts{ExitCode: exitCode(0), Stream: withDeepflowConnected(s), TranscriptExists: true, ResultFile: validFile})
	checkOutcome(t, name, o, agent.Outcome{Kind: agent.OutcomeValidResult, Result: validFile.Result})
}

// TestFollowerBackgroundDisabled checks that a run with background tasks
// disabled should close at its single result.
func TestFollowerBackgroundDisabled(t *testing.T) {
	r := replaySample(t, "background-tasks-disabled-subagent.jsonl")
	if got := r.closeLines(); !slices.Equal(got, []int{14}) {
		t.Errorf("ShouldClose at lines %v, want [14]", got)
	}
	for i, s := range r.sums {
		if s.BackgroundTasks != 0 {
			t.Errorf("line %d: background tasks %d", i, s.BackgroundTasks)
		}
	}
	if n := r.f.Summary().Results; n != 1 {
		t.Errorf("results = %d, want 1", n)
	}
}

// TestFollowerGapAfterLastResult checks which gaps mark the last turn as
// fallen in a gap and that a gap leaves the turn's end unknown.
func TestFollowerGapAfterLastResult(t *testing.T) {
	f := NewFollower()
	f.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, f, lineInit, echoLine(otherEchoUUID), lineAssistant, lineResult)
	if !f.ShouldClose() || f.Summary().LastTurnInGap {
		t.Fatal("a finished turn without a gap does not close")
	}
	f.Gap()
	s := f.Summary()
	if !s.LastTurnInGap || s.Results != 1 || s.LastResult == nil {
		t.Errorf("after a gap following the result: %+v", s)
	}
	if f.ShouldClose() {
		t.Error("ShouldClose true although the output after the result is in a gap")
	}
	feed(t, f, lineInit, lineAssistant, lineResult)
	if s := f.Summary(); s.LastTurnInGap || s.Results != 2 || !f.ShouldClose() {
		t.Errorf("after a result following the gap: LastTurnInGap %v Results %d ShouldClose %v", s.LastTurnInGap, s.Results, f.ShouldClose())
	}

	g := NewFollower()
	g.Gap()
	if s := g.Summary(); !s.LastTurnInGap || s.LastResult != nil {
		t.Errorf("a gap and no result: %+v", s)
	}

	h := NewFollower()
	h.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, h, lineInit, echoLine(otherEchoUUID))
	h.Gap()
	feed(t, h, lineAssistant, lineResult)
	if h.Summary().LastTurnInGap {
		t.Error("a gap before the last result marks the last turn")
	}
}

// TestFollowerExternalEvidence checks confirmations and turn ends taken from
// outside the stream.
func TestFollowerExternalEvidence(t *testing.T) {
	f := NewFollower()
	f.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, f, lineInit, echoLine(otherEchoUUID))
	f.Wrote(pendingMsg("u1", agent.PurposeUser, true))
	f.Gap()
	if !f.Confirm("u1") {
		t.Error("Confirm(u1) false for a pending message")
	}
	if f.Confirm("u1") || f.Confirm("first") || f.Confirm("nope") {
		t.Error("Confirm true for a message that is not pending")
	}
	if !f.CanWrite() {
		t.Error("CanWrite false after the uncertain write was confirmed")
	}
	if f.ShouldClose() {
		t.Error("ShouldClose true before the turn's end is shown")
	}
	f.EndTurn()
	if !f.ShouldClose() {
		t.Error("ShouldClose false after EndTurn with nothing pending")
	}
	if s := f.Summary(); !s.LastTurnInGap || s.Results != 0 || s.LastResult != nil || len(s.Pending) != 0 {
		t.Errorf("summary after EndTurn: %+v", s)
	}

	g := NewFollower()
	g.Wrote(pendingMsg("first", agent.PurposeFirstInput, false))
	feed(t, g, lineInit, echoLine(otherEchoUUID))
	g.Wrote(pendingMsg("u2", agent.PurposeUser, false))
	g.Gap()
	g.EndTurn()
	if g.ShouldClose() {
		t.Error("ShouldClose true with a written message pending")
	}
	g.Confirm("u2")
	if !g.ShouldClose() {
		t.Error("ShouldClose false once the pending message is confirmed")
	}
}

// TestFollowerModelAndResults checks the model, the result count, the last
// result's facts and the last turn's API error code in the summary.
func TestFollowerModelAndResults(t *testing.T) {
	for _, tc := range []struct {
		file    string
		model   string
		results int
	}{
		{"launch-model-default.jsonl", "claude-opus-5-5", 1},
		{"usage-background-subagent.jsonl", "claude-haiku-5-5", 2},
	} {
		s := replaySample(t, tc.file).f.Summary()
		if s.Model != tc.model || s.Results != tc.results {
			t.Errorf("%s: model %q results %d, want %q %d", tc.file, s.Model, s.Results, tc.model, tc.results)
		}
		lines := sampleLines(t, tc.file)
		var last resultFacts
		if err := json.Unmarshal(lines[len(lines)-1], &last); err != nil {
			t.Fatal(err)
		}
		want, err := ParseModelUsage(last.ModelUsage, last.CostUSD)
		if err != nil {
			t.Fatal(err)
		}
		r := s.LastResult
		if r == nil || r.Subtype != "success" || r.IsError || r.EmptyModelUsage || r.UsageProblem != "" || r.Usage == nil || !reflect.DeepEqual(*r.Usage, want) {
			t.Errorf("%s: last result %+v, want usage %+v", tc.file, r, want)
		}
		if s.APIError != "" {
			t.Errorf("%s: API error %q", tc.file, s.APIError)
		}
	}

	for file, code := range map[string]string{
		"error-authentication-failed.jsonl": "authentication_failed",
		"error-server-error-500.jsonl":      "server_error",
		"error-overloaded-529.jsonl":        "server_error",
		"error-rate-limit-no-reset.jsonl":   "rate_limit",
		"error-rate-limit-with-reset.jsonl": "rate_limit",
	} {
		s := replaySample(t, file).f.Summary()
		r := s.LastResult
		if s.APIError != code || r == nil || !r.IsError || r.TerminalReason != "api_error" || !r.EmptyModelUsage || r.Usage == nil {
			t.Errorf("%s: API error %q, last result %+v", file, s.APIError, r)
		}
	}

	f := NewFollower()
	feed(t, f, lineInit, apiErrorLine("rate_limit", `"toolu_1"`))
	if s := f.Summary(); s.APIError != "" {
		t.Errorf("a subagent's API error gave %q", s.APIError)
	}
	feed(t, f, apiErrorLine("server_error", "null"), lineResult)
	if s := f.Summary(); s.APIError != "server_error" {
		t.Errorf("API error after the turn ended = %q", s.APIError)
	}
	feed(t, f, lineInit)
	if s := f.Summary(); s.APIError != "" {
		t.Errorf("API error of a new turn = %q", s.APIError)
	}
	feed(t, f, `{"type":"result","subtype":"success","is_error":true,"modelUsage":null,"total_cost_usd":0}`)
	if r := f.Summary().LastResult; r.Usage != nil || r.UsageProblem == "" || r.EmptyModelUsage {
		t.Errorf("a result with null modelUsage: %+v", r)
	}
}

// TestFollowerMCPServers checks that the summary counts the init events and
// holds the MCP servers of the last one.
func TestFollowerMCPServers(t *testing.T) {
	f := NewFollower()
	if s := f.Summary(); s.Inits != 0 || len(s.MCPServers) != 0 {
		t.Errorf("before any output: inits %d, MCP servers %+v", s.Inits, s.MCPServers)
	}
	feed(t, f, initLine(serverFailed))
	s := f.Summary()
	if s.Inits != 1 || !slices.Equal(s.MCPServers, []MCPServer{{Name: "deepflow", Status: "failed"}}) {
		t.Fatalf("after a refused server's init: inits %d, MCP servers %+v", s.Inits, s.MCPServers)
	}
	s.MCPServers[0].Status = "connected"
	if got := f.Summary().MCPServers[0].Status; got != "failed" {
		t.Errorf("a change to a summary's MCP servers reached the follower: status %q", got)
	}
	feed(t, f, lineAssistant, lineResult, initLine(serverConnected))
	if s := f.Summary(); s.Inits != 2 || !slices.Equal(s.MCPServers, []MCPServer{{Name: "deepflow", Status: "connected"}}) {
		t.Errorf("after a second init: inits %d, MCP servers %+v", s.Inits, s.MCPServers)
	}

	if s := replaySample(t, "usage-background-subagent.jsonl").f.Summary(); s.Inits != 2 || len(s.MCPServers) != 0 {
		t.Errorf("usage-background-subagent: inits %d, MCP servers %+v; want 2 and none", s.Inits, s.MCPServers)
	}
}

// TestFollowerSyntheticEchoConfirmsNothing checks that an echo of a message
// Claude Code generated itself confirms no pending message but starts a turn,
// and that a later ordinary echo confirms it.
func TestFollowerSyntheticEchoConfirmsNothing(t *testing.T) {
	first := pendingMsg("first", agent.PurposeFirstInput, false)
	u1 := pendingMsg("u1", agent.PurposeUser, false)
	f := NewFollower()
	f.Wrote(first)
	feed(t, f, lineInit, echoLine(first.UUID), lineAssistant, lineResult)
	f.Wrote(u1)
	for _, tc := range []struct{ name, line string }{
		{"synthetic", `{"type":"user","message":{"role":"user","content":"hi"},"isReplay":true,"isSynthetic":true,"uuid":"` + otherEchoUUID + `"}`},
		{"peer", `{"type":"user","message":{"role":"user","content":"hi"},"isReplay":true,"uuid":"` + u1.UUID + `","origin":{"kind":"peer"}}`},
		{"hand-back", lineHandBackEcho},
	} {
		if st := feed(t, f, tc.line); len(st.Confirmed) != 0 {
			t.Errorf("%s echo confirmed %q", tc.name, st.Confirmed)
		}
		if s := f.Summary(); !slices.Equal(s.Pending, []Pending{u1}) || !s.turnRunning {
			t.Errorf("after the %s echo: pending %+v, turn running %v; want [u1] true", tc.name, s.Pending, s.turnRunning)
		}
		feed(t, f, lineResult)
	}
	if st := feed(t, f, echoLine(otherEchoUUID)); !slices.Equal(st.Confirmed, []agent.MessageID{"u1"}) {
		t.Errorf("ordinary echo confirmed %q, want u1", st.Confirmed)
	}
}

// TestFollowerFirstMCPServers checks that the summary keeps the MCP servers of
// the first init event apart from those of the last.
func TestFollowerFirstMCPServers(t *testing.T) {
	connected := []MCPServer{{Name: "deepflow", Status: "connected"}}
	failed := []MCPServer{{Name: "deepflow", Status: "failed"}}
	for _, tc := range []struct {
		name                string
		first, last         string
		wantFirst, wantLast []MCPServer
	}{
		{"connected then failed", serverConnected, serverFailed, connected, failed},
		{"failed then connected", serverFailed, serverConnected, failed, connected},
	} {
		f := NewFollower()
		if s := f.Summary(); s.FirstMCPServers != nil {
			t.Errorf("%s: before any init: first MCP servers %+v", tc.name, s.FirstMCPServers)
		}
		feed(t, f, initLine(tc.first), lineAssistant, lineResult, initLine(tc.last), lineAssistant, lineResult, initLine(tc.last))
		s := f.Summary()
		if !slices.Equal(s.FirstMCPServers, tc.wantFirst) || !slices.Equal(s.MCPServers, tc.wantLast) {
			t.Errorf("%s: first MCP servers %+v, last %+v", tc.name, s.FirstMCPServers, s.MCPServers)
		}
		s.FirstMCPServers[0].Status = "changed"
		if got := f.Summary().FirstMCPServers[0].Status; got != tc.wantFirst[0].Status {
			t.Errorf("%s: a change to a summary's first MCP servers reached the follower: status %q", tc.name, got)
		}
	}
}

// TestMCPStartFailure checks which first init events show deepflow's MCP
// server not connected and that the problem names the status or the absence.
func TestMCPStartFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		lines []string
		want  string
	}{
		{"no init", []string{lineEcho, lineAssistant}, ""},
		{"connected", []string{initLine(serverConnected)}, ""},
		{"connected among others", []string{initLine(`{"name":"other","status":"failed"}`, serverConnected)}, ""},
		{"failed", []string{initLine(serverFailed)}, `"deepflow" MCP server with status "failed"`},
		{"pending", []string{initLine(`{"name":"deepflow","status":"pending"}`)}, `"deepflow" MCP server with status "pending"`},
		{"needs-auth", []string{initLine(`{"name":"deepflow","status":"needs-auth"}`)}, `"deepflow" MCP server with status "needs-auth"`},
		{"another server only", []string{initLine(`{"name":"other","status":"connected"}`)}, `lists no "deepflow" MCP server`},
		{"empty list", []string{initLine()}, `lists no "deepflow" MCP server`},
		{"no list", []string{lineInitNoServers}, `lists no "deepflow" MCP server`},
		{"later failed", []string{initLine(serverConnected), lineAssistant, lineResult, initLine(serverFailed)}, ""},
		{"later connected", []string{initLine(serverFailed), lineAssistant, lineResult, initLine(serverConnected)}, `status "failed"`},
	} {
		got := MCPStartFailure(summaryOf(t, tc.lines...))
		if tc.want == "" && got != "" || tc.want != "" && (!strings.Contains(got, tc.want) || strings.Contains(got, "\n")) {
			t.Errorf("%s: problem %q, want one line containing %q", tc.name, got, tc.want)
		}
	}
}

// TestFollowerResetOnlyFromExhaustedWindow checks that the reset time comes
// only from windows neither allowed nor allowed_warning, the latest of them,
// in the last event reporting one.
func TestFollowerResetOnlyFromExhaustedWindow(t *testing.T) {
	for _, file := range []string{"launch-haiku.jsonl", "stdin-three-messages.jsonl", "usage-session-a-run1.jsonl"} {
		if at := replaySample(t, file).f.Summary().ResetAt; !at.IsZero() {
			t.Errorf("%s: reset at %v from allowed windows", file, at)
		}
	}

	const early, late = 1798793400, 1798812000
	f := NewFollower()
	check := func(what string, want int64) {
		t.Helper()
		if got := f.Summary().ResetAt; !got.Equal(time.Unix(want, 0)) {
			t.Errorf("%s: reset at %v, want %v", what, got, time.Unix(want, 0).UTC())
		}
	}
	feed(t, f, rateLimitLine(window("five_hour", "allowed", early), window("seven_day", "allowed_warning", late)))
	if at := f.Summary().ResetAt; !at.IsZero() {
		t.Errorf("rejected overall and overage statuses gave %v", at)
	}
	feed(t, f, rateLimitLine(window("five_hour", "rejected", early), window("seven_day", "allowed_warning", late)))
	check("one rejected window", early)
	feed(t, f, rateLimitLine(window("five_hour", "rejected", early), window("seven_day", "rejected", late)))
	check("two rejected windows", late)
	feed(t, f, rateLimitLine(window("five_hour", "allowed", early), window("seven_day", "allowed", late)))
	check("a later event with allowed windows", late)
	feed(t, f, rateLimitLine(window("five_hour", "rejected", early)))
	check("a later event with an earlier reset", early)
}

// TestFollowerUnconfirmedAtExit checks that a message queued when the process
// was killed mid-turn stays pending.
func TestFollowerUnconfirmedAtExit(t *testing.T) {
	for _, tc := range []struct{ file, uuid string }{
		{"sigkill-with-queued-message.jsonl", "5d1c1e00-7d0c-4b3a-8f51-1b2c3d4e5f60"},
		{"sigterm-with-queued-message.jsonl", "5d1c1e00-7d0c-4b3a-8f51-1b2c3d4e5f61"},
	} {
		s := replaySample(t, tc.file).f.Summary()
		want := []Pending{{ID: "m1", UUID: tc.uuid, Purpose: agent.PurposeUser}}
		if !slices.Equal(s.Pending, want) {
			t.Errorf("%s: pending %+v, want %+v", tc.file, s.Pending, want)
		}
		if s.Results != 0 || !s.turnRunning {
			t.Errorf("%s: results %d, turn running %v; want 0 true", tc.file, s.Results, s.turnRunning)
		}
	}
}

// TestFollowerReplaysSamples checks every sample: no line error, one
// confirmation per echo, the sample's result count, the messages left pending,
// standard input to close only at a final result, and that an undecodable line
// changes nothing.
func TestFollowerReplaysSamples(t *testing.T) {
	leftPending := map[string][]agent.MessageID{
		"sigkill-with-queued-message.jsonl": {"m1"},
		"sigterm-with-queued-message.jsonl": {"m1"},
	}
	for _, file := range sampleFiles(t) {
		t.Run(file, func(t *testing.T) {
			r := replaySample(t, file)
			results := 0
			confirmed := map[agent.MessageID]bool{}
			for i, line := range sampleLines(t, file) {
				var head struct {
					Type     string `json:"type"`
					IsReplay bool   `json:"isReplay"`
				}
				if err := json.Unmarshal(line, &head); err != nil {
					t.Fatal(err)
				}
				st := r.steps[i]
				if echo := head.Type == "user" && head.IsReplay; echo != (len(st.Confirmed) == 1) || len(st.Confirmed) > 1 {
					t.Errorf("line %d (echo %v) confirmed %q", i, echo, st.Confirmed)
				}
				for _, id := range st.Confirmed {
					if confirmed[id] {
						t.Errorf("line %d confirmed %s again", i, id)
					}
					confirmed[id] = true
				}
				if ended := head.Type == "result"; ended != st.TurnEnded {
					t.Errorf("line %d (type %s) TurnEnded %v", i, head.Type, st.TurnEnded)
				}
				if head.Type == "result" {
					results++
				}
			}
			s := r.f.Summary()
			if s.Results != results {
				t.Errorf("results %d, sample has %d", s.Results, results)
			}
			var pending []agent.MessageID
			for _, p := range s.Pending {
				pending = append(pending, p.ID)
			}
			if !slices.Equal(pending, leftPending[file]) {
				t.Errorf("pending at the end %q, want %q", pending, leftPending[file])
			}
			var wantClose []int
			if results > 0 {
				wantClose = []int{len(r.steps) - 1}
			}
			if got := r.closeLines(); !slices.Equal(got, wantClose) {
				t.Errorf("ShouldClose at lines %v, want %v", got, wantClose)
			}

			canWrite, shouldClose := r.f.CanWrite(), r.f.ShouldClose()
			if _, err := r.f.Line([]byte(`{"type":`)); err == nil {
				t.Error("an undecodable line gave no error")
			}
			if !reflect.DeepEqual(r.f.Summary(), s) || r.f.CanWrite() != canWrite || r.f.ShouldClose() != shouldClose {
				t.Error("an undecodable line changed the follower")
			}
		})
	}
}
