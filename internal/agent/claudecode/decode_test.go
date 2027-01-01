package claudecode

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
)

var kindNames = map[eventKind]string{
	eventOther:            "other",
	eventInit:             "system/init",
	eventBackgroundTasks:  "system/background_tasks_changed",
	eventTaskStarted:      "system/task_started",
	eventTaskNotification: "system/task_notification",
	eventEcho:             "user echo",
	eventAssistant:        "assistant",
	eventResult:           "result",
	eventRateLimit:        "rate_limit_event",
	eventControlResponse:  "control_response",
	eventStream:           "stream_event",
}

const lineInitNoServers = `{"type":"system","subtype":"init","model":"claude-haiku-5-5"}`

func mustDecode(t *testing.T, line string) event {
	t.Helper()
	ev, err := decodeEvent([]byte(line))
	if err != nil {
		t.Fatalf("decodeEvent(%s): %v", line, err)
	}
	return ev
}

// TestDecodeAllSamples checks that every sample line decodes and that the
// kinds and facts found over all samples match the counts taken from them.
func TestDecodeAllSamples(t *testing.T) {
	wantKinds := map[string]int{
		"other":                           170,
		"system/init":                     67,
		"system/background_tasks_changed": 2,
		"system/task_started":             26,
		"system/task_notification":        23,
		"user echo":                       74,
		"assistant":                       172,
		"result":                          59,
		"rate_limit_event":                69,
		"control_response":                3,
		"stream_event":                    187,
	}
	wantFacts := map[string]int{
		"backgrounded task starts":      1,
		"background tasks listed":       1,
		"assistant tool uses":           53,
		"main-session tool uses":        46,
		"subagent assistant events":     11,
		"synthetic API error messages":  5,
		"error results":                 8,
		"rate limit windows":            138,
		"subagent stream events":        0,
		"text deltas":                   65,
		"tool_use block starts":         3,
		"echoes without a uuid":         0,
		"inits without a model":         0,
		"results without a subtype":     0,
		"tool uses without name or id":  0,
		"tool uses without input":       0,
		"control responses without ids": 0,
	}
	gotKinds := map[string]int{}
	gotFacts := map[string]int{}
	for k := range wantFacts {
		gotFacts[k] = 0
	}
	for _, f := range sampleFiles(t) {
		for i, line := range sampleLines(t, f) {
			ev, err := decodeEvent(line)
			if err != nil {
				t.Errorf("%s line %d: %v", f, i, err)
				continue
			}
			gotKinds[kindNames[ev.Kind]]++
			countFacts(gotFacts, ev)
		}
	}
	if !maps.Equal(gotKinds, wantKinds) {
		t.Errorf("kinds = %v, want %v", gotKinds, wantKinds)
	}
	if !maps.Equal(gotFacts, wantFacts) {
		t.Errorf("facts = %v, want %v", gotFacts, wantFacts)
	}
}

func countFacts(n map[string]int, ev event) {
	switch ev.Kind {
	case eventInit:
		if ev.Model == "" {
			n["inits without a model"]++
		}
	case eventBackgroundTasks:
		n["background tasks listed"] += ev.BackgroundTasks
	case eventTaskStarted:
		if ev.Backgrounded {
			n["backgrounded task starts"]++
		}
	case eventEcho:
		if ev.UUID == "" {
			n["echoes without a uuid"]++
		}
	case eventAssistant:
		n["assistant tool uses"] += len(ev.ToolUses)
		if ev.ParentToolUseID == "" {
			n["main-session tool uses"] += len(ev.ToolUses)
		} else {
			n["subagent assistant events"]++
		}
		if ev.APIErrorMessage {
			n["synthetic API error messages"]++
		}
		for _, u := range ev.ToolUses {
			if u.Name == "" || u.ID == "" {
				n["tool uses without name or id"]++
			}
			if len(u.Input) == 0 {
				n["tool uses without input"]++
			}
		}
	case eventResult:
		if ev.Result.IsError {
			n["error results"]++
		}
		if ev.Result.Subtype == "" {
			n["results without a subtype"]++
		}
	case eventRateLimit:
		n["rate limit windows"] += len(ev.RateLimit.Windows)
	case eventControlResponse:
		if ev.Control.RequestID == "" || ev.Control.Subtype == "" {
			n["control responses without ids"]++
		}
	case eventStream:
		if ev.ParentToolUseID != "" {
			n["subagent stream events"]++
		}
		if ev.Stream.Event == "content_block_delta" && ev.Stream.DeltaType == "text_delta" {
			n["text deltas"]++
		}
		if ev.Stream.Event == "content_block_start" && ev.Stream.BlockType == "tool_use" && ev.Stream.ToolName != "" && ev.Stream.ToolID != "" {
			n["tool_use block starts"]++
		}
	}
}

// TestDecodeRejectsNonJSON checks that a line that is not a JSON object with
// a string type is an error, and so is a read member of another JSON type.
func TestDecodeRejectsNonJSON(t *testing.T) {
	noType := []string{
		"",
		"this is not json",
		`{"type":"user","message":{"role":"user","content":"Also appe`,
		"[]",
		`"user"`,
		"null",
		"42",
		`{"foo":1}`,
		`{"type":5}`,
		`{"type":null}`,
		`{"type":"result"} {"type":"result"}`,
	}
	for _, line := range noType {
		ev, err := decodeEvent([]byte(line))
		if !errors.Is(err, errNoType) {
			t.Errorf("decodeEvent(%q) = %+v, %v; want errNoType", line, ev, err)
		}
	}
	wrongMember := []string{
		`{"type":"result","is_error":"yes"}`,
		`{"type":"result","errors":[1]}`,
		`{"type":"system","subtype":7}`,
		`{"type":"system","subtype":"init","model":["m"]}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":3}`,
		`{"type":"user","isReplay":"true"}`,
		`{"type":"assistant","message":{"content":"text"}}`,
		`{"type":"rate_limit_event","rate_limit_info":{"resetsAt":"soon"}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":1}}}`,
	}
	for _, line := range wrongMember {
		if ev, err := decodeEvent([]byte(line)); err == nil {
			t.Errorf("decodeEvent(%q) = %+v, want an error", line, ev)
		}
	}
}

// TestDecodeIgnoresUnknownType checks that unknown types, unknown system
// subtypes and unknown members are ignored.
func TestDecodeIgnoresUnknownType(t *testing.T) {
	other := []string{
		`{"type":"command_lifecycle","command_uuid":"x","state":"queued"}`,
		`{"type":"future_event","subtype":5,"parent_tool_use_id":7,"is_error":"no"}`,
		`{"type":"system","subtype":"api_retry","error":{"status":529},"model":1}`,
		`{"type":"system"}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result"}]},"parent_tool_use_id":null}`,
	}
	for _, line := range other {
		if ev := mustDecode(t, line); ev.Kind != eventOther {
			t.Errorf("decodeEvent(%s) kind = %s, want other", line, kindNames[ev.Kind])
		}
	}

	ev := mustDecode(t, `{"type":"system","subtype":"init","model":"claude-haiku-5-5","new_member":{"deep":[true]}}`)
	if ev.Kind != eventInit || ev.Model != "claude-haiku-5-5" {
		t.Errorf("init with an unknown member = %+v", ev)
	}
	ev = mustDecode(t, `{"type":"user","isReplay":true,"uuid":"`+testUUID+`","extra":[1,2]}`)
	if ev.Kind != eventEcho || ev.UUID != testUUID {
		t.Errorf("echo with an unknown member = %+v", ev)
	}
}

// TestDecodeInitMCPServers checks the MCP servers of init events: every
// sample's init lists none, a constructed init gives each server's name and
// status in its order, and a mcp_servers member of another shape is an error.
func TestDecodeInitMCPServers(t *testing.T) {
	inits := 0
	for _, f := range sampleFiles(t) {
		for i, line := range sampleLines(t, f) {
			ev := mustDecode(t, string(line))
			if ev.Kind != eventInit {
				continue
			}
			inits++
			var raw struct {
				MCPServers json.RawMessage `json:"mcp_servers"`
			}
			if err := json.Unmarshal(line, &raw); err != nil || string(raw.MCPServers) != "[]" {
				t.Errorf("%s line %d: mcp_servers %s (%v), want []", f, i, raw.MCPServers, err)
			}
			if len(ev.MCPServers) != 0 {
				t.Errorf("%s line %d: MCP servers %+v, want none", f, i, ev.MCPServers)
			}
		}
	}
	if inits != 67 {
		t.Errorf("%d init events in the samples, want 67", inits)
	}

	for _, tc := range []struct {
		line string
		want []MCPServer
	}{
		{initLine(serverFailed), []MCPServer{{Name: "deepflow", Status: "failed"}}},
		{initLine(serverConnected), []MCPServer{{Name: "deepflow", Status: "connected"}}},
		{
			initLine(serverFailed, `{"name":"other","status":"pending","extra":[1]}`),
			[]MCPServer{{Name: "deepflow", Status: "failed"}, {Name: "other", Status: "pending"}},
		},
		{lineInitNoServers, nil},
	} {
		if ev := mustDecode(t, tc.line); ev.Kind != eventInit || !slices.Equal(ev.MCPServers, tc.want) {
			t.Errorf("decodeEvent(%s) MCP servers %+v, want %+v", tc.line, ev.MCPServers, tc.want)
		}
	}

	for _, line := range []string{
		`{"type":"system","subtype":"init","model":"m","mcp_servers":{"deepflow":"failed"}}`,
		`{"type":"system","subtype":"init","model":"m","mcp_servers":[{"name":"deepflow","status":1}]}`,
	} {
		if ev, err := decodeEvent([]byte(line)); err == nil {
			t.Errorf("decodeEvent(%s) = %+v, want an error", line, ev)
		}
	}
}

// TestDecodeSyntheticEcho checks that an echo with isSynthetic true or origin
// kind peer is marked synthetic, that no sample's echo is, and that the two
// members are read only on echoes.
func TestDecodeSyntheticEcho(t *testing.T) {
	const echo = `{"type":"user","isReplay":true,"uuid":"` + testUUID + `"`
	for _, tc := range []struct {
		line      string
		synthetic bool
	}{
		{lineHandBackEcho, true},
		{echo + `,"isSynthetic":true}`, true},
		{echo + `,"origin":{"kind":"peer"}}`, true},
		{echo + `,"isSynthetic":false,"origin":{"kind":"task-notification"}}`, false},
		{echo + `,"origin":null}`, false},
		{echoLine(testUUID), false},
	} {
		if ev := mustDecode(t, tc.line); ev.Kind != eventEcho || ev.UUID == "" || ev.Synthetic != tc.synthetic {
			t.Errorf("decodeEvent(%s) = kind %s, uuid %q, synthetic %v; want an echo with synthetic %v",
				tc.line, kindNames[ev.Kind], ev.UUID, ev.Synthetic, tc.synthetic)
		}
	}
	if ev := mustDecode(t, `{"type":"user","isSynthetic":"yes","origin":"cli"}`); ev.Kind != eventOther || ev.Synthetic {
		t.Errorf("a user event that is no echo = %+v", ev)
	}
	for _, line := range []string{echo + `,"isSynthetic":"yes"}`, echo + `,"origin":{"kind":7}}`} {
		if ev, err := decodeEvent([]byte(line)); err == nil {
			t.Errorf("decodeEvent(%s) = %+v, want an error", line, ev)
		}
	}

	echoes := 0
	for _, f := range sampleFiles(t) {
		for i, line := range sampleLines(t, f) {
			if ev := mustDecode(t, string(line)); ev.Kind == eventEcho {
				echoes++
				if ev.Synthetic {
					t.Errorf("%s line %d: echo decoded as synthetic", f, i)
				}
			}
		}
	}
	if echoes != 74 {
		t.Errorf("%d echoes in the samples, want 74", echoes)
	}
}

// TestDecodeAPIError checks the error code of the synthetic message and the
// result's status in each API error sample.
func TestDecodeAPIError(t *testing.T) {
	want := map[string]struct {
		code   string
		status int
	}{
		"error-authentication-failed.jsonl": {"authentication_failed", 401},
		"error-server-error-500.jsonl":      {"server_error", 500},
		"error-overloaded-529.jsonl":        {"server_error", 529},
		"error-rate-limit-no-reset.jsonl":   {"rate_limit", 429},
		"error-rate-limit-with-reset.jsonl": {"rate_limit", 429},
	}
	for _, f := range slices.Sorted(maps.Keys(want)) {
		w := want[f]
		var codes []string
		var results []resultFacts
		for _, line := range sampleLines(t, f) {
			ev, err := decodeEvent(line)
			if err != nil {
				t.Fatalf("%s: %v", f, err)
			}
			switch {
			case ev.Kind == eventAssistant && ev.APIErrorMessage:
				codes = append(codes, ev.APIError)
			case ev.Kind == eventResult:
				results = append(results, ev.Result)
			}
		}
		if !slices.Equal(codes, []string{w.code}) {
			t.Errorf("%s: synthetic message codes %q, want [%s]", f, codes, w.code)
		}
		if len(results) != 1 {
			t.Fatalf("%s: %d results, want 1", f, len(results))
		}
		r := results[0]
		if !r.IsError || r.TerminalReason != "api_error" || r.APIErrorStatus != w.status {
			t.Errorf("%s: result is_error %v, terminal_reason %q, api_error_status %d; want true, api_error, %d",
				f, r.IsError, r.TerminalReason, r.APIErrorStatus, w.status)
		}
	}
}

// TestDecodeRateLimitWindows checks the status and reset time of a sample
// event's windows, that overageStatus is no window, and the event without
// windows or reset times.
func TestDecodeRateLimitWindows(t *testing.T) {
	lines := sampleLines(t, "interrupt-during-bash.jsonl")
	ev := mustDecode(t, string(lines[3]))
	want := rateLimitFacts{
		Status:  "allowed_warning",
		Type:    "seven_day",
		ResetAt: time.Unix(1798812000, 0).UTC(),
		Windows: []rateLimitWindow{
			{"five_hour", "allowed", time.Unix(1798793400, 0).UTC()},
			{"seven_day", "allowed_warning", time.Unix(1798812000, 0).UTC()},
		},
	}
	if ev.Kind != eventRateLimit || !equalRateLimit(ev.RateLimit, want) {
		t.Errorf("rate limit = %+v, want %+v", ev.RateLimit, want)
	}

	ev = mustDecode(t, `{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","overageStatus":"rejected",`+
		`"unifiedWindows":{"seven_day":{"status":"rejected","resetsAt":1798999200},"five_hour":{"status":"allowed"}}}}`)
	want = rateLimitFacts{
		Status: "rejected",
		Windows: []rateLimitWindow{
			{"five_hour", "allowed", time.Time{}},
			{"seven_day", "rejected", time.Unix(1798999200, 0).UTC()},
		},
	}
	if !equalRateLimit(ev.RateLimit, want) {
		t.Errorf("constructed rate limit = %+v, want %+v", ev.RateLimit, want)
	}

	ev = mustDecode(t, `{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","overageStatus":"rejected"}}`)
	if len(ev.RateLimit.Windows) != 0 || !ev.RateLimit.ResetAt.IsZero() {
		t.Errorf("event without windows = %+v", ev.RateLimit)
	}
}

func equalRateLimit(a, b rateLimitFacts) bool {
	return a.Status == b.Status && a.Type == b.Type && a.ResetAt.Equal(b.ResetAt) &&
		slices.EqualFunc(a.Windows, b.Windows, func(x, y rateLimitWindow) bool {
			return x.Name == y.Name && x.Status == y.Status && x.ResetAt.Equal(y.ResetAt)
		})
}
