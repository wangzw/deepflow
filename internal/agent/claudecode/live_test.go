package claudecode

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
)

func liveItemsOf(t *testing.T, file string) []agent.LiveItem {
	t.Helper()
	var all []agent.LiveItem
	for i, line := range sampleLines(t, file) {
		items, err := LiveItems(line)
		if err != nil {
			t.Fatalf("%s line %d: %v", file, i, err)
		}
		all = append(all, items...)
	}
	return all
}

// mainAssistantBlocks returns the text and the tool-use blocks of the
// main-session assistant events of a sample.
func mainAssistantBlocks(t *testing.T, file string) (text string, tools []toolUse) {
	t.Helper()
	for _, line := range sampleLines(t, file) {
		if !bytes.Contains(line, []byte(`"type":"assistant"`)) {
			continue
		}
		var w struct {
			Type            string  `json:"type"`
			ParentToolUseID *string `json:"parent_tool_use_id"`
			Message         struct {
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
					toolUse
				} `json:"content"`
			} `json:"message"`
		}
		if err := json.Unmarshal(line, &w); err != nil {
			t.Fatal(err)
		}
		if w.Type != "assistant" || w.ParentToolUseID != nil {
			continue
		}
		for _, b := range w.Message.Content {
			switch b.Type {
			case "text":
				text += b.Text
			case "tool_use":
				tools = append(tools, b.toolUse)
			}
		}
	}
	return text, tools
}

func TestLiveItemsPartialMain(t *testing.T) {
	items := liveItemsOf(t, "partial-messages-main.jsonl")
	wantText, wantTools := mainAssistantBlocks(t, "partial-messages-main.jsonl")
	if len(wantTools) != 1 || wantTools[0].Name != "Bash" {
		t.Fatalf("sample tool calls = %+v, want one Bash call", wantTools)
	}

	var text strings.Builder
	var calls []agent.LiveItem
	for _, it := range items {
		switch it.Kind {
		case agent.LiveText:
			if !utf8.ValidString(it.Text) || it.Text == "" {
				t.Errorf("text fragment %q is empty or not whole characters", it.Text)
			}
			text.WriteString(it.Text)
		case agent.LiveToolCall:
			calls = append(calls, it)
		default:
			t.Errorf("unexpected kind %q", it.Kind)
		}
	}
	if text.String() != wantText {
		t.Errorf("text = %q, want %q", text.String(), wantText)
	}
	if !strings.Contains(text.String(), "😀") || !strings.Contains(text.String(), "𠮷") {
		t.Errorf("multi-byte characters lost in %q", text.String())
	}
	if len(calls) != 1 {
		t.Fatalf("got %d tool calls, want 1", len(calls))
	}
	if calls[0].Tool != "Bash" || calls[0].Server != "" {
		t.Errorf("call = %q on server %q, want Bash on none", calls[0].Tool, calls[0].Server)
	}
	if string(calls[0].Input) != string(wantTools[0].Input) || !json.Valid(calls[0].Input) {
		t.Errorf("input = %s, want %s", calls[0].Input, wantTools[0].Input)
	}
}

func TestLiveItemsSkipSubagent(t *testing.T) {
	for _, file := range []string{"partial-messages-subagent.jsonl", "partial-messages-subagent-forward.jsonl"} {
		t.Run(file, func(t *testing.T) {
			sub := 0
			for i, line := range sampleLines(t, file) {
				ev, err := decodeEvent(line)
				if err != nil {
					t.Fatal(err)
				}
				items, err := LiveItems(line)
				if err != nil {
					t.Fatalf("line %d: %v", i, err)
				}
				if ev.ParentToolUseID != "" {
					sub++
					if len(items) != 0 {
						t.Errorf("line %d of a subagent gave %v", i, items)
					}
				}
			}
			if sub == 0 {
				t.Fatal("sample has no subagent event")
			}
			wantText, wantTools := mainAssistantBlocks(t, file)
			var text strings.Builder
			calls := 0
			for _, it := range liveItemsOf(t, file) {
				text.WriteString(it.Text)
				if it.Kind == agent.LiveToolCall {
					calls++
				}
			}
			if text.String() != wantText || calls != len(wantTools) {
				t.Errorf("main items: text %q, %d calls; want %q, %d calls", text.String(), calls, wantText, len(wantTools))
			}
		})
	}
}

func TestLiveItemsIgnoreOtherLines(t *testing.T) {
	for _, line := range []string{
		`{"type":"system","subtype":"init","model":"m"}`,
		`{"type":"result","subtype":"success","is_error":false}`,
		`{"type":"something_new","x":1}`,
		`{"type":"stream_event","parent_tool_use_id":null,"event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hm"}}}`,
		`{"type":"stream_event","parent_tool_use_id":null,"event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"a\""}}}`,
		`{"type":"stream_event","parent_tool_use_id":null,"event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t","name":"Bash"}}}`,
		`{"type":"assistant","parent_tool_use_id":null,"message":{"content":[{"type":"text","text":"whole"},{"type":"thinking","thinking":"x"}]}}`,
		`{"type":"user","isReplay":true,"uuid":"u"}`,
	} {
		items, err := LiveItems([]byte(line))
		if err != nil || len(items) != 0 {
			t.Errorf("%s: items %v, err %v; want none", line, items, err)
		}
	}
	for _, line := range []string{``, `not json`, `[]`, `{"no":"type"}`, `{"type":"assistant","message":5}`} {
		if _, err := LiveItems([]byte(line)); err == nil {
			t.Errorf("%q: want an error", line)
		}
	}
}

func TestLiveItemsMCPServer(t *testing.T) {
	line := `{"type":"assistant","parent_tool_use_id":null,"message":{"content":[` +
		`{"type":"tool_use","id":"a","name":"mcp__deepflow__submit_result","input":{"k":1}},` +
		`{"type":"tool_use","id":"b","name":"Read","input":{}},` +
		`{"type":"tool_use","id":"c","name":"mcp__broken","input":{}}]}}`
	items, err := LiveItems([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	want := []agent.LiveItem{
		{Kind: agent.LiveToolCall, Server: "deepflow", Tool: "submit_result", Input: json.RawMessage(`{"k":1}`)},
		{Kind: agent.LiveToolCall, Tool: "Read", Input: json.RawMessage(`{}`)},
		{Kind: agent.LiveToolCall, Tool: "mcp__broken", Input: json.RawMessage(`{}`)},
	}
	if !reflect.DeepEqual(items, want) {
		t.Errorf("items = %+v, want %+v", items, want)
	}
}

func TestLiveItemsStable(t *testing.T) {
	for _, file := range []string{"partial-messages-main.jsonl", "partial-messages-subagent.jsonl"} {
		first, second := liveItemsOf(t, file), liveItemsOf(t, file)
		if len(first) == 0 || !reflect.DeepEqual(first, second) {
			t.Errorf("%s: two passes differ or are empty (%d items)", file, len(first))
		}
	}
}
