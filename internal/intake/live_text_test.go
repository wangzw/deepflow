package intake

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf16"
)

func liveTextOf(t *testing.T, items ...LiveItem) string {
	t.Helper()
	var lt liveText
	for i, item := range items {
		if !lt.add(item) {
			t.Fatalf("add(items[%d]) = false, want true", i)
		}
	}
	s, ok := lt.rest(0)
	if !ok {
		t.Fatal("rest(0) reports no boundary")
	}
	return s
}

func liveTool(server, tool, input string) LiveItem {
	return LiveItem{Kind: LiveItemToolCall, Server: server, Tool: tool, Input: json.RawMessage(input)}
}

func liveFragment(text string) LiveItem {
	return LiveItem{Kind: LiveItemText, Text: text}
}

func utf16Len(s string) int {
	return len(utf16.Encode([]rune(s)))
}

// TestLiveReplyToolCallLine checks how each kind of tool call is written as a
// line of the live text.
func TestLiveReplyToolCallLine(t *testing.T) {
	long := strings.Repeat("汉", 100)
	cut := long[:len("汉")*80]
	longInput := `{"kind":"ledger.items","id":"` + long + `"}`
	exactInput := `{"kind":"ledger.items","id":"` + cut + `"}`
	cases := []struct {
		name   string
		items  []LiveItem
		want   string
		absent string
	}{
		{"query_get with kind and id", []LiveItem{liveTool(mcpServer, "query_get", `{"kind":"ledger.items","id":"12","field":"body"}`)}, "→ query_get ledger.items 12\n", "body"},
		{"query_get with a numeric id", []LiveItem{liveTool(mcpServer, "query_get", `{"kind":"ledger.items","id":12}`)}, "→ query_get ledger.items 12\n", ""},
		{"query_list", []LiveItem{liveTool(mcpServer, "query_list", `{"kind":"ledger.items","filter":{"status":"open"}}`)}, "→ query_list ledger.items\n", "open"},
		{"query_output of a run", []LiveItem{liveTool(mcpServer, "query_output", `{"run":"run-7","stream":"stderr"}`)}, "→ query_output run run-7\n", "stderr"},
		{"query_output of a command", []LiveItem{liveTool(mcpServer, "query_output", `{"command":"cmd-9","from":40}`)}, "→ query_output command cmd-9\n", "40"},
		{"query_output of the log", []LiveItem{liveTool(mcpServer, "query_output", `{"log":true,"from":3}`)}, "→ query_output log\n", ""},
		{"query_overview with a project", []LiveItem{liveTool(mcpServer, "query_overview", `{"project":"deepflow"}`)}, "→ query_overview deepflow\n", ""},
		{"query_overview without a project", []LiveItem{liveTool(mcpServer, "query_overview", `{}`)}, "→ query_overview\n", ""},
		{"query_overview with an empty project", []LiveItem{liveTool(mcpServer, "query_overview", `{"project":""}`)}, "→ query_overview\n", ""},
		{"session_tell", []LiveItem{liveTool(mcpServer, "session_tell", `{"key":"k-1","session":"sess-3","text":"private words 4711"}`)}, "→ session_tell sess-3\n", "4711"},
		{"control tool shows the ID only", []LiveItem{liveTool(mcpServer, "control_pause_item", `{"item":"12","reason":"hold 4712"}`)}, "→ control_pause_item\n", "4712"},
		{"other intake tool shows the ID only", []LiveItem{liveTool(mcpServer, "query_kinds", `{"kind":"ledger.items"}`)}, "→ query_kinds\n", "ledger"},
		{"built-in tool shows the name only", []LiveItem{liveTool("", "Bash", `{"command":"cat secret-file-4713"}`)}, "→ Bash\n", "4713"},
		{"tool of another server shows the name only", []LiveItem{liveTool("other", "query_get", `{"kind":"ledger.items","id":"id-4714"}`)}, "→ query_get\n", "4714"},
		{"malformed input shows the name only", []LiveItem{liveTool(mcpServer, "query_get", `{"kind":"ledger.items","id":`)}, "→ query_get\n", "ledger"},
		{"value with a newline", []LiveItem{liveTool(mcpServer, "query_get", `{"kind":"ledger.items","id":"a\nb\tc"}`)}, "→ query_get ledger.items a b c\n", ""},
		{"value over 80 characters", []LiveItem{liveTool(mcpServer, "query_get", longInput)}, "→ query_get ledger.items " + cut + "…\n", ""},
		{"value of exactly 80 characters", []LiveItem{liveTool(mcpServer, "query_get", exactInput)}, "→ query_get ledger.items " + cut + "\n", ""},
		{"first item has no leading newline", []LiveItem{liveTool("", "Read", `{}`)}, "→ Read\n", ""},
		{"after text without a newline", []LiveItem{liveFragment("checking"), liveTool("", "Read", `{}`)}, "checking\n→ Read\n", ""},
		{"after text ending in a newline", []LiveItem{liveFragment("checking\n"), liveTool("", "Read", `{}`)}, "checking\n→ Read\n", ""},
		{"two tool calls", []LiveItem{liveTool("", "Read", `{}`), liveTool("", "Bash", `{}`), liveFragment("done")}, "→ Read\n→ Bash\ndone", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := liveTextOf(t, c.items...)
			if got != c.want {
				t.Errorf("text = %q, want %q", got, c.want)
			}
			if c.absent != "" && strings.Contains(got, c.absent) {
				t.Errorf("text %q contains %q", got, c.absent)
			}
		})
	}
}

// TestLiveReplyUTF16Offsets checks that lengths and positions count UTF-16
// code units over fragments carrying characters outside the BMP, and that
// invalid UTF-8 is stored so that JSON keeps the text unchanged.
func TestLiveReplyUTF16Offsets(t *testing.T) {
	fragments := []string{"这", "是一句包", "含 😀 和 ", "𠮷 的简", "短中文：", "今", "天的测", "试字", "符是", " 😀，", "还有一", "个生", "僻字 𠮷。"}
	var lt liveText
	full := ""
	bounds := []int{0}
	for _, f := range fragments {
		if !lt.add(liveFragment(f)) {
			t.Fatalf("add(%q) = false, want true", f)
		}
		full += f
		if got, want := lt.length(), utf16Len(full); got != want {
			t.Fatalf("after %q length = %d, want %d", f, got, want)
		}
		bounds = append(bounds, lt.length())
	}
	units := utf16.Encode([]rune(full))
	for _, b := range bounds {
		got, ok := lt.rest(b)
		want := string(utf16.Decode(units[b:]))
		if !ok || got != want {
			t.Errorf("rest(%d) = %q, %v; want %q, true", b, got, ok, want)
		}
	}

	var bad liveText
	bad.add(liveFragment("a\xffb"))
	got, _ := bad.rest(0)
	if got != "a\uFFFDb" || bad.length() != 3 {
		t.Fatalf("stored %q with length %d, want %q with length 3", got, bad.length(), "a\uFFFDb")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var decoded string
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded != got {
		t.Errorf("JSON round trip gives %q, want %q", decoded, got)
	}
}

// TestLiveTextSliceFromPosition checks which positions are boundaries the
// text can be served from, and that an empty fragment does not grow it.
func TestLiveTextSliceFromPosition(t *testing.T) {
	var lt liveText
	lt.add(liveFragment("ab😀c"))
	cases := []struct {
		name string
		pos  int
		want string
		ok   bool
	}{
		{"start", 0, "ab😀c", true},
		{"middle boundary", 2, "😀c", true},
		{"after the pair", 4, "c", true},
		{"end", 5, "", true},
		{"beyond the end", 6, "", false},
		{"inside the surrogate pair", 3, "", false},
		{"negative", -1, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := lt.rest(c.pos)
			if got != c.want || ok != c.ok {
				t.Errorf("rest(%d) = %q, %v; want %q, %v", c.pos, got, ok, c.want, c.ok)
			}
		})
	}
	t.Run("empty fragment", func(t *testing.T) {
		if lt.add(liveFragment("")) {
			t.Error("add of an empty fragment reports growth")
		}
		if lt.length() != 5 {
			t.Errorf("length = %d, want 5", lt.length())
		}
	})
}
