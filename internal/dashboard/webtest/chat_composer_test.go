//go:build browser

package webtest

import (
	"encoding/json"
	"os"
	"testing"
)

// sayResult is the result of api.say for the HTTP fixture file: the body of a
// 2xx one, the problem of any other.
func sayResult(t *testing.T, file string) json.RawMessage {
	t.Helper()
	data, err := os.ReadFile("../testdata/http/" + file)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Response json.RawMessage `json:"response"`
	}
	if err = json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	var problem struct {
		Status int `json:"status"`
	}
	result := map[string]any{"ok": true, "status": 200, "body": fixture.Response}
	if json.Unmarshal(fixture.Response, &problem) == nil && problem.Status >= 400 {
		result = map[string]any{"ok": false, "status": problem.Status, "problem": fixture.Response}
	}
	out, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

const (
	sayOK       = "dashboard_conversation_say.200.json"
	sayDiscard  = "dashboard_conversation_say.409-conversation-discarded.json"
	sayNotFound = "dashboard_conversation_say.404-conversation-not-found.json"
	sayInvalid  = "dashboard_conversation_say.422-invalid-request.json"
)

// sayCall is one api.say call: the conversation and the body.
type sayCall struct {
	conversation string
	key, text    string
}

func sayCalls(t *testing.T, p *Page) []sayCall {
	t.Helper()
	var calls []sayCall
	for _, args := range callsNamed(p, "api.say") {
		var c sayCall
		var body struct{ Key, Text string }
		if len(args) != 2 || json.Unmarshal(args[0], &c.conversation) != nil || json.Unmarshal(args[1], &body) != nil {
			t.Fatalf("api.say arguments = %q, want a conversation and a body", args)
		}
		c.key, c.text = body.Key, body.Text
		calls = append(calls, c)
	}
	return calls
}

// stubKeys replaces crypto.randomUUID in the page with a counter that makes
// the keys k-1, k-2 and so on, and returns nothing; keysMade reads the count.
func stubKeys(p *Page) {
	p.t.Helper()
	p.eval(`(() => {
  let made = 0;
  crypto.randomUUID = () => "k-" + ++made;
  globalThis.__keysMade = () => made;
})()`, nil)
}

func keysMade(p *Page) int {
	p.t.Helper()
	var n int
	p.eval(`globalThis.__keysMade()`, &n)
	return n
}

// sendWords types text into the input and presses Enter.
func sendWords(p *Page, text string) {
	p.t.Helper()
	typeInto(p, composerInput, text)
	pressEnter(p, false)
}

// lastLocal returns the JSON of the last local.set of key, or "" when none.
func lastLocal(p *Page, key string) string {
	p.t.Helper()
	last := ""
	for _, c := range callsNamed(p, "local.set") {
		var k string
		if len(c) == 2 && json.Unmarshal(c[0], &k) == nil && k == key {
			last = string(c[1])
		}
	}
	return last
}

// TestBrowserChatComposerKeys checks the input's key rules and the draft.
func TestBrowserChatComposerKeys(t *testing.T) {
	t.Run("enter sends", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetAPI("say", sayResult(t, sayOK))
		sendWords(p, "Hello there")
		calls := sayCalls(t, p)
		if len(calls) != 1 || calls[0].conversation != "conv-7" || calls[0].text != "Hello there" || calls[0].key == "" {
			t.Fatalf("api.say calls = %+v, want one for conv-7 with the text and a key", calls)
		}
		wantValue(t, p, composerInput, "")
		if got := lastLocal(p, "chat.draft:conv-7"); got != `""` {
			t.Errorf("draft after sending = %s, want an empty string", got)
		}
		noViolations(t, p)
	})

	t.Run("shift enter", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		typeInto(p, composerInput, "first")
		pressEnter(p, true)
		typeInto(p, composerInput, "second")
		wantValue(t, p, composerInput, "first\nsecond")
		if calls := sayCalls(t, p); len(calls) != 0 {
			t.Errorf("api.say calls = %+v, want none", calls)
		}
		noViolations(t, p)
	})

	t.Run("composition", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetAPI("say", sayResult(t, sayOK))
		typeInto(p, composerInput, "nihao")
		composeEnter(p, composerInput, 0)
		composeEnter(p, composerInput, 229)
		if calls := sayCalls(t, p); len(calls) != 0 {
			t.Fatalf("api.say calls during composition = %+v, want none", calls)
		}
		wantValue(t, p, composerInput, "nihao")
		pressEnter(p, false)
		if calls := sayCalls(t, p); len(calls) != 1 || calls[0].text != "nihao" {
			t.Errorf("api.say calls after composition = %+v, want one with the text", calls)
		}
		noViolations(t, p)
	})

	t.Run("blank", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		typeInto(p, composerInput, "   ")
		pressEnter(p, false)
		p.Click(".chat-send")
		if calls := sayCalls(t, p); len(calls) != 0 {
			t.Errorf("api.say calls for blank words = %+v, want none", calls)
		}
		noViolations(t, p)
	})

	t.Run("send button", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetAPI("say", sayResult(t, sayOK))
		typeInto(p, composerInput, "By button")
		p.Click(".chat-send")
		if calls := sayCalls(t, p); len(calls) != 1 || calls[0].text != "By button" {
			t.Errorf("api.say calls = %+v, want one with the text", calls)
		}
		wantValue(t, p, composerInput, "")
		noViolations(t, p)
	})

	t.Run("draft", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		typeInto(p, composerInput, "half a thought")
		if got := lastLocal(p, "chat.draft:conv-7"); got != `"half a thought"` {
			t.Errorf("stored draft = %s, want the typed text", got)
		}
		p.Apply("update.json")
		wantValue(t, p, composerInput, "half a thought")
		noViolations(t, p)
	})

	t.Run("not shown when gone", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-gone.json", "en")
		if n := p.Count(composerInput); n != 0 {
			t.Errorf("inputs for a conversation that is gone = %d, want 0", n)
		}
		noViolations(t, p)
	})
}

// TestBrowserChatSending checks the unconfirmed words of the user: shown
// after the last entry, retried with their key, refused for good, and shown
// once however the answer and the message event are ordered.
func TestBrowserChatSending(t *testing.T) {
	const item = ".chat-outbox-item"

	t.Run("confirmed", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		stubKeys(p)
		p.SetAPI("say", sayResult(t, sayOK))
		sendWords(p, "Let it continue.")
		calls := sayCalls(t, p)
		if len(calls) != 1 || calls[0].key != "k-1" || calls[0].text != "Let it continue." {
			t.Fatalf("api.say calls = %+v, want one with key k-1", calls)
		}
		wantText(t, p, item+" .chat-words", "Let it continue.")
		wantText(t, p, item+" .chat-outbox-state", "Received")

		p.Apply("chat/message-user-echo.json")
		if n := p.Count(item); n != 0 {
			t.Errorf("unconfirmed items after the echo = %d, want 0", n)
		}
		wantEntries(t, p, append(append([]string(nil), snapshotEntries...), "9 chat-user"))
		wantText(t, p, `[data-key="9"] .chat-words`, "Let it continue.")
		wantText(t, p, `[data-key="9"] .chat-delivery`, "Received")
		if got := lastLocal(p, "chat.outbox:conv-7"); got != "[]" {
			t.Errorf("stored unconfirmed words after the echo = %s, want none", got)
		}

		p.Apply("chat/message-user-delivered.json")
		wantEntries(t, p, append(append([]string(nil), snapshotEntries...), "9 chat-user"))
		wantText(t, p, `[data-key="9"] .chat-delivery`, "Delivered")
		noViolations(t, p)
	})

	t.Run("echo first", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		stubKeys(p)
		p.SetAPI("say", sayResult(t, sayOK))
		p.Apply("chat/message-user-echo.json")
		sendWords(p, "Let it continue.")
		if n := p.Count(item); n != 0 {
			t.Errorf("unconfirmed items when the entry came first = %d, want 0", n)
		}
		if n := p.Count(`[data-key="9"]`); n != 1 {
			t.Errorf("blocks of the sentence = %d, want 1", n)
		}
		noViolations(t, p)
	})

	t.Run("keys", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		stubKeys(p)
		p.SetAPI("say", sayResult(t, sayOK))
		sendWords(p, "Same words")
		sendWords(p, "Same words")
		calls := sayCalls(t, p)
		if len(calls) != 2 || calls[0].key == calls[1].key || calls[0].text != calls[1].text {
			t.Errorf("api.say calls = %+v, want the same words under two keys", calls)
		}
		if n := p.Count(item); n != 2 {
			t.Errorf("unconfirmed items = %d, want 2", n)
		}
		noViolations(t, p)
	})

	t.Run("not sent", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		stubKeys(p)
		sendWords(p, "Try again")
		wantText(t, p, item+" .chat-outbox-state", "Not sent")
		wantText(t, p, item+" .chat-outbox-retry", "Retry")

		p.SetAPI("say", sayResult(t, sayOK))
		p.Click(item + " .chat-outbox-retry")
		calls := sayCalls(t, p)
		if len(calls) != 2 || calls[1].key != calls[0].key || calls[1].text != "Try again" {
			t.Fatalf("api.say calls = %+v, want the retry with the same key and text", calls)
		}
		if n := keysMade(p); n != 1 {
			t.Errorf("keys made = %d, want 1", n)
		}
		wantText(t, p, item+" .chat-outbox-state", "Received")
		if n := p.Count(item + " .chat-outbox-retry"); n != 0 {
			t.Errorf("retry buttons after the answer = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("server error", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetAPI("say", json.RawMessage(`{"ok": false, "status": 503, "problem": {"type": "about:blank", "title": "Service Unavailable", "status": 503, "detail": ""}}`))
		sendWords(p, "Try again")
		wantText(t, p, item+" .chat-outbox-state", "Not sent")
		wantText(t, p, item+" .chat-outbox-retry", "Retry")
		noViolations(t, p)
	})

	t.Run("refused", func(t *testing.T) {
		for _, tc := range []struct{ file, reason string }{
			{sayDiscard, "This conversation was discarded."},
			{sayNotFound, "This conversation does not exist."},
			{sayInvalid, "The words were not accepted."},
		} {
			p := openChat(t, "snapshot.json", "en")
			p.SetAPI("say", sayResult(t, tc.file))
			sendWords(p, "Hello")
			wantText(t, p, item+" .chat-outbox-state", "Not sent")
			wantText(t, p, item+" .chat-outbox-reason", tc.reason)
			if n := p.Count(item + " .chat-outbox-retry"); n != 0 {
				t.Errorf("%s: retry buttons for a refusal = %d, want 0", tc.file, n)
			}
			p.Click(item + " .chat-outbox-putback")
			wantValue(t, p, composerInput, "Hello")
			if n := p.Count(item); n != 0 {
				t.Errorf("%s: items after putting the words back = %d, want 0", tc.file, n)
			}
			if calls := sayCalls(t, p); len(calls) != 1 {
				t.Errorf("%s: api.say calls = %d, want 1", tc.file, len(calls))
			}
			noViolations(t, p)
		}
	})

	t.Run("reload", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetLocal("chat.outbox:conv-7", json.RawMessage(`[{"key": "k-1", "text": "Let it continue."}]`))
		p.Apply("snapshot.json")
		wantText(t, p, item+" .chat-words", "Let it continue.")
		wantText(t, p, item+" .chat-outbox-state", "Not sent")
		wantText(t, p, item+" .chat-outbox-retry", "Retry")

		p.Apply("chat/message-user-echo.json")
		if n := p.Count(item); n != 0 {
			t.Errorf("unconfirmed items once the entry is there = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("Chinese", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "zh")
		sendWords(p, "继续")
		wantText(t, p, item+" .chat-outbox-state", "没有发出")
		wantText(t, p, item+" .chat-outbox-retry", "重试")
		p.SetAPI("say", sayResult(t, sayDiscard))
		p.Click(item + " .chat-outbox-retry")
		wantText(t, p, item+" .chat-outbox-reason", "这段对话已经丢弃。")
		wantText(t, p, item+" .chat-outbox-putback", "放回输入框")
		wantText(t, p, ".chat-send", "发送")
		noViolations(t, p)
	})
}

// TestBrowserChatTalkPrefill checks the hand-over of the words a view passes
// to ctx.talk.
func TestBrowserChatTalkPrefill(t *testing.T) {
	seed := func(seq int) json.RawMessage {
		out, err := json.Marshal(map[string]any{"text": "#12 Add the export button", "seq": seq})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	used := func(p *Page) []string {
		var seqs []string
		for _, c := range callsNamed(p, "ui.set") {
			var k string
			if len(c) == 2 && json.Unmarshal(c[0], &k) == nil && k == "chat.seed-done" {
				seqs = append(seqs, string(c[1]))
			}
		}
		return seqs
	}

	t.Run("open conversation", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetUI("chat.seed", seed(1))
		wantValue(t, p, composerInput, "#12 Add the export button")
		if got := used(p); len(got) != 1 || got[0] != "1" {
			t.Errorf("seeds recorded as used = %q, want [1]", got)
		}
		p.Apply("update.json")
		wantValue(t, p, composerInput, "#12 Add the export button")

		p.SetUI("chat.seed", seed(2))
		wantValue(t, p, composerInput, "#12 Add the export button\n#12 Add the export button")
		if got := used(p); len(got) != 2 || got[1] != "2" {
			t.Errorf("seeds recorded as used = %q, want [1 2]", got)
		}
		noViolations(t, p)
	})

	t.Run("no conversation", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		p.SetUI("chat.seed", seed(1))
		if n := p.Count(composerInput); n != 0 {
			t.Errorf("inputs with no conversation open = %d, want 0", n)
		}
		if got := used(p); len(got) != 0 {
			t.Errorf("seeds recorded as used = %q, want none", got)
		}
		noViolations(t, p)
	})
}
