//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
)

// entriesShown returns each shown entry as "<no> <kind>", in page order.
func entriesShown(p *Page) []string {
	p.t.Helper()
	var got []string
	p.eval(`[...document.querySelectorAll(".chat-entry")].map((e) =>
  e.getAttribute("data-key") + " " + [...e.classList].filter((c) => c !== "chat-entry").join(" "))`, &got)
	return got
}

var snapshotEntries = []string{
	"1 chat-user", "2 chat-reply", "3 chat-user", "4 chat-tell", "5 chat-control", "6 chat-control", "7 chat-tell", "8 chat-answer",
}

var snapshotTimes = []string{
	"2027-01-01T07:20:00Z", "2027-01-01T07:22:00Z", "2027-01-01T10:00:00Z", "2027-01-01T10:02:00Z",
	"2027-01-01T10:04:00Z", "2027-01-01T10:05:00Z", "2027-01-01T10:06:00Z", "2027-01-01T10:08:00Z",
}

func wantEntries(t *testing.T, p *Page, want []string) {
	t.Helper()
	if got := entriesShown(p); !slices.Equal(got, want) {
		t.Errorf("entries = %q, want %q", got, want)
	}
}

// TestBrowserChatEntries checks the entries of an open conversation: one
// renderer per kind, an outcome rewritten in place, hostile text shown as
// text, live time marks, the Chinese texts, the newest entry in view, and the
// notice of a conversation that is gone.
func TestBrowserChatEntries(t *testing.T) {
	t.Run("kinds", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		wantEntries(t, p, snapshotEntries)

		wantText(t, p, `[data-key="1"] .chat-words`, "Which units block the train?")
		wantText(t, p, `[data-key="1"] .chat-delivery`, "Delivered")
		if n := p.Count(`[data-key="1"] .chat-relayed`); n != 0 {
			t.Errorf("relayed notes on entry 1 = %d, want 0", n)
		}
		wantText(t, p, `[data-key="3"] .chat-relayed`, "Sent from the conversation “What is blocking the train?”")

		wantText(t, p, `[data-key="2"] .chat-html`, "Unit #12 is held at the head of the train.")
		if n := p.Count(`[data-key="2"] .chat-html > p`); n != 1 {
			t.Errorf("paragraphs in the reply = %d, want 1", n)
		}

		wantText(t, p, `[data-key="5"] .chat-words`, "resume unit 12")
		wantText(t, p, `[data-key="5"] .chat-outcome`, "Took effect")
		wantText(t, p, `[data-key="6"] .chat-words`, "hold unit 13")
		wantText(t, p, `[data-key="6"] .chat-target`, "Target: 13")
		wantText(t, p, `[data-key="6"] .chat-outcome`, "Did not take effect: the unit is already held")
		if n := p.Count(`[data-key="6"] .chat-outcome.chat-warn > svg[aria-hidden="true"]`); n != 1 {
			t.Errorf("warning icons on entry 6 = %d, want 1", n)
		}
		if n := p.Count(`[data-key="5"] .chat-warn`); n != 0 {
			t.Errorf("warnings on entry 5 = %d, want 0", n)
		}

		wantText(t, p, `[data-key="4"] .chat-to`, "To architect · task #10 Export the audit log")
		wantText(t, p, `[data-key="4"] .chat-outcome`, "Delivered")
		wantText(t, p, `[data-key="7"] .chat-to`, "To engineer · unit #13 Add the export button")
		wantText(t, p, `[data-key="7"] .chat-clamp`, "Use the CSV format.")
		if got := attr(p, `[data-key="7"] .chat-clamp`, "title"); got == nil || *got != "Use the CSV format." {
			t.Errorf("title of the words of entry 7 = %v, want the whole words", got)
		}
		wantText(t, p, `[data-key="7"] .chat-outcome`, "The session has ended: the session ended before the message arrived")

		wantText(t, p, `[data-key="8"] .chat-session`, "architect · task #10 Export the audit log")
		link := `[data-key="8"] .chat-session a`
		wantText(t, p, link, "#10")
		if got := attr(p, link, "href"); got == nil || *got != "https://github.com/example/project-a/issues/10" {
			t.Errorf("issue link of entry 8 = %v, want the issue's URL", got)
		}
		if got := attr(p, link, "rel"); got == nil || *got != "noopener noreferrer" {
			t.Errorf("rel of the issue link = %v, want noopener noreferrer", got)
		}
		wantText(t, p, `[data-key="8"] .chat-question`, "Which export format should the button use?")
		wantText(t, p, `[data-key="8"] .chat-html`, "CSV, with a header row.")
		noViolations(t, p)
	})

	t.Run("outcome rewrite", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/message-control-applied.json")
		wantEntries(t, p, snapshotEntries)
		wantText(t, p, `[data-key="6"] .chat-outcome`, "Took effect")
		if n := p.Count(`[data-key="6"] .chat-warn`); n != 0 {
			t.Errorf("warnings on entry 6 after the rewrite = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("hostile text", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/message-hostile.json")
		p.Apply("chat/message-hostile-answer.json")
		wantEntries(t, p, append(slices.Clone(snapshotEntries), "9 chat-user", "10 chat-answer"))
		wantText(t, p, `[data-key="9"] .chat-words`, `<img src="x" onerror="globalThis.__pwned = 'words'"><b>Hold</b> unit 14`)
		wantText(t, p, `[data-key="9"] .chat-delivery`, "Received")
		wantText(t, p, `[data-key="10"] .chat-session`, "sess-9")
		wantText(t, p, `[data-key="10"] .chat-question`, `Which <b>format</b>? <img src="x" onerror="globalThis.__pwned = 'question'">`)
		wantText(t, p, `[data-key="10"] .chat-html`, "Use CSV.")
		for _, tag := range []string{"img", "b"} {
			if n := p.Count(".chat-entries " + tag); n != 0 {
				t.Errorf("%s elements in the timeline = %d, want 0", tag, n)
			}
		}
		var pwned *string
		p.eval(`globalThis.__pwned ?? null`, &pwned)
		if pwned != nil {
			t.Errorf("markup ran script: __pwned = %q", *pwned)
		}
		noViolations(t, p)
	})

	t.Run("link with a script address", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/message-tell-javascript-link.json")
		wantText(t, p, `[data-key="17"] .chat-to`, "To architect · task #15 Fix the export")
		if n := p.Count(`[data-key="17"] a`); n != 0 {
			t.Errorf("links in the entry = %d, want none for a javascript: address", n)
		}
		var pwned *string
		p.eval(`globalThis.__pwned ?? null`, &pwned)
		if pwned != nil {
			t.Errorf("the address ran script: __pwned = %q", *pwned)
		}
		noViolations(t, p)
	})

	t.Run("links can keep the focus", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		var got struct{ Links, Keyed, Distinct int }
		p.eval(`(() => {
  const links = [...document.querySelectorAll(".chat-entries a")];
  const keys = links.map((a) => a.getAttribute("data-focus-key")).filter((k) => k !== null && k !== "");
  return { Links: links.length, Keyed: keys.length, Distinct: new Set(keys).size };
})()`, &got)
		if got.Links == 0 {
			t.Fatal("the snapshot shows no link in an entry")
		}
		if got.Keyed != got.Links || got.Distinct != got.Links {
			t.Errorf("links = %d, with a focus key = %d, distinct keys = %d, want every link with its own key", got.Links, got.Keyed, got.Distinct)
		}
		noViolations(t, p)
	})

	t.Run("unknown vocabulary", func(t *testing.T) {
		for lang, want := range map[string]string{"en": "Unknown", "zh": "未知"} {
			p := openChat(t, "snapshot.json", lang)
			p.Apply("chat/message-user-unknown-delivery.json")
			p.Apply("chat/message-tell-unknown-outcome.json")
			wantText(t, p, `[data-key="18"] .chat-delivery`, want)
			wantText(t, p, `[data-key="19"] .chat-outcome`, want)
			noViolations(t, p)
		}
	})

	t.Run("absent parts", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		for _, f := range []string{"tell-unresolved", "tell-ended", "control-pending", "control-no-reason", "answer-plain", "user-next-reply"} {
			p.Apply("chat/message-" + f + ".json")
		}
		wantEntries(t, p, append(slices.Clone(snapshotEntries), "11 chat-tell", "12 chat-tell", "13 chat-control", "14 chat-control", "15 chat-answer", "16 chat-user"))

		wantText(t, p, `[data-key="11"] .chat-to`, "To sess-3")
		wantText(t, p, `[data-key="11"] .chat-outcome`, "Handed to the engine to resume")
		wantText(t, p, `[data-key="12"] .chat-to`, "To assistant")
		wantText(t, p, `[data-key="12"] .chat-outcome`, "The session has ended")

		wantText(t, p, `[data-key="13"] .chat-outcome`, "Waiting for the result")
		if n := p.Count(`[data-key="13"] .chat-target`); n != 0 {
			t.Errorf("targets on entry 13 = %d, want 0 for an empty target", n)
		}
		wantText(t, p, `[data-key="14"] .chat-outcome`, "Did not take effect")
		if n := p.Count(`[data-key="14"] .chat-outcome.chat-warn > svg`); n != 1 {
			t.Errorf("warning icons on entry 14 = %d, want 1", n)
		}

		wantText(t, p, `[data-key="15"] .chat-session`, "other session · task 10 Export the audit log")
		if n := p.Count(`[data-key="15"] .chat-session a`); n != 0 {
			t.Errorf("links on entry 15 = %d, want 0 for an item without an issue", n)
		}
		if n := p.Count(`[data-key="15"] .chat-question`); n != 0 {
			t.Errorf("questions on entry 15 = %d, want 0 for an empty question", n)
		}
		wantText(t, p, `[data-key="16"] .chat-delivery`, "Handled at the next reply")
		noViolations(t, p)
	})

	t.Run("time marks", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		if n := p.Count(".chat-entries [data-time]"); n != len(snapshotTimes) {
			t.Errorf("time marks = %d, want %d", n, len(snapshotTimes))
		}
		for i, at := range snapshotTimes {
			mark := fmt.Sprintf(`[data-key="%d"] [data-time=%q][data-time-format="ago"]`, i+1, at)
			if n := p.Count(mark); n != 1 {
				t.Errorf("ago marks of entry %d at %s = %d, want 1", i+1, at, n)
				continue
			}
			if got := attr(p, mark, "title"); got == nil || *got == "" {
				t.Errorf("entry %d: the time mark has no full time in its title", i+1)
			}
		}
		wantText(t, p, `[data-key="1"] [data-time]`, "3h 10m ago")
		noViolations(t, p)
	})

	t.Run("Chinese", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "zh")
		wantText(t, p, "#harness-label", "对话列表")
		wantText(t, p, `[data-key="1"] .chat-delivery`, "已送达")
		wantText(t, p, `[data-key="3"] .chat-relayed`, "由对话“What is blocking the train?”发来")
		wantText(t, p, `[data-key="5"] .chat-outcome`, "已生效")
		wantText(t, p, `[data-key="6"] .chat-target`, "目标：13")
		wantText(t, p, `[data-key="6"] .chat-outcome`, "没有生效：the unit is already held")
		wantText(t, p, `[data-key="4"] .chat-to`, "发给 architect · 任务 #10 Export the audit log")
		wantText(t, p, `[data-key="4"] .chat-outcome`, "已送达")
		wantText(t, p, `[data-key="7"] .chat-outcome`, "对方已经结束：the session ended before the message arrived")
		wantText(t, p, `[data-key="8"] .chat-session`, "architect · 任务 #10 Export the audit log")
		wantText(t, p, `[data-key="1"] [data-time]`, "3h 10m前")
		p.Apply("chat/message-hostile.json")
		wantText(t, p, `[data-key="9"] .chat-delivery`, "已收到")
		noViolations(t, p)
	})

	t.Run("pinned bottom", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		scroller := ".chat-scroll[data-scroll-key]"
		if !overflows(p, scroller) {
			t.Fatal("the timeline does not overflow its scroller; the check below would prove nothing")
		}
		if !inView(p, `[data-key="8"]`, scroller) {
			t.Error("the newest entry 8 is not in view on open")
		}
		if inView(p, `[data-key="1"]`, scroller) {
			t.Error("the oldest entry 1 is in view on open, want the scroller at the bottom")
		}
		p.Apply("message.json")
		if !inView(p, `[data-key="9"]`, scroller) {
			t.Error("the newest entry 9 is not in view after a message")
		}
		noViolations(t, p)
	})

	t.Run("gone", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-gone.json", "en")
		wantText(t, p, ".chat-notice > p", "This conversation does not exist.")
		if n := p.Count(".chat-entries"); n != 0 {
			t.Errorf("timelines shown = %d, want 0", n)
		}
		p.Click(".chat-notice button")
		navs := callsNamed(p, "navigate")
		if len(navs) != 1 || len(navs[0]) != 1 {
			t.Fatalf("navigate calls = %q, want one with one argument", navs)
		}
		var params map[string]*string
		if err := json.Unmarshal(navs[0][0], &params); err != nil {
			t.Fatal(err)
		}
		if v, ok := params["conversation"]; len(params) != 1 || !ok || v != nil {
			t.Errorf("navigate(%s), want {conversation: null}", navs[0][0])
		}
		noViolations(t, p)
	})
}

// earlierResult is the result of api.earlier for the entries of the HTTP
// fixture, with the more-flag set to earlier.
func earlierResult(t *testing.T, earlier bool) json.RawMessage {
	t.Helper()
	data, err := os.ReadFile("../testdata/http/dashboard_conversation_earlier.200.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Response map[string]json.RawMessage `json:"response"`
	}
	if err = json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	fixture.Response["earlier"] = json.RawMessage(fmt.Sprint(earlier))
	out, err := json.Marshal(map[string]any{"ok": true, "status": 200, "body": fixture.Response})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

var earlierButton = ".chat-earlier button"

// seenMarks returns the values of the local.set calls for key, in order.
func seenMarks(p *Page, key string) []string {
	p.t.Helper()
	var marks []string
	for _, c := range callsNamed(p, "local.set") {
		var k, v string
		if len(c) == 2 && json.Unmarshal(c[0], &k) == nil && k == key && json.Unmarshal(c[1], &v) == nil {
			marks = append(marks, v)
		}
	}
	return marks
}

func dotShown(p *Page) bool {
	p.t.Helper()
	got := attr(p, "#harness-badge", "data-dot")
	return got != nil && *got == "true"
}

// TestBrowserChatEarlierAndSeen checks the button for earlier entries, the
// entries it fetches staying merged by number, and the seen marks that decide
// the dot on the header button.
func TestBrowserChatEarlierAndSeen(t *testing.T) {
	t.Run("earlier", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-earlier.json", "en")
		wantEntries(t, p, []string{"3 chat-user", "4 chat-tell", "5 chat-control", "6 chat-control", "7 chat-tell", "8 chat-answer", "9 chat-reply", "10 chat-user"})
		wantText(t, p, earlierButton, "Earlier")

		p.SetAPI("earlier", earlierResult(t, true))
		p.Click(earlierButton)
		calls := callsNamed(p, "api.earlier")
		if len(calls) != 1 || string(calls[0][0]) != `"conv-7"` || string(calls[0][1]) != "3" {
			t.Fatalf("api.earlier calls = %q, want one with [conv-7, 3]", calls)
		}
		wantEntries(t, p, []string{"1 chat-user", "2 chat-reply", "3 chat-user", "4 chat-tell", "5 chat-control", "6 chat-control", "7 chat-tell", "8 chat-answer", "9 chat-reply", "10 chat-user"})
		wantText(t, p, earlierButton, "Earlier")

		p.SetAPI("earlier", earlierResult(t, false))
		p.Click(earlierButton)
		calls = callsNamed(p, "api.earlier")
		if len(calls) != 2 || string(calls[1][1]) != "1" {
			t.Fatalf("api.earlier calls = %q, want the second with the lowest number 1", calls)
		}
		if n := p.Count(".chat-earlier button"); n != 0 {
			t.Errorf("earlier buttons after the last fetch = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("earlier fails", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-earlier.json", "en")
		p.Click(earlierButton)
		wantText(t, p, ".chat-earlier-error", "The earlier entries could not be loaded. Try again.")
		if n := p.Count(earlierButton + `[aria-disabled="false"]`); n != 1 {
			t.Errorf("usable earlier buttons after a failure = %d, want 1", n)
		}
		if n := p.Count(".chat-entry"); n != 8 {
			t.Errorf("entries after a failure = %d, want 8", n)
		}
		p.SetAPI("earlier", earlierResult(t, false))
		p.Click(earlierButton)
		if n := p.Count(".chat-earlier-error"); n != 0 {
			t.Errorf("error messages after a retry that worked = %d, want 0", n)
		}
		if n := p.Count(".chat-entry"); n != 10 {
			t.Errorf("entries after the retry = %d, want 10", n)
		}
		noViolations(t, p)
	})

	t.Run("double click", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-earlier.json", "en")
		p.SetAPI("earlier", earlierResult(t, true))
		// Two clicks in one task, then the button as it is while the fetch is out.
		var aria *string
		p.eval(`(async () => {
  const button = document.querySelector(".chat-earlier button");
  const seen = new Promise((resolve) => {
    const observer = new MutationObserver(() => {
      observer.disconnect();
      resolve(document.querySelector(".chat-earlier button")?.getAttribute("aria-disabled") ?? null);
    });
    observer.observe(document.body, { subtree: true, childList: true, attributes: true });
  });
  button.click();
  button.click();
  return await seen;
})()`, &aria)
		if aria == nil || *aria != "true" {
			t.Errorf("aria-disabled of the button while loading = %v, want true", aria)
		}
		if calls := callsNamed(p, "api.earlier"); len(calls) != 1 {
			t.Errorf("api.earlier calls after a double click = %d, want 1", len(calls))
		}
		noViolations(t, p)
	})

	t.Run("Chinese", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-earlier.json", "zh")
		wantText(t, p, earlierButton, "更早的")
		p.Click(earlierButton)
		wantText(t, p, ".chat-earlier-error", "没能加载更早的内容，请重试。")
		noViolations(t, p)
	})

	t.Run("gap", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-earlier.json", "en")
		p.SetAPI("earlier", earlierResult(t, false))
		p.Click(earlierButton)
		if n := p.Count(".chat-entry"); n != 10 {
			t.Fatalf("entries after the fetch = %d, want 10", n)
		}
		p.Apply("chat/snapshot-gap.json")
		wantEntries(t, p, []string{"30 chat-reply", "31 chat-user"})
		wantText(t, p, earlierButton, "Earlier")
		noViolations(t, p)
	})

	t.Run("dot", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		if !dotShown(p) {
			t.Error("no dot with four conversations and no marks, want the dot")
		}
		if marks := callsNamed(p, "local.set"); len(marks) != 0 {
			t.Errorf("local.set calls with no conversation open = %q, want none", marks)
		}

		p = openChat(t, "snapshot.json", "en")
		if got := seenMarks(p, "chat.seen:conv-7"); !slices.Equal(got, []string{"2027-01-01T10:29:00Z"}) {
			t.Errorf("seen marks of conv-7 = %q, want its active_at", got)
		}
		if !dotShown(p) {
			t.Error("no dot after conv-7 was shown, want the dot for conv-3 and conv-9")
		}

		p.Apply("chat/update-active.json")
		p.Apply("message.json")
		want := []string{"2027-01-01T10:29:00Z", "2027-01-01T10:31:00Z"}
		if got := seenMarks(p, "chat.seen:conv-7"); !slices.Equal(got, want) {
			t.Errorf("seen marks of conv-7 = %q, want %q", got, want)
		}
		if !dotShown(p) {
			t.Error("no dot after conv-7 moved on, want the dot for the others")
		}
		noViolations(t, p)
	})
}
