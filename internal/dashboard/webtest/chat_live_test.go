//go:build browser

package webtest

import (
	"encoding/json"
	"testing"
)

const (
	liveText   = ".chat-live-text"
	liveBlock  = ".chat-live"
	liveResume = ".chat-live-resume"
)

// panelSignatures returns the signature of every panel the view gives for the
// state the page holds, as the view computes them for a ctx that keeps no
// interface state and no stored value.
func panelSignatures(p *Page) map[string]string {
	p.t.Helper()
	var sigs map[string]string
	p.eval(`(async () => {
  const view = (await import(new URL(new URLSearchParams(location.search).get("view"), location.href).href)).default;
  const ctx = { lang: "en", t: (text) => text, ui: { get: (key, fallback) => fallback }, local: { get: () => undefined } };
  return Object.fromEntries(view.panels(__webtest.state, ctx).map((panel) => [panel.key, panel.signature]));
})()`, &sigs)
	return sigs
}

// TestBrowserChatSendAndReplace follows one exchange: the live reply grows,
// the user's words are shown and then confirmed, and the formal reply takes
// the place of the live one.
func TestBrowserChatSendAndReplace(t *testing.T) {
	p := openChat(t, "snapshot.json", "en")
	wantText(t, p, liveText, "Unit 12 is paused; ")
	p.SetAPI("say", sayResult(t, sayOK))
	stubKeys(p)
	sendWords(p, "Let it continue.")
	wantText(t, p, ".chat-outbox-item .chat-words", "Let it continue.")
	p.Apply("chat/message-user-echo.json")
	if n := p.Count(".chat-outbox-item"); n != 0 {
		t.Errorf("unconfirmed words after the echo = %d, want 0", n)
	}
	wantText(t, p, liveText, "Unit 12 is paused; ")
	p.Apply("reply.json")
	wantText(t, p, liveText, "Unit 12 is paused; it is running again now.")
	p.Apply("message.json")
	if n := p.Count(liveBlock); n != 0 {
		t.Errorf("live blocks after the formal reply = %d, want 0", n)
	}
	if n := p.Count(".chat-entry.chat-reply"); n != 2 {
		t.Errorf("reply entries = %d, want 2 (the earlier one and the new one)", n)
	}
	wantText(t, p, ".chat-entry.chat-reply[data-key='9'] .chat-html", "Unit 12 is paused; it is running again now.")
	before := p.Text(".chat-entries")
	p.Apply("ping.json")
	if after := p.Text(".chat-entries"); after != before {
		t.Errorf("entries changed by a ping: %q, want %q", after, before)
	}
	noViolations(t, p)
}

// TestBrowserChatStatus checks the text of every state of the assistant that
// the bar can show.
func TestBrowserChatStatus(t *testing.T) {
	t.Run("replying", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		wantText(t, p, liveText, "Unit 12 is paused; ")
		if got := attr(p, liveText, "data-live-run"); got == nil || *got != "run-104" {
			t.Errorf("data-live-run = %v, want run-104", got)
		}
		wantText(t, p, ".chat-sr", "The assistant is replying")
		noViolations(t, p)
	})

	t.Run("replying keeps line breaks and text nodes", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("reply.json")
		var nodes int
		p.eval(`document.querySelector(".chat-live-text").childNodes.length`, &nodes)
		if nodes != 1 {
			t.Errorf("child nodes of the live text = %d, want 1", nodes)
		}
		var white string
		p.eval(`getComputedStyle(document.querySelector(".chat-live-text")).whiteSpace`, &white)
		if white != "pre-wrap" {
			t.Errorf("white-space of the live text = %q, want pre-wrap", white)
		}
		noViolations(t, p)
	})

	t.Run("starting", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-starting.json")
		wantText(t, p, liveBlock, "Starting")
		if n := p.Count(liveText); n != 0 {
			t.Errorf("live texts while starting = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("retrying", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-retrying.json")
		wantText(t, p, liveBlock, "The last run did not finish. Retrying.")
		if n := p.Count(liveText); n != 0 {
			t.Errorf("live texts while retrying = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("stopped", func(t *testing.T) {
		reasons := map[string]string{}
		for fixture, want := range map[string]string{
			"chat/update-stopped-limit.json":         "The assistant stopped after too many failed tries.",
			"chat/update-stopped-stopped.json":       "The assistant was stopped.",
			"chat/update-stopped-login-expired.json": "The assistant's login has expired. Log in again on the host.",
			"chat/update-stopped-rate-limited.json":  "The assistant hit a rate limit.",
		} {
			p := openChat(t, "snapshot.json", "en")
			p.Apply(fixture)
			got := p.Text(".chat-live-reason")
			if got != want {
				t.Errorf("%s: reason = %q, want %q", fixture, got, want)
			}
			if prior, dup := reasons[got]; dup {
				t.Errorf("%s: the reason of %s is the same", fixture, prior)
			}
			reasons[got] = fixture
			wantText(t, p, liveResume, "Say something to resume it.")
			if n := p.Count(liveText); n != 0 {
				t.Errorf("%s: live texts = %d, want 0", fixture, n)
			}
			wantButton := 0
			if fixture == "chat/update-stopped-limit.json" {
				wantButton = 1
			}
			if n := p.Count(".chat-live-anomalies"); n != wantButton {
				t.Errorf("%s: anomaly buttons = %d, want %d", fixture, n, wantButton)
			}
			noViolations(t, p)
		}
	})

	t.Run("stop not known", func(t *testing.T) {
		for _, c := range []struct{ fixture, lang, want string }{
			{"chat/update-stopped-null.json", "en", "The assistant stopped."},
			{"chat/update-stopped-unknown.json", "en", "The assistant stopped."},
			{"chat/update-stopped-null.json", "zh", "助理会话已停止。"},
			{"chat/update-stopped-unknown.json", "zh", "助理会话已停止。"},
		} {
			p := openChat(t, "snapshot.json", c.lang)
			p.Apply(c.fixture)
			wantText(t, p, ".chat-live-reason", c.want)
			wantText(t, p, ".chat-sr", c.want)
			noViolations(t, p)
		}
	})

	t.Run("a reply keeps the signature", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		before := panelSignatures(p)
		p.Apply("reply.json")
		wantText(t, p, liveText, "Unit 12 is paused; it is running again now.")
		after := panelSignatures(p)
		for key, sig := range before {
			if after[key] != sig {
				t.Errorf("signature of panel %s changed when a reply reached the live text: %q, then %q", key, sig, after[key])
			}
		}
		noViolations(t, p)
	})

	t.Run("limit button", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-stopped-limit.json")
		p.Click(".chat-live-anomalies")
		calls := callsNamed(p, "navigate")
		if len(calls) != 1 || len(calls[0]) != 1 {
			t.Fatalf("navigate calls = %q, want one", calls)
		}
		var to map[string]any
		if err := json.Unmarshal(calls[0][0], &to); err != nil || len(to) != 1 || to["view"] != "now" {
			t.Errorf("navigate argument = %s, want {view: now}", calls[0][0])
		}
		noViolations(t, p)
	})

	t.Run("idle", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-idle.json")
		if n := p.Count(liveBlock); n != 0 {
			t.Errorf("status blocks for an idle assistant = %d, want 0", n)
		}
		wantText(t, p, ".chat-sr", "")
		p.Apply("message.json")
		wantText(t, p, ".chat-sr", "Reply received")
		noViolations(t, p)
	})

	t.Run("Chinese", func(t *testing.T) {
		for fixture, want := range map[string]string{
			"chat/update-starting.json":              "正在启动",
			"chat/update-retrying.json":              "上一次没有答完，正在重试",
			"chat/update-stopped-limit.json":         "助理会话连续多次没有答完，已经不再自动重试。",
			"chat/update-stopped-stopped.json":       "助理会话已被停止。",
			"chat/update-stopped-login-expired.json": "助理会话的登录已失效，请在主机上重新登录。",
			"chat/update-stopped-rate-limited.json":  "助理会话遇到了额度限制。",
		} {
			p := openChat(t, "snapshot.json", "zh")
			p.Apply(fixture)
			if got := p.Text(liveBlock); len(got) < len(want) || got[:len(want)] != want {
				t.Errorf("%s: text = %q, want it to start with %q", fixture, got, want)
			}
			noViolations(t, p)
		}
		p := openChat(t, "snapshot.json", "zh")
		p.Apply("chat/update-stopped-stopped.json")
		wantText(t, p, liveResume, "再说一句话，就会恢复。")
		noViolations(t, p)
	})
}
