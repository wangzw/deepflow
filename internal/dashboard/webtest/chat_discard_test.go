//go:build browser

package webtest

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/chromedp/chromedp"
	"github.com/chromedp/chromedp/kb"
)

const (
	discardOK       = "dashboard_conversation_discard.200.json"
	discardNotFound = "dashboard_conversation_say.404-conversation-not-found.json"
	discardGone     = "dashboard_conversation_say.409-conversation-discarded.json"
	menuSummary     = ".chat-menu summary"
	menuItem        = ".chat-discard-open"
	discardDialog   = "dialog.chat-discard-dialog"
	discardCancel   = ".chat-discard-cancel"
	discardConfirm  = ".chat-discard-confirm"
	discardRetry    = ".chat-discard-retry"
	runningSentence = "The assistant is running and will be stopped at once; what is not done yet will not be done."
)

// dialogOpen reports whether the confirmation dialog is shown as a modal.
func dialogOpen(p *Page) bool {
	p.t.Helper()
	var open *bool
	p.eval(`document.querySelector("dialog")?.matches(":modal") ?? null`, &open)
	if open == nil {
		p.t.Fatal("webtest: the page has no dialog")
	}
	return *open
}

// activeClass returns the class attribute of the element that has the focus.
func activeClass(p *Page) string {
	p.t.Helper()
	var class string
	p.eval(`document.activeElement?.getAttribute("class") ?? ""`, &class)
	return class
}

// openDiscardDialog opens the menu and takes its item.
func openDiscardDialog(p *Page) {
	p.t.Helper()
	p.Click(menuSummary)
	p.Click(menuItem)
	if !dialogOpen(p) {
		p.t.Fatal("the dialog is not open after the menu item was taken")
	}
}

// discardBodies returns the conversation and the key of every api.discard
// call.
func discardBodies(t *testing.T, p *Page) [][2]string {
	t.Helper()
	var calls [][2]string
	for _, args := range callsNamed(p, "api.discard") {
		var body struct{ Key string }
		var id string
		if len(args) != 2 || json.Unmarshal(args[0], &id) != nil || json.Unmarshal(args[1], &body) != nil {
			t.Fatalf("api.discard arguments = %q, want a conversation and a body", args)
		}
		calls = append(calls, [2]string{id, body.Key})
	}
	return calls
}

// TestBrowserChatDiscard checks the discard menu, its confirmation and the
// ways a discard ends.
func TestBrowserChatDiscard(t *testing.T) {
	t.Run("confirm text", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		if dialogOpen(p) {
			t.Fatal("the dialog is open before the menu item was taken")
		}
		if n := callsNamed(p, "api.discard"); len(n) != 0 {
			t.Fatalf("api.discard called before any click: %q", n)
		}
		openDiscardDialog(p)
		wantText(t, p, ".chat-discard-text", "Discard this conversation? It cannot be recovered. What the assistant has already done is not undone.")
		wantText(t, p, ".chat-discard-extra", runningSentence)
		if got := activeClass(p); got != "more chat-discard-cancel" {
			t.Errorf("the focused element has class %q, want the Cancel button", got)
		}
		noViolations(t, p)
	})

	t.Run("stopped has no extra sentence", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-stopped-limit.json")
		openDiscardDialog(p)
		if n := p.Count(".chat-discard-extra"); n != 0 {
			t.Errorf("extra sentences = %d, want 0 for a stopped assistant", n)
		}
		noViolations(t, p)
	})

	t.Run("running change replaces the dialog", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		openDiscardDialog(p)
		if n := p.Count(".chat-discard-extra"); n != 1 {
			t.Fatalf("extra sentences = %d, want 1 while running", n)
		}
		p.Apply("chat/update-stopped-limit.json")
		if n := p.Count(".chat-discard-extra"); n != 0 {
			t.Errorf("extra sentences = %d after the assistant stopped, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "zh")
		openDiscardDialog(p)
		wantText(t, p, ".chat-discard-text", "丢弃这段对话？丢弃之后不能恢复。助理已经做成的事不撤销。")
		wantText(t, p, ".chat-discard-extra", "助理正在运行，会立即终止，没有做成的不再做")
		wantText(t, p, menuItem, "丢弃这段对话")
		wantText(t, p, discardCancel, "取消")
		noViolations(t, p)
	})

	t.Run("cancel", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		openDiscardDialog(p)
		p.Click(discardCancel)
		if dialogOpen(p) {
			t.Error("the dialog is still open after Cancel")
		}
		openDiscardDialog(p)
		p.do(chromedp.KeyEvent(kb.Escape))
		if dialogOpen(p) {
			t.Error("the dialog is still open after Escape")
		}
		if n := callsNamed(p, "api.discard"); len(n) != 0 {
			t.Errorf("api.discard calls = %q, want none", n)
		}
		if n := len(navigateCalls(t, p)); n != 0 {
			t.Errorf("navigate calls = %d, want none", n)
		}
		noViolations(t, p)
	})

	t.Run("confirm", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetLocal("chat.draft:conv-7", json.RawMessage(`"half a sentence"`))
		p.SetAPI("discard", sayResult(t, discardOK))
		openDiscardDialog(p)
		p.Click(discardConfirm)
		calls := discardBodies(t, p)
		if len(calls) != 1 || calls[0][0] != "conv-7" || calls[0][1] == "" {
			t.Fatalf("api.discard calls = %q, want one for conv-7 with a key", calls)
		}
		wantNavigate(t, p, map[string]*string{"conversation": nil})
		writes := map[string]string{}
		for _, args := range callsNamed(p, "local.set") {
			var key string
			if len(args) == 2 && json.Unmarshal(args[0], &key) == nil {
				writes[key] = string(args[1])
			}
		}
		if got := writes["chat.draft:conv-7"]; got != `""` {
			t.Errorf("draft written as %s, want an empty string", got)
		}
		if got := writes["chat.outbox:conv-7"]; got != "[]" {
			t.Errorf("unconfirmed words written as %s, want an empty list", got)
		}
		noViolations(t, p)
	})

	t.Run("no answer", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.SetAPI("discard", json.RawMessage(`{"ok": false, "status": 503, "problem": {"type": "about:blank", "title": "Service Unavailable", "status": 503, "detail": ""}}`))
		openDiscardDialog(p)
		p.Click(discardConfirm)
		if n := len(navigateCalls(t, p)); n != 0 {
			t.Fatalf("navigate calls = %d, want none after no answer", n)
		}
		if p.Count(".chat-discard-error") != 1 || p.Count(discardRetry) != 1 {
			t.Fatalf("error messages = %d, retry buttons = %d, want one each", p.Count(".chat-discard-error"), p.Count(discardRetry))
		}
		wantText(t, p, ".chat-discard-error", "The conversation was not discarded.")
		p.SetAPI("discard", sayResult(t, discardOK))
		p.Click(discardRetry)
		calls := discardBodies(t, p)
		if len(calls) != 2 || calls[0] != calls[1] {
			t.Errorf("api.discard calls = %q, want two with the same key", calls)
		}
		wantNavigate(t, p, map[string]*string{"conversation": nil})
		noViolations(t, p)
	})

	t.Run("already gone", func(t *testing.T) {
		for _, file := range []string{discardNotFound, discardGone} {
			p := openChat(t, "snapshot.json", "en")
			p.SetAPI("discard", sayResult(t, file))
			openDiscardDialog(p)
			p.Click(discardConfirm)
			wantNavigate(t, p, map[string]*string{"conversation": nil})
			if n := p.Count(".chat-discard-error"); n != 0 {
				t.Errorf("%s: error messages = %d, want none", file, n)
			}
			noViolations(t, p)
		}
	})

	t.Run("list state", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		p.Apply("chat/update-discarding.json")
		var discarding []bool
		for _, r := range listRows(p) {
			discarding = append(discarding, r.Discarding)
		}
		if want := []bool{false, true, false, false}; !reflect.DeepEqual(discarding, want) {
			t.Errorf("discarding = %v, want %v", discarding, want)
		}
		wantText(t, p, ".chat-discarding", "Discarding")
		noViolations(t, p)
	})

	t.Run("no menu in the list", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		if n := p.Count(".chat-menu"); n != 0 {
			t.Errorf("menus = %d, want none in the list", n)
		}
		noViolations(t, p)
	})
}
