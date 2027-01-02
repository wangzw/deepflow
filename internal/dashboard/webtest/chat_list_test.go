//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

// listRow is what one row of the conversation list shows.
type listRow struct {
	Title, Scope, Time                   string
	Running, Stopped, Discarding, Unread bool
}

func listRows(p *Page) []listRow {
	p.t.Helper()
	var rows []listRow
	p.eval(`[...document.querySelectorAll(".chat-row")].map((row) => {
  const text = (sel) => row.querySelector(sel)?.textContent ?? "";
  const has = (sel) => row.querySelector(sel) !== null;
  return {
    Title: text(".chat-row-title"),
    Scope: text(".chat-row-scope"),
    Time: text(".chat-row-time"),
    Running: has(".chat-running"),
    Stopped: has(".chat-stopped"),
    Discarding: has(".chat-discarding"),
    Unread: has(".chat-unread"),
  };
})`, &rows)
	return rows
}

// navigateCalls returns the argument of every navigate call, each as a map
// whose null values are nil.
func navigateCalls(t *testing.T, p *Page) []map[string]*string {
	t.Helper()
	var out []map[string]*string
	for _, args := range callsNamed(p, "navigate") {
		var params map[string]*string
		if len(args) != 1 || json.Unmarshal(args[0], &params) != nil {
			t.Fatalf("navigate arguments = %q, want one object", args)
		}
		out = append(out, params)
	}
	return out
}

func wantNavigate(t *testing.T, p *Page, want map[string]*string) {
	t.Helper()
	got := navigateCalls(t, p)
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Errorf("navigate calls = %v, want one call with %v", got, want)
	}
}

func ptr(s string) *string { return &s }

// scopeChoice returns the text of the selected scope and of every option.
func scopeChoice(p *Page) (selected string, options []string) {
	p.t.Helper()
	var got struct {
		Selected string
		Options  []string
	}
	p.eval(`(() => {
  const select = document.querySelector(".chat-scope");
  return { Selected: select.selectedOptions[0].textContent, Options: [...select.options].map((o) => o.textContent) };
})()`, &got)
	return got.Selected, got.Options
}

func chooseScope(p *Page, value string) {
	p.t.Helper()
	p.eval(fmt.Sprintf(`(() => {
  const select = document.querySelector(".chat-scope");
  select.value = %s;
  select.dispatchEvent(new Event("change", { bubbles: true }));
})()`, jsString(value)), nil)
}

func createCalls(t *testing.T, p *Page) [][2]string {
	t.Helper()
	var calls [][2]string
	for _, args := range callsNamed(p, "api.create") {
		var body struct{ Key, Project string }
		if len(args) != 1 || json.Unmarshal(args[0], &body) != nil {
			t.Fatalf("api.create arguments = %q, want one body", args)
		}
		calls = append(calls, [2]string{body.Key, body.Project})
	}
	return calls
}

const (
	createOK         = "dashboard_conversation_create.200.json"
	createNotInList  = "dashboard_conversation_create.422-project-not-registered.json"
	openNewForm      = ".chat-new-open"
	newFormSelector  = ".chat-new"
	createButton     = ".chat-create"
	cancelNewButton  = ".chat-cancel"
	scopeNoteText    = "The scope cannot be changed after the conversation is created."
	noAnswerText     = "The service did not answer. Try again."
	notRegisteredTxt = "This project is not registered."
)

// TestBrowserChatList checks the list mode of the bar and the header.
func TestBrowserChatList(t *testing.T) {
	t.Run("rows", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		rows := listRows(p)
		if len(rows) != 4 {
			t.Fatalf("rows = %d, want 4", len(rows))
		}
		var titles []string
		for _, r := range rows {
			titles = append(titles, r.Title)
			if r.Time == "" {
				t.Errorf("row %q has no time mark", r.Title)
			}
		}
		wantTitles := []string{"Resume the export unit", "What is blocking the train?", "Starting a review", "Why is the train of project B paused?"}
		if !reflect.DeepEqual(titles, wantTitles) {
			t.Errorf("titles = %q, want %q", titles, wantTitles)
		}
		scopes := []string{rows[0].Scope, rows[1].Scope, rows[2].Scope, rows[3].Scope}
		if want := []string{"Project A", "Global", "Project A", "Project B"}; !reflect.DeepEqual(scopes, want) {
			t.Errorf("scopes = %q, want %q", scopes, want)
		}
		running := []bool{rows[0].Running, rows[1].Running, rows[2].Running, rows[3].Running}
		if want := []bool{true, false, true, false}; !reflect.DeepEqual(running, want) {
			t.Errorf("running = %v, want %v", running, want)
		}
		stopped := []bool{rows[0].Stopped, rows[1].Stopped, rows[2].Stopped, rows[3].Stopped}
		if want := []bool{false, true, false, false}; !reflect.DeepEqual(stopped, want) {
			t.Errorf("stopped = %v, want %v", stopped, want)
		}
		wantText(t, p, ".chat-head-title", "Conversations")
		if n := p.Count(".chat-entries"); n != 0 {
			t.Errorf("timelines shown = %d, want 0", n)
		}
		if n := p.Count(".chat-composer"); n != 0 {
			t.Errorf("inputs shown = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("unread marker", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		for i, r := range listRows(p) {
			if !r.Unread {
				t.Errorf("row %d is not marked unread with no seen mark", i)
			}
		}
		p.SetLocal("chat.seen:conv-11", json.RawMessage(`"2027-01-01T06:05:00Z"`))
		p.SetLocal("chat.seen:conv-3", json.RawMessage(`"2026-12-31T19:00:00Z"`))
		p.SetUI("chat.probe", json.RawMessage(`1`))
		var unread []bool
		for _, r := range listRows(p) {
			unread = append(unread, r.Unread)
		}
		if want := []bool{true, true, true, false}; !reflect.DeepEqual(unread, want) {
			t.Errorf("unread = %v, want %v", unread, want)
		}
		noViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "zh")
		wantText(t, p, ".chat-head-title", "对话列表")
		wantText(t, p, ".chat-new-open", "新建对话")
		rows := listRows(p)
		if rows[1].Scope != "全局" {
			t.Errorf("scope of the global row = %q, want 全局", rows[1].Scope)
		}
		if got := p.Text(".chat-running"); got != "运行中" {
			t.Errorf("running mark = %q, want 运行中", got)
		}
		if got := p.Text(".chat-stopped"); got != "已停止" {
			t.Errorf("stop marker = %q, want 已停止", got)
		}
		if rows[0].Time == "" || rows[0].Time[len(rows[0].Time)-3:] != "前" {
			t.Errorf("time mark = %q, want a Chinese one ending in 前", rows[0].Time)
		}
		noViolations(t, p)
	})

	t.Run("click opens", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		p.Click(".chat-row")
		wantNavigate(t, p, map[string]*string{"conversation": ptr("conv-7")})
		noViolations(t, p)
	})

	t.Run("open mode header", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		wantText(t, p, ".chat-head-title", "Resume the export unit")
		wantText(t, p, ".chat-head-scope", "Project A")
		wantText(t, p, ".chat-head-state", "Running")
		wantText(t, p, ".chat-back", "Conversations")
		if n := p.Count(".chat-new-open"); n != 0 {
			t.Errorf("new conversation buttons = %d, want 0 while one is open", n)
		}
		p.Click(".chat-back")
		wantNavigate(t, p, map[string]*string{"conversation": nil})
		noViolations(t, p)
	})

	t.Run("open mode header zh", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "zh")
		wantText(t, p, ".chat-head-state", "运行中")
		wantText(t, p, ".chat-back", "对话列表")
		noViolations(t, p)
	})

	t.Run("no state for a stopped one", func(t *testing.T) {
		p := openChat(t, "snapshot.json", "en")
		p.Apply("chat/update-stopped-limit.json")
		if n := p.Count(".chat-head-state"); n != 0 {
			t.Errorf("state pills = %d, want 0 for a stopped assistant", n)
		}
		noViolations(t, p)
	})

	t.Run("empty", func(t *testing.T) {
		p := openChat(t, "snapshot-empty.json", "en")
		wantText(t, p, ".chat-list-body > .empty", "No conversations yet.")
		wantText(t, p, ".chat-new-open", "New conversation")
		if n := p.Count(".chat-row"); n != 0 {
			t.Errorf("rows = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("pending hand-over", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		if n := p.Count(".chat-seed-note"); n != 0 {
			t.Fatalf("hand-over lines = %d, want 0 before any text", n)
		}
		p.SetUI("chat.seed", json.RawMessage(`{"text": "Look at #12", "seq": 1}`))
		wantText(t, p, ".chat-seed-note", "The text will be placed in the input of the conversation you choose or create.")
		p.SetUI("chat.seed-done", json.RawMessage(`1`))
		if n := p.Count(".chat-seed-note"); n != 0 {
			t.Errorf("hand-over lines = %d, want 0 once the text was used", n)
		}
		noViolations(t, p)
	})

	t.Run("pending hand-over zh", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "zh")
		p.SetUI("chat.seed", json.RawMessage(`{"text": "Look at #12", "seq": 1}`))
		wantText(t, p, ".chat-seed-note", "选定或新建对话之后，这段文字会放进它的输入框。")
		noViolations(t, p)
	})
}

// TestBrowserChatNewConversation checks the form that creates a conversation.
func TestBrowserChatNewConversation(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		if n := p.Count(newFormSelector); n != 0 {
			t.Fatalf("forms shown = %d, want 0 before the button is clicked", n)
		}
		p.Click(openNewForm)
		selected, options := scopeChoice(p)
		if selected != "Project A" {
			t.Errorf("selected scope = %q, want Project A", selected)
		}
		if want := []string{"Global", "Project A", "Project B"}; !reflect.DeepEqual(options, want) {
			t.Errorf("options = %q, want %q", options, want)
		}
		wantText(t, p, ".chat-scope-note", scopeNoteText)
		p.Click(cancelNewButton)
		if n := p.Count(newFormSelector); n != 0 {
			t.Errorf("forms shown = %d, want 0 after Cancel", n)
		}
		if n := len(createCalls(t, p)); n != 0 {
			t.Errorf("api.create calls = %d, want 0", n)
		}
		noViolations(t, p)
	})

	t.Run("default global", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		p.Click(openNewForm)
		if selected, _ := scopeChoice(p); selected != "Global" {
			t.Errorf("selected scope = %q, want Global", selected)
		}
		noViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "zh")
		p.Click(openNewForm)
		wantText(t, p, ".chat-scope-note", "范围选定之后不能更改。")
		wantText(t, p, createButton, "创建")
		wantText(t, p, cancelNewButton, "取消")
		noViolations(t, p)
	})

	t.Run("create ok", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		stubKeys(p)
		p.SetAPI("create", sayResult(t, createOK))
		p.Click(openNewForm)
		p.Click(createButton)
		if got, want := createCalls(t, p), [][2]string{{"k-1", "project-a"}}; !reflect.DeepEqual(got, want) {
			t.Errorf("api.create calls = %v, want %v", got, want)
		}
		wantNavigate(t, p, map[string]*string{"conversation": ptr("conv-10")})
		if n := p.Count(newFormSelector); n != 0 {
			t.Errorf("forms shown = %d, want 0 after success", n)
		}
		noViolations(t, p)
	})

	t.Run("sending keeps the controls", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		p.SetAPI("create", sayResult(t, createOK))
		p.Click(openNewForm)
		// Two clicks in one task, then what the form looks like while the
		// request is out, then a change of the scope at that time.
		var sending struct {
			Create, Scope struct {
				Disabled bool
				Aria     *string
			}
		}
		p.eval(`(async () => {
  const create = document.querySelector(".chat-create");
  const seen = new Promise((resolve) => {
    const observer = new MutationObserver(() => {
      observer.disconnect();
      const of = (node) => ({ Disabled: node.disabled, Aria: node.getAttribute("aria-disabled") });
      const result = { Create: of(document.querySelector(".chat-create")), Scope: of(document.querySelector(".chat-scope")) };
      const select = document.querySelector(".chat-scope");
      select.value = "project-b";
      select.dispatchEvent(new Event("change", { bubbles: true }));
      resolve(result);
    });
    observer.observe(document.body, { subtree: true, childList: true, attributes: true });
  });
  create.click();
  create.click();
  return await seen;
})()`, &sending)
		for name, c := range map[string]struct {
			Disabled bool
			Aria     *string
		}{"Create": sending.Create, "scope": sending.Scope} {
			if c.Disabled {
				t.Errorf("%s has the disabled attribute while sending, which drops the keyboard focus", name)
			}
			if c.Aria == nil || *c.Aria != "true" {
				t.Errorf("aria-disabled of %s while sending = %v, want true", name, c.Aria)
			}
		}
		if n := len(createCalls(t, p)); n != 1 {
			t.Errorf("api.create calls after a double click = %d, want 1", n)
		}
		for _, args := range callsNamed(p, "ui.set") {
			var key string
			var form struct{ Project string }
			if len(args) == 2 && json.Unmarshal(args[0], &key) == nil && key == "chat.new" && json.Unmarshal(args[1], &form) == nil && form.Project == "project-b" {
				t.Error("the scope was changed while the request was out")
			}
		}
		noViolations(t, p)
	})

	t.Run("global scope", func(t *testing.T) {
		p := openChat(t, "snapshot-all.json", "en")
		stubKeys(p)
		p.SetAPI("create", sayResult(t, createOK))
		p.Click(openNewForm)
		p.Click(createButton)
		if got, want := createCalls(t, p), [][2]string{{"k-1", ""}}; !reflect.DeepEqual(got, want) {
			t.Errorf("api.create calls = %v, want %v", got, want)
		}
		noViolations(t, p)
	})

	t.Run("no answer then retry", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		stubKeys(p)
		p.Click(openNewForm)
		p.Click(createButton)
		wantText(t, p, ".chat-new-error", noAnswerText)
		p.Click(createButton)
		if got, want := createCalls(t, p), [][2]string{{"k-1", "project-a"}, {"k-1", "project-a"}}; !reflect.DeepEqual(got, want) {
			t.Errorf("api.create calls = %v, want %v", got, want)
		}
		if n := len(navigateCalls(t, p)); n != 0 {
			t.Errorf("navigate calls = %d, want 0 without an answer", n)
		}
		noViolations(t, p)
	})

	t.Run("no answer zh", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "zh")
		p.Click(openNewForm)
		p.Click(createButton)
		wantText(t, p, ".chat-new-error", "服务没有应答，请重试。")
		noViolations(t, p)
	})

	t.Run("scope changed after a failed try", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		stubKeys(p)
		p.Click(openNewForm)
		p.Click(createButton)
		chooseScope(p, "project-b")
		if n := p.Count(".chat-new-error"); n != 0 {
			t.Errorf("error lines = %d, want 0 after the scope changed", n)
		}
		p.Click(createButton)
		if got, want := createCalls(t, p), [][2]string{{"k-1", "project-a"}, {"k-2", "project-b"}}; !reflect.DeepEqual(got, want) {
			t.Errorf("api.create calls = %v, want %v", got, want)
		}
		noViolations(t, p)
	})

	t.Run("refused", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "en")
		p.SetAPI("create", sayResult(t, createNotInList))
		p.Click(openNewForm)
		p.Click(createButton)
		wantText(t, p, ".chat-new-error", notRegisteredTxt)
		if n := p.Count(newFormSelector); n != 1 {
			t.Errorf("forms shown = %d, want the form kept", n)
		}
		if n := len(navigateCalls(t, p)); n != 0 {
			t.Errorf("navigate calls = %d, want 0 when refused", n)
		}
		noViolations(t, p)
	})

	t.Run("refused zh", func(t *testing.T) {
		p := openChat(t, "chat/snapshot-list.json", "zh")
		p.SetAPI("create", sayResult(t, createNotInList))
		p.Click(openNewForm)
		p.Click(createButton)
		wantText(t, p, ".chat-new-error", "这个项目没有登记。")
		noViolations(t, p)
	})
}
