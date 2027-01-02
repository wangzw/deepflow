//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chromedp/chromedp"
	"github.com/chromedp/chromedp/kb"
)

const bar = "body > aside "

// openBarOn serves the real page with the real conversation bar, sends
// snapshot and waits until the bar shows ready. An address that names a
// conversation opens the bar; otherwise the header button opens it.
func openBarOn(t *testing.T, query, snapshot, ready string, api http.Handler) *Skeleton {
	t.Helper()
	s := OpenSkeleton(t, SkeletonOptions{Views: map[string]string{"views/now.js": "sample-view.js"}, Query: query, API: api})
	s.Resize(1400, 900)
	s.Stream.Send(snapshot)
	waitText(s, status, "Live")
	if query == "" {
		s.Click("body > header > button")
	}
	s.Wait(fmt.Sprintf(`document.querySelector(%s) !== null`, jsString(bar+ready)))
	return s
}

// focusOn puts the focus on the first element matching selector.
func (s *Skeleton) focusOn(selector string) {
	s.page.t.Helper()
	s.Eval(fmt.Sprintf(`document.querySelector(%s).focus()`, jsString(selector)), nil)
}

// wantFocus fails the test unless the focus is on an element matching
// selector.
func (s *Skeleton) wantFocus(what, selector string) {
	s.page.t.Helper()
	var got string
	s.Eval(fmt.Sprintf(`document.activeElement?.matches(%s) ? "yes" : (document.activeElement?.outerHTML ?? "nothing").slice(0, 80)`, jsString(selector)), &got)
	if got != "yes" {
		s.page.t.Errorf("%s: the focus is on %s, want an element matching %s", what, got, selector)
	}
}

// chatAPI answers the conversation routes the way the tests need: the earlier
// entries of the fixture, and for a create, a say or a discard the status of
// the call with that number, 500 when not listed. A create that succeeds
// answers with conv-7. A call listed in hold waits for the channel to close
// before it answers.
type chatAPI struct {
	earlier []byte
	status  map[string]int
	problem string
	hold    map[string]chan struct{}
	calls   map[string]*atomic.Int32
}

const conversationsPath = "/api/v1/conversations"

func newChatAPI(t *testing.T) *chatAPI {
	t.Helper()
	// earlierResult is the body of a fetch that found the last entries.
	var result struct {
		Body json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(earlierResult(t, false), &result); err != nil {
		t.Fatal(err)
	}
	return &chatAPI{
		earlier: result.Body,
		status:  map[string]int{},
		hold:    map[string]chan struct{}{},
		calls:   map[string]*atomic.Int32{"say": {}, "discard": {}, "create": {}},
	}
}

func (a *chatAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	op := ""
	switch {
	case r.Method == http.MethodGet:
		_, _ = w.Write(a.earlier)
		return
	case r.Method == http.MethodPost && r.URL.Path == conversationsPath:
		op = "create"
	case strings.HasSuffix(r.URL.Path, "/discard"):
		op = "discard"
	case strings.HasSuffix(r.URL.Path, "/messages"):
		op = "say"
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	n := a.calls[op].Add(1)
	key := fmt.Sprintf("%s%d", op, n)
	if ch, ok := a.hold[key]; ok {
		<-ch
	}
	code, ok := a.status[key]
	if !ok {
		code = http.StatusInternalServerError
	}
	w.WriteHeader(code)
	if code >= 400 && a.problem != "" {
		_, _ = fmt.Fprintf(w, `{"type": %q}`, a.problem)
		return
	}
	if op == "create" {
		_, _ = w.Write([]byte(`{"id": "conv-7"}`))
		return
	}
	_, _ = w.Write([]byte(`{}`))
}

// TestBrowserChatFocusSurvivesPushes checks, on the real page, that the focus
// stays on a control of the bar when its panel is rebuilt, and moves to a
// control that survives when the one it was on goes away.
func TestBrowserChatFocusSurvivesPushes(t *testing.T) {
	const row = `.chat-list-item[data-key="conv-7"] .chat-row`

	t.Run("list row", func(t *testing.T) {
		s := openBarOn(t, "", "chat/snapshot-list.json", row, nil)
		s.focusOn(row)
		s.Stream.Send("chat/update-stopped-limit.json")
		s.Wait(`document.querySelector(".chat-list-item[data-key='conv-7'] .chat-stopped") !== null`)
		s.wantFocus("a row whose state changed", row)
	})

	t.Run("new and cancel", func(t *testing.T) {
		s := openBarOn(t, "", "chat/snapshot-list.json", ".chat-new-open", nil)
		s.Click(".chat-new-open")
		s.Wait(`document.querySelector(".chat-new") !== null`)
		s.wantFocus("the New button after it opened the form", ".chat-new-open")
		s.Click(".chat-cancel")
		s.Wait(`document.querySelector(".chat-new") === null`)
		s.wantFocus("the Cancel button that went away", ".chat-new-open")
	})

	t.Run("head of an open conversation", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-back", nil)
		s.focusOn(".chat-back")
		s.Stream.Send("chat/update-stopped-limit.json")
		s.Wait(`document.querySelector(".chat-head-state") === null`)
		s.wantFocus("the back button after the state changed", ".chat-back")
		s.focusOn(".chat-menu summary")
		s.Stream.Send("chat/update-active.json")
		s.Wait(`document.querySelector(".chat-head-state") !== null`)
		s.wantFocus("the menu button after the state changed", ".chat-menu summary")
	})

	t.Run("earlier", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "chat/snapshot-earlier.json", earlierButton, newChatAPI(t))
		s.Click(earlierButton)
		s.Wait(`document.querySelector(".chat-earlier") === null`)
		s.wantFocus("the Earlier button that went away", ".chat-scroll")
	})

	t.Run("retry of a word", func(t *testing.T) {
		api := newChatAPI(t)
		release := make(chan struct{})
		api.hold["say2"] = release
		api.status["say2"] = http.StatusOK
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-composer textarea", api)
		s.Type(composerInput, "hello\r")
		s.Wait(`document.querySelector(".chat-outbox-retry") !== null`)
		s.focusOn(".chat-outbox-retry")
		s.Click(".chat-outbox-retry")
		s.Wait(`document.querySelector(".chat-outbox-retry") === null`)
		s.wantFocus("the Retry button that went away", composerInput)
		close(release)
		s.Wait(`document.querySelector(".chat-outbox") === null || document.querySelector(".chat-outbox-state")?.textContent !== "Sending"`)
	})

	t.Run("put back", func(t *testing.T) {
		api := newChatAPI(t)
		api.problem = "dashboard.invalid-request"
		api.status["say1"] = http.StatusUnprocessableEntity
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-composer textarea", api)
		s.Type(composerInput, "hello\r")
		s.Wait(`document.querySelector(".chat-outbox-putback") !== null`)
		s.Click(".chat-outbox-putback")
		s.Wait(`document.querySelector(".chat-outbox-putback") === null`)
		s.wantFocus("the Put back button that went away", composerInput)
	})

	t.Run("retry of a discard", func(t *testing.T) {
		api := newChatAPI(t)
		release := make(chan struct{})
		api.hold["discard2"] = release
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", api)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		s.Click(".chat-discard-confirm")
		s.Wait(`document.querySelector(".chat-discard-retry") !== null`)
		s.focusOn(".chat-discard-retry")
		s.Click(".chat-discard-retry")
		s.Wait(`document.querySelector(".chat-discard-retry") === null`)
		s.wantFocus("the Retry button of the discard that went away", ".chat-menu summary")
		close(release)
		s.Wait(`document.querySelector(".chat-discard-retry") !== null`)
	})
}

// waitFocus waits until the focus is on an element matching selector and
// fails the test when it is not.
func (s *Skeleton) waitFocus(what, selector string) {
	s.page.t.Helper()
	s.Wait(fmt.Sprintf(`document.activeElement?.matches(%s) === true`, jsString(selector)))
	s.wantFocus(what, selector)
}

// modalOpen reports whether a dialog of the page is shown as a modal.
func (s *Skeleton) modalOpen() bool {
	s.page.t.Helper()
	var open bool
	s.Eval(`[...document.querySelectorAll("dialog")].some((d) => d.matches(":modal"))`, &open)
	return open
}

// seenAt is true once the bar has marked conv-7 seen at 10:31, which it does
// when it builds the timeline for the update of that time.
const seenAt = `JSON.parse(localStorage.getItem("deepflow.chat.seen:conv-7")) === "2027-01-01T10:31:00Z"`

// TestBrowserChatDiscardDialogSurvivesPushes checks, on the real page, that
// the open confirmation stays while the conversation has activity, and is
// replaced only when whether the assistant is running changes.
func TestBrowserChatDiscardDialogSurvivesPushes(t *testing.T) {
	t.Run("activity", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", nil)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		if !s.modalOpen() {
			t.Fatal("the dialog is not open after the menu item was taken")
		}
		s.Stream.Send("chat/update-active.json")
		s.Wait(seenAt)
		if !s.modalOpen() {
			t.Error("the dialog was closed by an update that changed the conversation's activity time only")
		}
		if n := s.Count(".chat-discard-extra"); n != 1 {
			t.Errorf("extra sentences = %d, want 1 while the assistant runs", n)
		}
	})

	t.Run("running changes", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", nil)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		s.Stream.Send("chat/update-stopped-limit.json")
		s.Wait(`document.querySelector(".chat-head-state") === null`)
		if n := s.Count(".chat-discard-extra"); n != 0 {
			t.Errorf("extra sentences = %d after the assistant stopped, want 0", n)
		}
		if n := s.Count("dialog"); n != 1 {
			t.Errorf("dialogs = %d, want 1", n)
		}
	})
}

// TestBrowserChatFocusAfterChanges checks, on the real page, where the focus
// goes when the control it was on goes away for a reason other than a push.
func TestBrowserChatFocusAfterChanges(t *testing.T) {
	const row = `.chat-list-item[data-key="conv-7"] .chat-row`

	t.Run("dialog cancelled", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", nil)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		s.Click(".chat-discard-cancel")
		s.waitFocus("the menu button after Cancel", ".chat-menu summary")
	})

	t.Run("dialog escaped", func(t *testing.T) {
		s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", nil)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		s.page.do(chromedp.KeyEvent(kb.Escape))
		s.waitFocus("the menu button after Escape", ".chat-menu summary")
	})

	t.Run("discard confirmed", func(t *testing.T) {
		api := newChatAPI(t)
		api.status["discard1"] = http.StatusOK
		s := openBarOn(t, "", "snapshot.json", row, api)
		s.Click(row)
		s.Stream.Send("snapshot.json")
		s.Wait(`document.querySelector(".chat-menu summary") !== null`)
		s.Click(".chat-menu summary")
		s.Click(".chat-discard-open")
		s.Click(".chat-discard-confirm")
		s.Wait(`document.querySelector(".chat-new-open") !== null`)
		s.waitFocus("the New button of the list after the discard", ".chat-new-open")
	})

	t.Run("create succeeded", func(t *testing.T) {
		api := newChatAPI(t)
		api.status["create1"] = http.StatusOK
		s := openBarOn(t, "", "chat/snapshot-list.json", ".chat-new-open", api)
		s.Click(".chat-new-open")
		s.Click(".chat-create")
		s.Wait(`document.querySelector(".chat-back") !== null`)
		s.waitFocus("the back button of the conversation after the create", ".chat-back")
	})
}
