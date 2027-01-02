//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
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
// entries of the fixture, and for a say or a discard the status of the call
// with that number, 500 when not listed. A call listed in hold waits for the
// channel to close before it answers.
type chatAPI struct {
	earlier []byte
	status  map[string]int
	problem string
	hold    map[string]chan struct{}
	calls   map[string]*atomic.Int32
}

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
		calls:   map[string]*atomic.Int32{"say": {}, "discard": {}},
	}
}

func (a *chatAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	op := ""
	switch {
	case r.Method == http.MethodGet:
		_, _ = w.Write(a.earlier)
		return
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
