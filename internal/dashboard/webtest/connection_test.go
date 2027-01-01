//go:build browser

package webtest

import (
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type connView struct {
	State string `json:"state"`
	Since *int64 `json:"since"`
}

const connExpr = `({state: __probe.connection.state, since: __probe.connection.disconnectedSince})`

func openWatch(t *testing.T, params string) *Probe {
	t.Helper()
	p := OpenProbe(t, ProbeOptions{Clock: true, Stream: true})
	p.Eval("__probe.watch("+params+")", nil)
	return p
}

func connOf(p *Probe) connView {
	var c connView
	p.Eval(connExpr, &c)
	return c
}

// waitTimers waits until the page's pending timers are exactly timeouts due
// after want, in order; the page reacts to the stream in real time.
func waitTimers(t *testing.T, p *Probe, want ...time.Duration) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		got := p.Clock.Pending()
		if slices.EqualFunc(got, want, func(g Timer, w time.Duration) bool { return !g.Interval && g.Due == w }) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending timers = %v, want timeouts after %v", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func wantConn(t *testing.T, p *Probe, state string, since *int64) {
	t.Helper()
	c := connOf(p)
	if c.State != state || (c.Since == nil) != (since == nil) || c.Since != nil && *c.Since != *since {
		t.Fatalf("connection = %s since %v, want %s since %v", c.State, ptrText(c.Since), state, ptrText(since))
	}
}

func ptrText(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

// TestBrowserReconnectSchedule checks the retry delays, that a snapshot and
// not an open connection restarts them, and the 60-second watchdog.
func TestBrowserReconnectSchedule(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{Clock: true, Stream: true})
	p.Stream.Refuse(5, http.StatusServiceUnavailable)
	var c connView
	p.Eval(`__probe.watch({project: null, conversation: null}).then(() => `+connExpr+`)`, &c)
	if c.State != "connecting" || c.Since != nil {
		t.Fatalf("connection at start = %s since %v, want connecting", c.State, ptrText(c.Since))
	}
	now := clockStart.UnixMilli()
	tick := func(d time.Duration) {
		t.Helper()
		p.Clock.Tick(d)
		now += d.Milliseconds()
	}
	live := func(attempts int) {
		t.Helper()
		p.Stream.WaitAttempts(attempts)
		p.Stream.Send("snapshot.json")
		p.Wait(`__probe.connection.state === "live"`)
		wantConn(t, p, "live", nil)
	}

	lost := now
	for i, d := range []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, 10 * time.Second} {
		p.Stream.WaitAttempts(i + 1)
		waitTimers(t, p, d)
		wantConn(t, p, "disconnected", &lost)
		tick(d - time.Millisecond)
		if got := p.Clock.Pending(); len(got) != 1 || got[0].Due != time.Millisecond {
			t.Fatalf("after %v of delay %d the timers are %v, want the retry due in 1ms", d-time.Millisecond, i+1, got)
		}
		if n := len(p.Stream.Attempts()); n != i+1 {
			t.Fatalf("attempts after %v of delay %d = %d, want %d", d-time.Millisecond, i+1, n, i+1)
		}
		tick(time.Millisecond)
	}
	p.Stream.WaitAttempts(6)
	p.Stream.Drop()
	waitTimers(t, p, 10*time.Second)
	wantConn(t, p, "disconnected", &lost)
	tick(10 * time.Second)
	live(7)

	p.Stream.Drop()
	waitTimers(t, p, time.Second)
	lost = now
	wantConn(t, p, "disconnected", &lost)
	tick(time.Second)
	live(8)

	tick(59 * time.Second)
	wantConn(t, p, "live", nil)
	tick(time.Second)
	lost = now
	wantConn(t, p, "disconnected", &lost)
	waitTimers(t, p, time.Second)
	tick(time.Second)
	live(9)

	tick(50 * time.Second)
	p.Stream.Send("ping.json")
	waitTimers(t, p, 60*time.Second)
	tick(59 * time.Second)
	wantConn(t, p, "live", nil)
	tick(time.Second)
	lost = now
	wantConn(t, p, "disconnected", &lost)
	if n := len(p.Stream.Attempts()); n != 9 {
		t.Errorf("attempts = %d, want 9", n)
	}
}

// TestBrowserConnectionParams checks the query of each attempt, that new
// parameters rebuild the connection at once and keep the held state until
// the new snapshot, that a hidden page closes the connection, and that a page
// visible again is connecting, also when it was disconnected before hiding.
func TestBrowserConnectionParams(t *testing.T) {
	p := openWatch(t, `{project: null, conversation: null}`)
	queries := func(n int) string {
		t.Helper()
		var q []string
		for _, a := range p.Stream.WaitAttempts(n) {
			q = append(q, a.Encode())
		}
		return strings.Join(q, " | ")
	}
	if got := queries(1); got != "" {
		t.Fatalf("first query = %q, want none", got)
	}
	p.Stream.Send("snapshot.json")
	p.Wait(`__probe.connection.state === "live"`)

	type held struct {
		State   string `json:"state"`
		Project string `json:"project"`
		Units   bool   `json:"units"`
	}
	const heldExpr = `({state: __probe.connection.state, project: __probe.state.params.project,
	  units: __probe.state.blocks.units !== undefined})`
	for i, step := range []struct{ params, query string }{
		{`{project: null, conversation: "conv-7"}`, "conversation=conv-7"},
		{`{project: "project-b", conversation: "conv-7"}`, "conversation=conv-7&project=project-b"},
		{`{project: "project-b", conversation: null}`, "project=project-b"},
	} {
		var h held
		p.Eval(`(__probe.connection.setParams(`+step.params+`), `+heldExpr+`)`, &h)
		if h != (held{State: "connecting", Project: "project-a", Units: true}) {
			t.Errorf("after setParams(%s): %+v, want connecting with the held project-a state", step.params, h)
		}
		if got := p.Stream.WaitAttempts(i + 2)[i+1].Encode(); got != step.query {
			t.Errorf("query after setParams(%s) = %q, want %q", step.params, got, step.query)
		}
		waitTimers(t, p, 60*time.Second)
	}

	p.Clock.Tick(time.Second)
	p.Eval(`__probe.connection.setParams({project: "project-b", conversation: null})`, nil)
	if got := p.Clock.Pending(); len(got) != 1 || got[0].Due != 59*time.Second {
		t.Errorf("timers after setParams with the same values = %v, want the running watchdog", got)
	}
	snapshot := eventData(t, "snapshot.json")
	snapshot["project"] = "project-b"
	p.Stream.SendEvent("snapshot", snapshot)
	p.Wait(`__probe.connection.state === "live" && __probe.state.params.project === "project-b"`)

	p.Clock.SetHidden(true)
	wantConn(t, p, "away", nil)
	p.Eval(`__probe.connection.setParams({project: null, conversation: "conv-7"})`, nil)
	if got := p.Clock.Pending(); len(got) != 0 {
		t.Errorf("timers while hidden = %v, want none", got)
	}
	p.Clock.SetHidden(false)
	wantConn(t, p, "connecting", nil)
	if got := queries(5); got != " | conversation=conv-7 | conversation=conv-7&project=project-b | project=project-b | conversation=conv-7" {
		t.Errorf("queries = %q", got)
	}
	waitTimers(t, p, 60*time.Second)
	if n := len(p.Stream.Attempts()); n != 5 {
		t.Errorf("attempts = %d, want 5: hidden gives none, visible one", n)
	}

	p.Stream.Drop()
	waitTimers(t, p, time.Second)
	lost := connOf(p).Since
	if lost == nil {
		t.Fatal("a dropped connection left disconnectedSince unset")
	}
	wantConn(t, p, "disconnected", lost)
	p.Clock.SetHidden(true)
	wantConn(t, p, "away", lost)
	p.Clock.SetHidden(false)
	wantConn(t, p, "connecting", lost)
	p.Stream.WaitAttempts(6)
}

func eventData(t *testing.T, fixture string) map[string]any {
	t.Helper()
	raw, err := fs.ReadFile(sourceRoots().testdata, "events/"+fixture)
	if err != nil {
		t.Fatal(err)
	}
	var ev struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	return ev.Data
}

// stateMergeChecks runs in the probe page and returns the checks that failed.
const stateMergeChecks = `(async () => {
  const { initialState, withPage, applyEvent } = await __probe.load("skeleton/state.js");
  const names = ["snapshot.json", "update.json", "message.json", "reply.json", "ping.json", "chat/snapshot-gone.json"];
  const [snapshot, update, message, reply, ping, gone] =
    await Promise.all(names.map(async (name) => (await fetch("/testdata/events/" + name)).json()));
  const problems = [];
  const check = (name, got, want) => {
    if (JSON.stringify(got) !== JSON.stringify(want)) {
      problems.push(name + ": got " + JSON.stringify(got) + ", want " + JSON.stringify(want));
    }
  };
  const apply = (state, event) => applyEvent(state, structuredClone(event));
  const nos = (state) => state.conversation.entries.map((entry) => entry.no);
  const range = (from, to) => Array.from({ length: to - from + 1 }, (_, i) => from + i);
  const conv = snapshot.data.conversation;
  const snap = (id, from, to, earlier) => ({ event: "snapshot", data: { ...snapshot.data,
    conversation: { ...conv, id, live: null, earlier, entries: range(from, to).map((no) => ({ ...conv.entries[0], no })) } } });

  const s0 = initialState({ project: null, view: "now", layout: null, conversation: "conv-7" });
  const s1 = apply(s0, snapshot).state;
  check("snapshot now", s1.now, Date.parse(snapshot.data.now));
  check("snapshot today and version", [s1.today, s1.pageVersion], ["2027-01-01", "2027.1"]);
  check("snapshot params", s1.params, { project: "project-a", view: "now", layout: null, conversation: "conv-7" });
  check("snapshot blocks", s1.blocks, snapshot.data.blocks);
  check("snapshot entries", nos(s1), range(1, 8));
  check("snapshot live", s1.conversation.live, conv.live);
  check("initial state unchanged", [s0.now, s0.blocks, s0.params.project], [0, {}, null]);

  const s2 = apply(s1, update).state;
  check("update now", s2.now, Date.parse(update.data.now));
  for (const name of Object.keys(snapshot.data.blocks)) {
    if (Object.hasOwn(update.data.blocks, name)) {
      check("updated " + name, s2.blocks[name], update.data.blocks[name]);
    } else {
      check(name + " kept", s2.blocks[name] === s1.blocks[name], true);
    }
  }
  const r3 = apply(s2, reply);
  check("reply appended", [r3.mismatch, r3.state.conversation.live], [false, { run: "run-104", from: 0, text: conv.live.text + reply.data.text }]);
  const s4 = apply(r3.state, message).state;
  check("message merged", nos(s4), range(1, 9));
  check("reply entry ends the live text", s4.conversation.live, null);
  check("ping changes nothing", apply(s4, ping).state === s4, true);
  check("frozen", [s4, s4.params, s4.blocks.units, s4.conversation.entries, s4.conversation.entries[8]].every(Object.isFrozen), true);
  check("previous state unchanged", [nos(s1), s1.now, s1.conversation.live.text], [range(1, 8), Date.parse(snapshot.data.now), conv.live.text]);

  const wrong = apply(s1, { event: "reply", data: { ...reply.data, from: 5 } });
  check("reply from a wrong position", [wrong.mismatch, wrong.state === s1], [true, true]);
  const fresh = apply(s1, { event: "reply", data: { conversation: "conv-7", run: "run-105", from: 0, text: "Né😀" } });
  check("a new run starts at 0", fresh.state.conversation.live, { run: "run-105", from: 0, text: "Né😀" });
  const more = apply(fresh.state, { event: "reply", data: { conversation: "conv-7", run: "run-105", from: 4, text: "!" } });
  check("positions count UTF-16 code units", [more.mismatch, more.state.conversation.live.text], [false, "Né😀!"]);
  check("a new run not at 0", apply(s1, { event: "reply", data: { ...reply.data, run: "run-105" } }).mismatch, true);
  const mid = apply(s0, { event: "snapshot", data: { ...snapshot.data, conversation: { ...conv, live: { run: "run-104", from: 10, text: "abc" } } } }).state;
  const at = (from) => apply(mid, { event: "reply", data: { conversation: "conv-7", run: "run-104", from, text: "d" } });
  check("held text starting after 0", [at(13).mismatch, at(13).state.conversation.live, at(3).mismatch],
    [false, { run: "run-104", from: 10, text: "abcd" }, true]);
  check("reply of another conversation", apply(s1, { event: "reply", data: { ...reply.data, conversation: "conv-8" } }).state === s1, true);
  const edited = apply(s1, { event: "message", data: { conversation: "conv-7", entry: { ...conv.entries[2], text: "edited" } } }).state;
  check("message replaces by number", [nos(edited), edited.conversation.entries[2].text], [range(1, 8), "edited"]);

  const joined = apply(s4, snap("conv-7", 5, 12, true)).state.conversation;
  check("joined snapshot keeps the earlier entries", [joined.entries.map((e) => e.no), joined.earlier], [range(1, 12), false]);
  const next = apply(s4, snap("conv-7", 10, 12, true)).state.conversation;
  check("snapshot right after the held entries", [next.entries.map((e) => e.no), next.earlier], [range(1, 12), false]);
  const gap = apply(s4, snap("conv-7", 11, 12, false)).state;
  check("snapshot with a gap drops them", [nos(gap), gap.conversation.earlier], [[11, 12], true]);
  const after = apply(gap, snap("conv-7", 12, 14, false)).state.conversation;
  check("held earlier flag kept", [after.entries.map((e) => e.no), after.earlier], [range(11, 14), true]);
  const other = apply(s4, snap("conv-8", 11, 12, false)).state.conversation;
  check("snapshot of another conversation", [other.id, other.entries.map((e) => e.no), other.earlier], ["conv-8", [11, 12], false]);
  const lost = apply(s4, gone).state;
  check("gone conversation", [lost.conversation.id, lost.conversation.gone, lost.conversation.entries], ["conv-5", true, []]);

  const paged = withPage(s4, { connection: "disconnected", disconnectedSince: 5 });
  check("withPage", [paged.connection, paged.disconnectedSince, paged.params === s4.params, s4.connection],
    ["disconnected", 5, true, "connecting"]);
  check("withPage params", withPage(s4, { params: { ...s4.params, view: "work" } }).params.view, "work");
  try {
    applyEvent(s4, { event: "retry", data: {} });
    problems.push("an unknown event was accepted");
  } catch {}
  return problems;
})()`

// TestBrowserStateMerge checks the merge of the stream's events into the
// state.
func TestBrowserStateMerge(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{})
	var problems []string
	p.Eval(stateMergeChecks, &problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}

type apiRequest struct {
	Method, URI, ContentType, Body string
}

// apiScript answers every request with the status and body set last and
// records what it received; drop closes the connection without an answer.
type apiScript struct {
	mu       sync.Mutex
	requests []apiRequest
	status   int
	body     string
	drop     bool
}

func (s *apiScript) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.requests = append(s.requests, apiRequest{r.Method, r.RequestURI, r.Header.Get("Content-Type"), string(body)})
	status, answer, drop := s.status, s.body, s.drop
	s.mu.Unlock()
	if drop {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			conn.Close()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, answer)
}

func (s *apiScript) set(status int, body string, drop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.body, s.drop = status, body, drop
}

func (s *apiScript) last() apiRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[len(s.requests)-1]
}

func sameJSON(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal([]byte(a), &x); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(b), &y); err != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// TestBrowserAPIResults checks the request of each conversation operation
// and the results for answers, problem documents, a body that is not JSON
// and no answer.
func TestBrowserAPIResults(t *testing.T) {
	script := &apiScript{}
	p := OpenProbe(t, ProbeOptions{API: script})
	for _, c := range []struct {
		fixture, call, method, uri string
		status                     int
	}{
		{"create.200", `create(REQ)`, "POST", "/api/v1/conversations", 200},
		{"create.422-project-not-registered", `create(REQ)`, "POST", "/api/v1/conversations", 422},
		{"earlier.200", `earlier("conv 7/x", 9)`, "GET", "/api/v1/conversations/conv%207%2Fx/messages?before=9", 200},
		{"say.200", `say("conv-7", REQ)`, "POST", "/api/v1/conversations/conv-7/messages", 200},
		{"say.404-conversation-not-found", `say("conv-99", REQ)`, "POST", "/api/v1/conversations/conv-99/messages", 404},
		{"say.409-conversation-discarded", `say("conv-7", REQ)`, "POST", "/api/v1/conversations/conv-7/messages", 409},
		{"say.422-invalid-request", `say("conv-7", REQ)`, "POST", "/api/v1/conversations/conv-7/messages", 422},
		{"discard.200", `discard("conv-7", REQ)`, "POST", "/api/v1/conversations/conv-7/discard", 200},
	} {
		raw, err := fs.ReadFile(sourceRoots().testdata, "http/dashboard_conversation_"+c.fixture+".json")
		if err != nil {
			t.Fatal(err)
		}
		var fx struct{ Request, Response json.RawMessage }
		if err := json.Unmarshal(raw, &fx); err != nil {
			t.Fatal(err)
		}
		script.set(c.status, string(fx.Response), false)
		var got json.RawMessage
		p.Eval(`__probe.load("skeleton/api.js").then(({ api }) => api.`+strings.ReplaceAll(c.call, "REQ", string(fx.Request))+`)`, &got)
		want := `{"ok": true, "status": 200, "body": ` + string(fx.Response) + `}`
		if c.status != 200 {
			want = `{"ok": false, "status": ` + strconv.Itoa(c.status) + `, "problem": ` + string(fx.Response) + `}`
		}
		if !sameJSON(t, string(got), want) {
			t.Errorf("%s: result %s, want %s", c.fixture, got, want)
		}
		r := script.last()
		if r.Method != c.method || r.URI != c.uri {
			t.Errorf("%s: request %s %s, want %s %s", c.fixture, r.Method, r.URI, c.method, c.uri)
		}
		switch {
		case c.method == "GET" && (r.ContentType != "" || r.Body != ""):
			t.Errorf("%s: GET carries %q %q, want no body", c.fixture, r.ContentType, r.Body)
		case c.method == "POST" && (r.ContentType != "application/json" || !sameJSON(t, r.Body, string(fx.Request))):
			t.Errorf("%s: body %q of type %q, want %s as application/json", c.fixture, r.Body, r.ContentType, fx.Request)
		}
	}

	for _, c := range []struct {
		name, want string
		status     int
		body       string
		drop       bool
	}{
		{"not JSON", `{"ok": false, "status": 502, "problem": null}`, 502, "Bad Gateway", false},
		{"success not JSON", `{"ok": false, "status": 200, "problem": null}`, 200, "[", false},
		{"no answer", `{"ok": false, "status": 0, "problem": null}`, 0, "", true},
	} {
		script.set(c.status, c.body, c.drop)
		var got json.RawMessage
		p.Eval(`__probe.load("skeleton/api.js").then(({ api }) => api.discard("conv-7", {key: "k-9"}))`, &got)
		if !sameJSON(t, string(got), c.want) {
			t.Errorf("%s: result %s, want %s", c.name, got, c.want)
		}
	}
}
