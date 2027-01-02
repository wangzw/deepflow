package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type routeRig struct {
	ctx    context.Context
	convs  *fakeConversations
	labels *fakeSessionLabels
	md     *fakeMarkdown
	routes map[string]Route
	conv   ids.ConversationID
}

func newRouteRig(t *testing.T) *routeRig {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := &routeRig{
		ctx:    inTenant(t),
		convs:  newFakeConversations(),
		labels: &fakeSessionLabels{labels: map[ids.SessionID]SessionLabel{}},
		md:     &fakeMarkdown{},
		routes: map[string]Route{},
	}
	routes, err := conversationRoutes(conversationConfig{Conversations: r.convs, Labels: r.labels, Markdown: r.md})
	if err != nil {
		t.Fatalf("conversationRoutes: %v", err)
	}
	for _, route := range routes {
		r.routes[route.Operation.Descriptor().ID] = route
	}
	r.conv = mustCreate(t, r.ctx, r.convs, "rig-conv", "project-a")
	return r
}

// do serves one request of the operation op on a gin engine. path is the
// request path below the API root; body is empty for no body.
func (r *routeRig) do(t *testing.T, ctx context.Context, op, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	route, ok := r.routes[op]
	if !ok {
		t.Fatalf("no route %s", op)
	}
	d := route.Operation.Descriptor()
	e := gin.New()
	e.Handle(d.Method, d.Path, route.Handler)
	req := httptest.NewRequest(d.Method, path, strings.NewReader(body)).WithContext(ctx)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func (r *routeRig) messages() string { return "/conversations/" + string(r.conv) + "/messages" }

func problemOf(t *testing.T, rec *httptest.ResponseRecorder) (string, int) {
	t.Helper()
	var p struct {
		Type   string `json:"type"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body.String(), err)
	}
	return p.Type, p.Status
}

func TestConversationRoutesRegister(t *testing.T) {
	r := newRouteRig(t)
	var routes []Route
	for _, route := range r.routes {
		routes = append(routes, route)
	}
	var rs Routes
	if err := rs.Add(routes...); err != nil {
		t.Fatalf("Routes.Add: %v", err)
	}
	want := map[string][2]string{
		OpConversationCreate:  {http.MethodPost, PathConversations},
		OpConversationEarlier: {http.MethodGet, PathConversationMessages},
		OpConversationSay:     {http.MethodPost, PathConversationMessages},
		OpConversationDiscard: {http.MethodPost, PathConversationDiscard},
	}
	if len(rs.All()) != len(want) {
		t.Fatalf("%d routes, want %d", len(rs.All()), len(want))
	}
	for _, route := range rs.All() {
		d := route.Operation.Descriptor()
		w, ok := want[d.ID]
		if !ok || d.Method != w[0] || d.Path != w[1] {
			t.Errorf("route %s %s %s, want %v", d.ID, d.Method, d.Path, w)
		}
		if d.Tool != nil {
			t.Errorf("%s is exported as a tool", d.ID)
		}
	}
	if _, err := conversationRoutes(conversationConfig{}); err == nil {
		t.Error("conversationRoutes accepted an empty configuration")
	}
}

// keyPaths returns the path of every member in a JSON document; the members of
// all elements of an array share one path.
func keyPaths(t *testing.T, raw []byte) map[string]bool {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	var walk func(p string, v any)
	walk = func(p string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				out[p+"."+k] = true
				walk(p+"."+k, c)
			}
		case []any:
			for _, c := range x {
				walk(p+"[]", c)
			}
		}
	}
	walk("", v)
	return out
}

func TestConversationRoutesMatchFixtures(t *testing.T) {
	paths, err := filepath.Glob("testdata/http/*.json")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, p := range paths {
		name := strings.TrimSuffix(filepath.Base(p), ".json")
		t.Run(name, func(t *testing.T) {
			op, rest, _ := strings.Cut(name, ".")
			code, _, isProblem := strings.Cut(rest, "-")
			status, _ := strconv.Atoi(code)
			var file struct {
				Request  json.RawMessage `json:"request"`
				Response json.RawMessage `json:"response"`
			}
			if err := strictDecode(readFixture(t, p), &file); err != nil {
				t.Fatal(err)
			}
			r := newRouteRig(t)
			path := "/conversations/" + string(r.conv) + "/messages"
			body := string(file.Request)
			if body == "null" {
				body = ""
			}
			switch rest {
			case "200":
				switch op {
				case OpConversationCreate:
					path = "/conversations"
				case OpConversationDiscard:
					path = "/conversations/" + string(r.conv) + "/discard"
				case OpConversationEarlier:
					r.convs.addEntry(r.conv, Entry{Kind: EntryUser, Text: "a", Settled: true, User: &UserWords{Key: "k-0001", Delivery: DeliveryDelivered}})
					r.convs.addEntry(r.conv, Entry{Kind: EntryReply, Text: "b", Settled: true, Reply: &ReplyRun{Run: "run-101"}})
					r.convs.addEntry(r.conv, Entry{Kind: EntryUser, Text: "c", Settled: true, User: &UserWords{Key: "k-0002", Delivery: DeliveryDelivered, FromConversation: "conv-3"}})
					path += "?before=4"
				}
			case "422-project-not-registered":
				path = "/conversations"
				r.convs.failNext("Create", ErrProjectNotRegistered)
			case "404-conversation-not-found":
				path = "/conversations/" + string(ids.New[ids.ConversationID]()) + "/messages"
			case "409-conversation-discarded":
				if _, err := r.convs.Discard(r.ctx, r.conv, "k-disc-1"); err != nil {
					t.Fatal(err)
				}
			}
			rec := r.do(t, r.ctx, op, path, body)
			if rec.Code != status {
				t.Fatalf("status %d, want %d; body %s", rec.Code, status, rec.Body)
			}
			if isProblem {
				var want, got struct {
					Type   string `json:"type"`
					Status int    `json:"status"`
				}
				if err := json.Unmarshal(file.Response, &want); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Errorf("problem %+v, want %+v", got, want)
				}
				return
			}
			if err := strictDecode(rec.Body.Bytes(), reflect.New(httpOps[op].resp).Interface()); err != nil {
				t.Fatalf("body %s: %v", rec.Body, err)
			}
			wantKeys, gotKeys := keyPaths(t, file.Response), keyPaths(t, rec.Body.Bytes())
			for k := range wantKeys {
				if !gotKeys[k] {
					t.Errorf("member %s of the fixture is missing from %s", k, rec.Body)
				}
			}
			for k := range gotKeys {
				if !wantKeys[k] {
					t.Errorf("member %s is not in the fixture", k)
				}
			}
		})
	}
}

func TestConversationRoutesMapErrors(t *testing.T) {
	r := newRouteRig(t)
	messages := r.messages()
	discard := "/conversations/" + string(r.conv) + "/discard"
	say := `{"key":"k-err","text":"hi"}`
	cases := []struct {
		name, op, fake, path, body string
		err                        error
		status                     int
		problem                    string
	}{
		{"not found", OpConversationSay, "Say", messages, say, ErrConversationNotFound, 404, ProblemConversationNotFound},
		{"discarded", OpConversationSay, "Say", messages, say, ErrConversationDiscarded, 409, ProblemConversationDiscarded},
		{"project", OpConversationCreate, "Create", "/conversations", `{"key":"k-err","project":"p"}`, ErrProjectNotRegistered, 422, ProblemProjectNotRegistered},
		{"invalid", OpConversationDiscard, "Discard", discard, `{"key":"k-err"}`, ErrInvalidRequest, 422, ProblemInvalidRequest},
		{"wrapped", OpConversationSay, "Say", messages, say, errors.Join(errors.New("context"), ErrConversationNotFound), 404, ProblemConversationNotFound},
		{"earlier not found", OpConversationEarlier, "ReadEntries", messages + "?before=3", "", ErrConversationNotFound, 404, ProblemConversationNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r.convs.failNext(c.fake, c.err)
			rec := r.do(t, r.ctx, c.op, c.path, c.body)
			typ, status := problemOf(t, rec)
			if rec.Code != c.status || status != c.status || typ != c.problem {
				t.Errorf("got %d %d %q, want %d %q; body %s", rec.Code, status, typ, c.status, c.problem, rec.Body)
			}
		})
	}

	t.Run("other error", func(t *testing.T) {
		r.convs.failNext("Say", errors.New("dial tcp 10.1.2.3:5432 secret-detail"))
		rec := r.do(t, r.ctx, OpConversationSay, messages, say)
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("status %d, want 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret-detail") || strings.Contains(rec.Body.String(), "10.1.2.3") {
			t.Errorf("the error text is in the body: %s", rec.Body)
		}
	})
	t.Run("no tenant", func(t *testing.T) {
		rec := r.do(t, context.Background(), OpConversationSay, messages, say)
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("status %d, want 500; body %s", rec.Code, rec.Body)
		}
	})
	t.Run("not an identifier", func(t *testing.T) {
		rec := r.do(t, r.ctx, OpConversationSay, "/conversations/x%20y/messages", say)
		if typ, _ := problemOf(t, rec); rec.Code != 422 || typ != ProblemInvalidRequest {
			t.Errorf("got %d %q, want 422 %q", rec.Code, typ, ProblemInvalidRequest)
		}
	})
}

// TestConversationRoutesFailureText checks that the error a handler returns
// for a failure without a problem type has a fixed text and unwraps to the
// cause: speed writes that error's text into its log.
func TestConversationRoutesFailureText(t *testing.T) {
	r := newRouteRig(t)
	h := conversationHandlers{conversationConfig{Conversations: r.convs, Labels: r.labels, Markdown: r.md}}
	r.convs.addEntry(r.conv, Entry{Kind: EntryTell, Tell: &Tell{Session: "s-1"}})
	id, cause := string(r.conv), errors.New("dial tcp 10.1.2.3:5432 secret-detail")
	cases := []struct {
		name string
		fail func()
		call func() error
	}{
		{"create", func() { r.convs.failNext("Create", cause) }, func() error { _, err := h.create(r.ctx, createIn{Key: "k-f"}); return err }},
		{"earlier", func() { r.convs.failNext("ReadEntries", cause) }, func() error { _, err := h.earlier(r.ctx, earlierIn{ID: id, Before: 9}); return err }},
		{"earlier labels", func() { r.labels.setFail(cause) }, func() error { _, err := h.earlier(r.ctx, earlierIn{ID: id, Before: 9}); return err }},
		{"say", func() { r.convs.failNext("Say", cause) }, func() error { _, err := h.say(r.ctx, sayIn{ID: id, Key: "k-f", Text: "hi"}); return err }},
		{"discard", func() { r.convs.failNext("Discard", cause) }, func() error { _, err := h.discard(r.ctx, discardIn{ID: id, Key: "k-f"}); return err }},
	}
	for _, c := range cases {
		c.fail()
		err := c.call()
		r.labels.setFail(nil)
		if !errors.Is(err, cause) || strings.Contains(err.Error(), "secret-detail") {
			t.Errorf("%s: err %v, want a fixed text that unwraps to the cause", c.name, err)
		}
	}
}

func TestConversationSayRepeatSafe(t *testing.T) {
	r := newRouteRig(t)
	decode := func(rec *httptest.ResponseRecorder, into any) {
		t.Helper()
		if rec.Code != 200 {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
		if err := strictDecode(rec.Body.Bytes(), into); err != nil {
			t.Fatal(err)
		}
	}

	var a, b SaidEntry
	body := `{"key":"k-say-1","text":"hello"}`
	decode(r.do(t, r.ctx, OpConversationSay, r.messages(), body), &a)
	decode(r.do(t, r.ctx, OpConversationSay, r.messages(), body), &b)
	if a.Entry.No != b.Entry.No || a.Entry.No == 0 {
		t.Errorf("entry numbers %d and %d, want the same", a.Entry.No, b.Entry.No)
	}
	page, err := r.convs.ReadEntries(r.ctx, nil, r.conv, EntryRange{Tail: true, Limit: 10})
	if err != nil || len(page.Entries) != 1 {
		t.Errorf("%d entries, err %v; want one", len(page.Entries), err)
	}

	var c1, c2 CreatedConversation
	decode(r.do(t, r.ctx, OpConversationCreate, "/conversations", `{"key":"k-create-x","project":"project-a"}`), &c1)
	decode(r.do(t, r.ctx, OpConversationCreate, "/conversations", `{"key":"k-create-x","project":"project-a"}`), &c2)
	if c1.ID == "" || c1.ID != c2.ID {
		t.Errorf("created %q and %q, want the same", c1.ID, c2.ID)
	}
	if list, err := r.convs.List(r.ctx, nil, ""); err != nil || len(list) != 2 {
		t.Errorf("%d conversations, err %v; want 2 (the rig's and one created)", len(list), err)
	}

	var d1, d2 DiscardedConversation
	path := "/conversations/" + string(c1.ID) + "/discard"
	decode(r.do(t, r.ctx, OpConversationDiscard, path, `{"key":"k-disc-x"}`), &d1)
	decode(r.do(t, r.ctx, OpConversationDiscard, path, `{"key":"k-disc-x"}`), &d2)
	if d1 != d2 || d1.State != StateDiscarded {
		t.Errorf("states %v and %v, want both discarded", d1, d2)
	}
}

func TestConversationEarlierRange(t *testing.T) {
	r := newRouteRig(t)
	for i := 1; i <= 120; i++ {
		if i%2 == 0 {
			r.convs.addEntry(r.conv, Entry{Kind: EntryReply, Text: "reply " + strconv.Itoa(i), Settled: true, Reply: &ReplyRun{Run: ids.New[ids.RunID]()}})
		} else {
			r.convs.addEntry(r.conv, Entry{Kind: EntryUser, Text: "user " + strconv.Itoa(i), Settled: true, User: &UserWords{Key: ids.IdempotencyKey("k-" + strconv.Itoa(i)), Delivery: DeliveryDelivered}})
		}
	}
	setup := len(r.convs.calls())

	rec := r.do(t, r.ctx, OpConversationEarlier, r.messages()+"?before=100", "")
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var got EarlierEntries
	if err := strictDecode(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != EarlierEntriesLimit || got.Entries[0].No != 50 || got.Entries[len(got.Entries)-1].No != 99 || !got.Earlier {
		t.Errorf("entries %d (%d..%d) earlier %v, want 50 (50..99) earlier true",
			len(got.Entries), got.Entries[0].No, got.Entries[len(got.Entries)-1].No, got.Earlier)
	}
	for _, e := range got.Entries {
		if e.Kind == EntryReply && (e.HTML != HTML("<p>reply "+strconv.Itoa(int(e.No))+"</p>") || e.Text != "") {
			t.Errorf("reply %d: html %q text %q, want rendered", e.No, e.HTML, e.Text)
		}
		if e.Kind == EntryUser && (e.Text != "user "+strconv.Itoa(int(e.No)) || e.HTML != "") {
			t.Errorf("user %d: html %q text %q, want plain", e.No, e.HTML, e.Text)
		}
	}
	calls := r.convs.calls()[setup:]
	if len(calls) != 1 || calls[0].Method != "ReadEntries" || !calls[0].NilTx {
		t.Errorf("calls %+v, want one ReadEntries with a nil tx", calls)
	}

	low := r.do(t, r.ctx, OpConversationEarlier, r.messages()+"?before=3", "")
	var few EarlierEntries
	if err := strictDecode(low.Body.Bytes(), &few); err != nil || len(few.Entries) != 2 || few.Earlier {
		t.Errorf("before=3: %s (err %v), want entries 1 and 2, earlier false", low.Body, err)
	}

	for _, q := range []string{"", "?before=0", "?before=-4"} {
		bad := r.do(t, r.ctx, OpConversationEarlier, r.messages()+q, "")
		if typ, _ := problemOf(t, bad); bad.Code != 422 || typ != ProblemInvalidRequest {
			t.Errorf("query %q: %d %q, want 422 %q", q, bad.Code, typ, ProblemInvalidRequest)
		}
	}
	rec = r.do(t, r.ctx, OpConversationEarlier, r.messages()+"?before=x", "")
	if rec.Code != 400 {
		t.Errorf("before=x: status %d, want 400", rec.Code)
	}
}
