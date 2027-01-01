package writes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

// fakeTransport is a scripted Transport. Replies are set per method, path and
// query; each call takes the next reply of its key, and the last one repeats.
// Every call is recorded. A call without a reply, a conditional Get or a Send
// with method GET fails the test.
type fakeTransport struct {
	t       *testing.T
	mu      sync.Mutex
	replies map[string][]fakeReply
	calls   []fakeCall
}

// fakeReply is one scripted answer of fakeTransport.
type fakeReply struct {
	status int
	body   []byte
	err    error
	hook   func()
}

// fakeCall is one request fakeTransport received.
type fakeCall struct {
	method  string
	path    string
	query   url.Values
	payload any
}

var _ Transport = (*fakeTransport)(nil)

func newFakeTransport(t *testing.T) *fakeTransport {
	return &fakeTransport{t: t, replies: map[string][]fakeReply{}}
}

func fakeKey(method, path string, query url.Values) string {
	return method + " " + path + "?" + query.Encode()
}

// on appends replies to those of method, path and query; query is nil for a
// Send.
func (f *fakeTransport) on(method, path string, query url.Values, replies ...fakeReply) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fakeKey(method, path, query)
	f.replies[key] = append(f.replies[key], replies...)
}

func (f *fakeTransport) Get(_ context.Context, path string, query url.Values, conditional bool) (int, []byte, error) {
	if conditional {
		f.t.Errorf("fake transport: conditional GET %s", path)
	}
	return f.answer(http.MethodGet, path, query, nil)
}

func (f *fakeTransport) Send(_ context.Context, method, path string, payload any) (int, []byte, error) {
	if method == http.MethodGet {
		f.t.Errorf("fake transport: Send with method GET %s", path)
	}
	return f.answer(method, path, nil, payload)
}

func (f *fakeTransport) answer(method, path string, query url.Values, payload any) (int, []byte, error) {
	key := fakeKey(method, path, query)
	f.mu.Lock()
	f.calls = append(f.calls, fakeCall{method: method, path: path, query: cloneValues(query), payload: payload})
	rs := f.replies[key]
	if len(rs) == 0 {
		f.mu.Unlock()
		f.t.Errorf("fake transport: no reply for %s", key)
		return 0, nil, fmt.Errorf("fake transport: no reply for %s", key)
	}
	r := rs[0]
	if len(rs) > 1 {
		f.replies[key] = rs[1:]
	}
	f.mu.Unlock()
	if r.hook != nil {
		r.hook()
	}
	return r.status, slices.Clone(r.body), r.err
}

// recorded returns the calls received so far, in order.
func (f *fakeTransport) recorded() []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// writes returns the recorded calls whose method is not GET.
func (f *fakeTransport) writes() []fakeCall {
	var out []fakeCall
	for _, c := range f.recorded() {
		if c.method != http.MethodGet {
			out = append(out, c)
		}
	}
	return out
}

// object returns the call's payload encoded as JSON and decoded into a map,
// numbers as json.Number; nil for no payload.
func (c fakeCall) object(t *testing.T) map[string]any {
	t.Helper()
	if c.payload == nil {
		return nil
	}
	b, err := json.Marshal(c.payload)
	if err != nil {
		t.Fatalf("encode payload of %s %s: %v", c.method, c.path, err)
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var m map[string]any
	if err := d.Decode(&m); err != nil {
		t.Fatalf("decode payload of %s %s: %v", c.method, c.path, err)
	}
	return m
}

// withHook returns r with f run when r is taken, before it is returned.
func (r fakeReply) withHook(f func()) fakeReply {
	r.hook = f
	return r
}

// reply answers with status and body.
func reply(status int, body string) fakeReply {
	return fakeReply{status: status, body: []byte(body)}
}

// replyJSON answers with status and v encoded as JSON.
func replyJSON(t *testing.T, status int, v any) fakeReply {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode reply: %v", err)
	}
	return fakeReply{status: status, body: b}
}

// replyFile answers with status and the body in testdata/<name>.json.
func replyFile(t *testing.T, status int, name string) fakeReply {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name+".json"))
	if err != nil {
		t.Fatalf("read testdata: %v", err)
	}
	return fakeReply{status: status, body: b}
}

// refusal answers as the transport does for a refusal: status and an error
// wrapping external.ErrRejected whose *external.RejectedError text is text.
func refusal(status int, text string) fakeReply {
	return fakeReply{status: status, err: fmt.Errorf("fake transport: %w", &external.RejectedError{Text: text})}
}

// notFound answers as the transport does for a 404.
func notFound() fakeReply {
	return failure(http.StatusNotFound, fmt.Errorf("fake transport: %w", external.ErrNotFound))
}

// failure answers with status and err.
func failure(status int, err error) fakeReply {
	return fakeReply{status: status, err: err}
}

// values returns the query of the given key and value pairs.
func values(kv ...string) url.Values {
	if len(kv)%2 != 0 {
		panic("values: a key without a value")
	}
	q := url.Values{}
	for i := 0; i < len(kv); i += 2 {
		q.Add(kv[i], kv[i+1])
	}
	return q
}

func cloneValues(q url.Values) url.Values {
	if q == nil {
		return nil
	}
	c := make(url.Values, len(q))
	for k, v := range q {
		c[k] = slices.Clone(v)
	}
	return c
}

// TestFakeTransport checks that the fake answers in the scripted order and
// repeats the last reply, answers refusals and not-found as the transport
// does, runs hooks, loads testdata bodies and records calls with their
// payloads.
func TestFakeTransport(t *testing.T) {
	ctx := context.Background()
	tr := newFakeTransport(t)
	hooked := false
	tr.on(http.MethodGet, "/a", values("x", "1"), reply(http.StatusOK, "first"), reply(http.StatusOK, "last"))
	tr.on(http.MethodGet, "/a", values("x", "2"), notFound())
	tr.on(http.MethodPatch, "/a", nil, refusal(http.StatusUnprocessableEntity, "Update is not a fast forward").withHook(func() { hooked = true }))

	for _, want := range []string{"first", "last", "last"} {
		if status, body, err := tr.Get(ctx, "/a", values("x", "1"), false); status != http.StatusOK || string(body) != want || err != nil {
			t.Errorf("Get = %d, %q, %v; want 200, %q, nil", status, body, err, want)
		}
	}
	if status, _, err := tr.Get(ctx, "/a", values("x", "2"), false); status != http.StatusNotFound || !errors.Is(err, external.ErrNotFound) {
		t.Errorf("Get = %d, %v; want 404 and an error wrapping ErrNotFound", status, err)
	}
	status, _, err := tr.Send(ctx, http.MethodPatch, "/a", map[string]any{"sha": "abc", "force": false, "n": 7})
	var rejected *external.RejectedError
	if status != http.StatusUnprocessableEntity || !errors.As(err, &rejected) || rejected.Text != "Update is not a fast forward" || !hooked {
		t.Errorf("Send = %d, %v, hook run %v; want 422, the refusal's text and the hook run", status, err, hooked)
	}

	if n := len(tr.recorded()); n != 5 {
		t.Errorf("recorded %d calls, want 5", n)
	}
	writes := tr.writes()
	if len(writes) != 1 || writes[0].method != http.MethodPatch || writes[0].path != "/a" {
		t.Fatalf("writes = %+v, want the PATCH only", writes)
	}
	obj := writes[0].object(t)
	if obj["sha"] != "abc" || obj["force"] != false || obj["n"] != json.Number("7") {
		t.Errorf("payload = %v", obj)
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "testdata"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "testdata", "sample.json"), []byte(`{"number": 3}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	if r := replyFile(t, http.StatusCreated, "sample"); r.status != http.StatusCreated || string(r.body) != `{"number": 3}`+"\n" {
		t.Errorf("replyFile = %d, %q", r.status, r.body)
	}
}
