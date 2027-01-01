package reads

import (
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

// fakeTransport is a scripted Transport. It answers each request with the
// reply scripted for its method, path and exact query, records every call,
// and fails the test on a request that has no reply.
type fakeTransport struct {
	t       *testing.T
	mu      sync.Mutex
	replies map[string]fakeReply
	calls   []string
}

type fakeReply struct {
	status int
	body   []byte
	err    error
}

var _ Transport = (*fakeTransport)(nil)

func newFake(t *testing.T) *fakeTransport {
	t.Helper()
	return &fakeTransport{t: t, replies: map[string]fakeReply{}}
}

// requestKey is "GET <path>", followed by "?<query>" when the query has
// values; query values are encoded in key order.
func requestKey(path string, query url.Values) string {
	k := http.MethodGet + " " + path
	if q := query.Encode(); q != "" {
		k += "?" + q
	}
	return k
}

// reply scripts the answer to GET path with exactly query, replacing an
// earlier script for the same request.
func (f *fakeTransport) reply(path string, query url.Values, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replies[requestKey(path, query)] = fakeReply{status: status, body: body}
}

// replyFile scripts a 200 reply whose body is testdata/<name>.json.
func (f *fakeTransport) replyFile(path string, query url.Values, name string) {
	f.t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", name+".json"))
	if err != nil {
		f.t.Fatalf("read testdata %s: %v", name, err)
	}
	f.reply(path, query, http.StatusOK, body)
}

// replyJSON scripts a 200 reply whose body is v encoded as JSON.
func (f *fakeTransport) replyJSON(path string, query url.Values, v any) {
	f.t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		f.t.Fatalf("encode reply for %s: %v", path, err)
	}
	f.reply(path, query, http.StatusOK, body)
}

// fail scripts a failure: status is the HTTP status of the reply, 0 when none
// arrived, and err the error the transport returns.
func (f *fakeTransport) fail(path string, query url.Values, status int, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replies[requestKey(path, query)] = fakeReply{status: status, err: err}
}

func (f *fakeTransport) Get(_ context.Context, path string, query url.Values, conditional bool) (int, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := requestKey(path, query)
	call := key
	if conditional {
		call += " (conditional)"
	}
	f.calls = append(f.calls, call)
	r, ok := f.replies[key]
	if !ok {
		f.t.Errorf("unscripted request %s", call)
		return 0, nil, errors.New("fake transport: unscripted request")
	}
	return r.status, r.body, r.err
}

// requests returns the calls made so far, in order, each as its request key
// with " (conditional)" appended for a conditional call.
func (f *fakeTransport) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// wantRequests fails the test unless the calls made so far are exactly want,
// in the form requests returns.
func wantRequests(t *testing.T, f *fakeTransport, want ...string) {
	t.Helper()
	if got := f.requests(); !slices.Equal(got, want) {
		t.Errorf("requests = %q; want %q", got, want)
	}
}

// values builds a query from name and value pairs.
func values(pairs ...string) url.Values {
	q := url.Values{}
	for i := 0; i+1 < len(pairs); i += 2 {
		q.Add(pairs[i], pairs[i+1])
	}
	return q
}

// The failures a real transport returns, for scripting with fail.
var (
	errNotFound     = fmt.Errorf("transport: GET: HTTP 404: %w", external.ErrNotFound)
	errUnreachable  = fmt.Errorf("transport: GET: connection reset: %w", external.ErrUnreachable)
	errRateLimited  = fmt.Errorf("transport: GET: %w", &external.RateLimitError{})
	errTokenInvalid = fmt.Errorf("transport: GET: %w", &external.TokenError{Failure: external.TokenRejected})
	errRejected     = fmt.Errorf("transport: GET: HTTP 403: %w", &external.RejectedError{Text: "Resource not accessible by integration"})
)
