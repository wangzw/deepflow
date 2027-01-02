//go:build browser

package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	nethttp "net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// realIDs gives each project and conversation id of the event fixtures the
// fixed UUID that stands for it on the real stream, whose route accepts only
// UUIDs.
var realIDs = map[string]string{
	"project-a": "a0000000-0000-4000-8000-00000000000a",
	"project-b": "b0000000-0000-4000-8000-00000000000b",
	"conv-3":    "c0000000-0000-4000-8000-000000000003",
	"conv-5":    "c0000000-0000-4000-8000-000000000005",
	"conv-7":    "c0000000-0000-4000-8000-000000000007",
	"conv-9":    "c0000000-0000-4000-8000-000000000009",
	"conv-11":   "c0000000-0000-4000-8000-000000000011",
}

// RealPingInterval is how long a connection of the stream stays quiet before
// it sends ping.
const RealPingInterval = pingInterval

// RealStream is the dashboard's event stream, newStream over the doubles of a
// streamRig whose snapshots carry PageVersion(), served in the tenant
// "t_acme" to the browser tests of package dashboard_test. Every request is
// held until Admit lets it through. Its methods fail the test on any error
// and are meant for the test goroutine.
type RealStream struct {
	t       *testing.T
	rig     *streamRig
	dir     string
	handler nethttp.Handler

	mu       sync.Mutex
	requests []*realRequest
	changed  signal
}

// realRequest is one request for the stream; its flags and events, the names
// of the events flushed to it in order, are guarded by RealStream.mu.
type realRequest struct {
	query    url.Values
	admit    chan struct{}
	cancel   context.CancelFunc
	admitted bool
	events   []string
	done     bool
}

func (r *realRequest) flushed(name string) int {
	n := 0
	for _, e := range r.events {
		if e == name {
			n++
		}
	}
	return n
}

// NewRealStream returns the stream with every block at its zero value and no
// conversation.
func NewRealStream(t *testing.T) *RealStream {
	t.Helper()
	rig := newStreamRig(t)
	rig.cfg.PageVersion = PageVersion()
	st, err := newStream(rig.cfg)
	if err != nil {
		t.Fatalf("newStream: %v", err)
	}
	s := &RealStream{t: t, rig: rig, dir: t.TempDir()}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(s.hold)
	engine.GET("/"+APIPrefix+"/"+APIVersion+PathStream, st.route().Handler)
	s.handler = engine
	return s
}

// Handler serves the stream at its path under /api/v1; a request returns once
// its context is done.
func (s *RealStream) Handler() nethttp.Handler { return s.handler }

// hold records the request and holds it until Admit or the end of its
// context, then serves it in the tenant with a context Drop cancels.
func (s *RealStream) hold(c *gin.Context) {
	ctx, cancel := context.WithCancel(tenanttest.Enter(s.t, c.Request.Context(), "t_acme"))
	defer cancel()
	r := &realRequest{query: c.Request.URL.Query(), admit: make(chan struct{}), cancel: cancel}
	s.update(func() { s.requests = append(s.requests, r) })
	defer s.update(func() { r.done = true })
	select {
	case <-r.admit:
	case <-ctx.Done():
		c.Abort()
		return
	}
	c.Request = c.Request.WithContext(ctx)
	c.Writer = &flushWatch{ResponseWriter: c.Writer, s: s, r: r}
	c.Next()
}

func (s *RealStream) update(change func()) {
	s.mu.Lock()
	change()
	s.mu.Unlock()
	s.changed.fire()
}

// await fails the test unless cond, called with the lock held, holds within
// testGuard.
func (s *RealStream) await(what string, cond func() bool) {
	s.t.Helper()
	awaitSignal(s.t, &s.changed, what, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return cond()
	})
}

func (s *RealStream) newest() *realRequest {
	if len(s.requests) == 0 {
		return nil
	}
	return s.requests[len(s.requests)-1]
}

// Script scripts every reader with its block of the snapshot fixture, a path
// under testdata/events, and adds the fixture's conversation to the feeds,
// after replacing each whole string value that is a project or conversation
// id of the fixtures by the UUID ID gives it. Every later snapshot is the
// fixture's, with the project of its request and PageVersion().
func (s *RealStream) Script(fixture string) {
	s.t.Helper()
	values := decodeEventFixture(s.t, s.rewrite(fixture))
	snap, ok := values[0].(*SnapshotEvent)
	if !ok {
		s.t.Fatalf("%s is not a snapshot", fixture)
	}
	for _, v := range values[1:] {
		if b, ok := v.(BlockValue); ok {
			s.rig.readers[b.Block()].script(b, nil)
		}
	}
	if snap.Conversation != nil {
		s.rig.feeds.add(*snap.Conversation)
	}
}

// rewrite writes the fixture with its ids replaced into the stream's
// temporary directory and returns the path of the copy.
func (s *RealStream) rewrite(fixture string) string {
	s.t.Helper()
	dec := json.NewDecoder(bytes.NewReader(readFixture(s.t, filepath.Join("testdata", "events", filepath.FromSlash(fixture)))))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		s.t.Fatalf("%s: %v", fixture, err)
	}
	out, err := json.Marshal(withRealIDs(v))
	if err != nil {
		s.t.Fatalf("%s: %v", fixture, err)
	}
	path := filepath.Join(s.dir, filepath.FromSlash(fixture))
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		s.t.Fatal(err)
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		s.t.Fatal(err)
	}
	return path
}

// withRealIDs replaces, in a decoded JSON value, every string value that is a
// key of realIDs; object keys and longer strings stay.
func withRealIDs(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for k, e := range v {
			v[k] = withRealIDs(e)
		}
	case []any:
		for i, e := range v {
			v[i] = withRealIDs(e)
		}
	case string:
		if id, ok := realIDs[v]; ok {
			return id
		}
	}
	return v
}

// ID returns the UUID that stands for a project or conversation id of the
// fixtures on the stream; the empty id stays empty. Any other id fails the
// test.
func (s *RealStream) ID(fixtureID string) string {
	s.t.Helper()
	if fixtureID == "" {
		return ""
	}
	id, ok := realIDs[fixtureID]
	if !ok {
		s.t.Fatalf("no UUID stands for the fixture id %q", fixtureID)
	}
	return id
}

// Attempts returns the query of every request for the stream so far, in
// order of arrival.
func (s *RealStream) Attempts() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]url.Values, len(s.requests))
	for i, r := range s.requests {
		out[i] = r.query
	}
	return out
}

// WaitAttempts waits until at least n requests for the stream have arrived
// and returns their queries.
func (s *RealStream) WaitAttempts(n int) []url.Values {
	s.t.Helper()
	s.await(fmt.Sprintf("%d stream requests", n), func() bool { return len(s.requests) >= n })
	return s.Attempts()
}

// Held reports whether the newest request is held, waiting for Admit.
func (s *RealStream) Held() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.newest()
	return r != nil && !r.admitted
}

// Admit lets the newest request, which must be held, through to the stream
// and waits until its snapshot has been flushed.
func (s *RealStream) Admit() {
	s.t.Helper()
	s.mu.Lock()
	r := s.newest()
	held := r != nil && !r.admitted
	if held {
		r.admitted = true
	}
	s.mu.Unlock()
	if !held {
		s.t.Fatal("Admit: the newest stream request is not held")
	}
	close(r.admit)
	var first string
	s.await("the snapshot of the admitted stream request", func() bool {
		if len(r.events) > 0 {
			first = r.events[0]
		}
		return len(r.events) > 0 || r.done
	})
	switch first {
	case "snapshot":
	case "":
		s.t.Fatal("the admitted stream request ended before its snapshot was flushed")
	default:
		s.t.Fatalf("the first event flushed to the admitted stream request is %q, want a snapshot", first)
	}
}

// Drop ends the newest request, which must have been admitted, from the
// server's side and waits until its handler has returned.
func (s *RealStream) Drop() {
	s.t.Helper()
	r := s.served("Drop")
	r.cancel()
	s.await("the end of the dropped stream request", func() bool { return r.done })
}

// Push makes the service produce the event of the fixture, a path under
// testdata/events whose ids are replaced as Script replaces them, on the
// newest request, which must have been admitted, and waits until that event
// has been flushed. For an update, the manual clock is first set forward so
// that the hub reads at the fixture's now, unless it is already later; the
// reader of each block the fixture carries is scripted with it and the first
// source of that block is bumped; the update must change a block, and may
// carry neither usage, which the hub throttles, nor conversations, which
// follows intake. A message or reply is queued on the feed of its
// conversation, which Script must have added, and intake is bumped. Then the
// manual clock steps over the coalescing windows this arms: the hub's and,
// for a message or reply, the connection's.
func (s *RealStream) Push(fixture string) {
	s.t.Helper()
	values := decodeEventFixture(s.t, s.rewrite(fixture))
	var bump []Source
	windows := 1
	switch e := values[0].(type) {
	case *UpdateEvent:
		if at := e.Now.Add(-coalesceWindow); at.After(s.rig.clock.Now()) {
			s.rig.clock.Set(at)
		}
		for _, v := range values[1:] {
			b, ok := v.(BlockValue)
			if !ok {
				continue
			}
			n := b.Block()
			if n == BlockUsage || n == BlockConversations {
				s.t.Fatalf("Push: %s carries the %s block", fixture, n)
			}
			s.rig.readers[n].script(b, nil)
			if src := SourcesOf(n)[0]; !slices.Contains(bump, src) {
				bump = append(bump, src)
			}
		}
	case *MessageEvent:
		s.queue(fixture, e.Conversation, e)
		bump, windows = []Source{SourceIntake}, 2
	case *ReplyEvent:
		s.queue(fixture, e.Conversation, e)
		bump, windows = []Source{SourceIntake}, 2
	default:
		s.t.Fatalf("Push: %s is neither an update, a message nor a reply", fixture)
	}
	name := values[0].(Event).EventName()
	r := s.served("Push")
	before := s.flushedTo(r, name)
	for _, src := range bump {
		s.rig.seqs[src].Bump()
	}
	s.awaitArmed(coalesceWindow, windows, "coalescing windows")
	s.rig.clock.Advance(coalesceWindow)
	s.awaitFlushed(r, name, before, fmt.Sprintf("the %s event of %s", name, fixture))
}

// Ping makes the newest request, which must have been admitted, send a ping:
// once its ping timer is due RealPingInterval from the manual clock's
// reading, the clock advances by that interval, and Ping waits until the
// ping has been flushed.
func (s *RealStream) Ping() {
	s.t.Helper()
	r := s.served("Ping")
	s.awaitArmed(pingInterval, 1, "ping timers")
	before := s.flushedTo(r, "ping")
	s.rig.clock.Advance(pingInterval)
	s.awaitFlushed(r, "ping", before, "a ping")
}

// served returns the newest request and fails the test for method unless it
// has been admitted.
func (s *RealStream) served(method string) *realRequest {
	s.t.Helper()
	s.mu.Lock()
	r := s.newest()
	admitted := r != nil && r.admitted
	s.mu.Unlock()
	if !admitted {
		s.t.Fatalf("%s: the newest stream request was not admitted", method)
	}
	return r
}

// flushedTo returns how many events named name have been flushed to r.
func (s *RealStream) flushedTo(r *realRequest, name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return r.flushed(name)
}

// awaitFlushed waits until more than before events named name have been
// flushed to r and fails the test when r ends first; what names the awaited
// event in the test's failure.
func (s *RealStream) awaitFlushed(r *realRequest, name string, before int, what string) {
	s.t.Helper()
	var after int
	s.await(what, func() bool {
		after = r.flushed(name)
		return after > before || r.done
	})
	if after == before {
		s.t.Fatalf("the stream request ended before %s was flushed", what)
	}
}

// queue adds e to the feed the conversation's Open returns.
func (s *RealStream) queue(fixture string, conv ids.ConversationID, e Event) {
	s.t.Helper()
	f := s.rig.feeds
	f.mu.Lock()
	feed := f.feeds[conv]
	f.mu.Unlock()
	if feed == nil {
		s.t.Fatalf("Push: %s is of the conversation %s, which no script added", fixture, conv)
	}
	feed.queue(e)
}

// awaitArmed waits until n timers of the manual clock are due d from its
// reading; what names them in the test's failure. The clock offers no
// notification, so the wait checks it every millisecond.
func (s *RealStream) awaitArmed(d time.Duration, n int, what string) {
	s.t.Helper()
	clk := s.rig.clock
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		due := clk.Now().Add(d)
		armed := 0
		for _, deadline := range clk.Deadlines() {
			if deadline.Equal(due) {
				armed++
			}
		}
		if armed == n {
			return
		}
		select {
		case <-tick.C:
		case <-guard.C:
			s.t.Fatalf("timed out waiting for %d %s; %d are armed", n, what, armed)
		}
	}
}

// flushWatch is the response writer of an admitted request. It notes the
// name of each event written, speed's SSEWriter writing an event in one call,
// and its FlushError flushes past gin's writer, whose Flush reports no error,
// as that writer does, then adds the names noted since the last flush to the
// request's events. Through Unwrap, speed sets the write deadline on the
// net/http response.
type flushWatch struct {
	gin.ResponseWriter
	s       *RealStream
	r       *realRequest
	written []string
}

func (w *flushWatch) Unwrap() nethttp.ResponseWriter { return w.ResponseWriter }

func (w *flushWatch) Write(b []byte) (int, error) {
	w.note(string(b))
	return w.ResponseWriter.Write(b)
}

func (w *flushWatch) WriteString(text string) (int, error) {
	w.note(text)
	return w.ResponseWriter.WriteString(text)
}

func (w *flushWatch) note(text string) {
	if rest, ok := strings.CutPrefix(text, "event: "); ok {
		name, _, _ := strings.Cut(rest, "\n")
		w.written = append(w.written, name)
	}
}

func (w *flushWatch) FlushError() error {
	var below nethttp.ResponseWriter = w.ResponseWriter
	if u, ok := below.(interface{ Unwrap() nethttp.ResponseWriter }); ok {
		below = u.Unwrap()
	}
	err := nethttp.NewResponseController(below).Flush()
	if err == nil && len(w.written) > 0 {
		names := w.written
		w.written = nil
		w.s.update(func() { w.r.events = append(w.r.events, names...) })
	}
	return err
}
