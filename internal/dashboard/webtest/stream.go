//go:build browser

package webtest

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"
)

// streamPath is where the page opens its event stream.
const streamPath = "/api/v1/dashboard/stream"

// Stream is a scripted server of the dashboard's event stream: it accepts or
// refuses each connection attempt as the test says and writes the events the
// test sends to the connection that is open. A new connection ends the one
// before it. Its methods fail the test on any error; they are meant for the
// test goroutine.
type Stream struct {
	t        testing.TB
	testdata fs.FS

	mu       sync.Mutex
	attempts []url.Values
	refuse   int
	status   int
	open     *streamConn
}

type streamConn struct {
	frames chan streamFrame
	stop   chan struct{}
	done   chan struct{}
	once   sync.Once
}

type streamFrame struct {
	data    []byte
	written chan error
}

func newStream(t testing.TB, testdata fs.FS) *Stream {
	return &Stream{t: t, testdata: testdata}
}

func (c *streamConn) end() { c.once.Do(func() { close(c.stop) }) }

func (s *Stream) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.attempts = append(s.attempts, r.URL.Query())
	if s.refuse > 0 {
		s.refuse--
		status := s.status
		s.mu.Unlock()
		http.Error(w, http.StatusText(status), status)
		return
	}
	c := &streamConn{frames: make(chan streamFrame), stop: make(chan struct{}), done: make(chan struct{})}
	before := s.open
	s.open = c
	s.mu.Unlock()
	if before != nil {
		before.end()
	}
	defer func() {
		s.mu.Lock()
		if s.open == c {
			s.open = nil
		}
		s.mu.Unlock()
		close(c.done)
	}()

	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}
	for {
		select {
		case f := <-c.frames:
			_, err := w.Write(f.data)
			if err == nil {
				err = rc.Flush()
			}
			f.written <- err
			if err != nil {
				return
			}
		case <-c.stop:
			return
		case <-r.Context().Done():
			return
		}
	}
}

// Send writes the event of fixture, a path under testdata/events, to the open
// connection, waiting for one to be open, and returns once it is written.
func (s *Stream) Send(fixture string) {
	s.t.Helper()
	raw, err := fs.ReadFile(s.testdata, "events/"+fixture)
	if err != nil {
		s.t.Fatalf("webtest: reading the event fixture: %v", err)
	}
	var ev struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil || ev.Event == "" {
		s.t.Fatalf("webtest: event fixture %s is not {event, data}: %v", fixture, err)
	}
	s.write(ev.Event, ev.Data)
}

// SendEvent writes the event name with data as its JSON to the open
// connection, waiting for one to be open, and returns once it is written.
func (s *Stream) SendEvent(name string, data any) {
	s.t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		s.t.Fatalf("webtest: encoding the %s event: %v", name, err)
	}
	s.write(name, raw)
}

func (s *Stream) write(name string, data []byte) {
	s.t.Helper()
	var line bytes.Buffer
	if err := json.Compact(&line, data); err != nil {
		s.t.Fatalf("webtest: the data of the %s event is not JSON: %v", name, err)
	}
	c := s.waitOpen()
	f := streamFrame{data: []byte("event: " + name + "\ndata: " + line.String() + "\n\n"), written: make(chan error, 1)}
	select {
	case c.frames <- f:
	case <-c.done:
		s.t.Fatalf("webtest: the connection closed before the %s event was written", name)
	}
	if err := <-f.written; err != nil {
		s.t.Fatalf("webtest: writing the %s event: %v", name, err)
	}
}

func (s *Stream) waitOpen() *streamConn {
	s.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		s.mu.Lock()
		c := s.open
		s.mu.Unlock()
		if c != nil {
			return c
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("webtest: no stream connection was open within %v", waitLimit)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Drop ends the open connection and returns once the server has closed it;
// no open connection fails the test.
func (s *Stream) Drop() {
	s.t.Helper()
	s.mu.Lock()
	c := s.open
	s.mu.Unlock()
	if c == nil {
		s.t.Fatal("webtest: Drop: no stream connection is open")
	}
	c.end()
	<-c.done
}

// Refuse answers the next n connection attempts with status.
func (s *Stream) Refuse(n, status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse, s.status = n, status
}

// Attempts returns the query of every connection attempt so far, in order.
func (s *Stream) Attempts() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]url.Values(nil), s.attempts...)
}

// WaitAttempts waits until at least n connection attempts were made and
// returns their queries.
func (s *Stream) WaitAttempts(n int) []url.Values {
	s.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		if a := s.Attempts(); len(a) >= n {
			return a
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("webtest: %d connection attempts within %v, want %d", len(s.Attempts()), waitLimit, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// close ends the open connection so that the server can shut down.
func (s *Stream) close() {
	s.mu.Lock()
	c := s.open
	s.mu.Unlock()
	if c != nil {
		c.end()
	}
}
