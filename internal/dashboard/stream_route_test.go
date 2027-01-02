package dashboard

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	routeProject      = ids.ProjectID("0b9c7d1e-2f4a-4c53-9a60-5d8e1f3b7a42")
	routeConversation = ids.ConversationID("7e1d5c3a-9b24-4f68-8c0d-2a6b4e9f1d35")
)

// mountStream serves s.route() on a bare gin engine at the API root. Every
// request carries a logger writing JSON records from Debug up to the
// returned buffer, runs in the tenant "t_acme" when withTenant is set, and
// passes through use before the route's handler.
func mountStream(t *testing.T, s *stream, withTenant bool, use ...gin.HandlerFunc) (*httptest.Server, *syncBuffer) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	engine.Use(func(c *gin.Context) {
		c.Request = c.Request.WithContext(log.WithLogger(c.Request.Context(), logger))
		c.Next()
	})
	if withTenant {
		engine.Use(func(c *gin.Context) {
			c.Request = c.Request.WithContext(tenanttest.Enter(t, c.Request.Context(), "t_acme"))
			c.Next()
		})
	}
	engine.Use(use...)
	engine.GET("/"+APIPrefix+"/"+APIVersion+PathStream, s.route().Handler)
	srv := httptest.NewServer(engine)
	t.Cleanup(srv.Close)
	return srv, logs
}

// logRecords decodes the JSON records in logs, one per line.
func logRecords(t *testing.T, logs *syncBuffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(logs.String()) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("decode the log record %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

// recordsAt returns the records of logs at level, "ERROR" for example.
func recordsAt(t *testing.T, logs *syncBuffer, level string) []map[string]any {
	t.Helper()
	return slices.DeleteFunc(logRecords(t, logs), func(r map[string]any) bool { return r["level"] != level })
}

// sseStream carries the events read from an event stream. The channel closes
// when the stream ends; Err then tells whether the reader stopped on an error.
type sseStream struct {
	events chan sentEvent
	err    error
}

// Err returns the error that stopped the reader. Call it after events closes.
func (s *sseStream) Err() error { return s.err }

// sseEvents reads the events of an event stream on a goroutine that ends with
// the body.
func sseEvents(body io.Reader) *sseStream {
	out := &sseStream{events: make(chan sentEvent, 16)}
	go func() {
		defer close(out.events)
		sc := bufio.NewScanner(body)
		sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
		var ev sentEvent
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "":
				if ev.Name != "" || len(ev.Data) > 0 {
					out.events <- ev
				}
				ev = sentEvent{}
			case strings.HasPrefix(line, "event: "):
				ev.Name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				ev.Data = append(ev.Data, strings.TrimPrefix(line, "data: ")...)
			}
		}
		out.err = sc.Err()
	}()
	return out
}

func nextSSE(t *testing.T, stream *sseStream) sentEvent {
	t.Helper()
	select {
	case ev, ok := <-stream.events:
		if !ok {
			if err := stream.Err(); err != nil {
				t.Fatalf("the stream stopped on an error: %v", err)
			}
			t.Fatal("the stream ended")
		}
		return ev
	case <-time.After(testGuard):
		t.Fatal("no event arrived")
	}
	return sentEvent{}
}

func TestSSEReaderReportsScannerError(t *testing.T) {
	long := strings.Repeat("x", 4<<20+1)
	stream := sseEvents(strings.NewReader("event: a\ndata: " + long + "\n\n"))
	select {
	case <-stream.events:
	case <-time.After(testGuard):
		t.Fatal("the reader did not finish")
	}
	for range stream.events {
	}
	if stream.Err() == nil {
		t.Error("a line over the scanner limit ended the stream without an error")
	}
}

func newRigStream(t *testing.T) (*streamRig, *stream) {
	t.Helper()
	rig := newStreamRig(t)
	s, err := newStream(rig.cfg)
	if err != nil {
		t.Fatalf("newStream: %v", err)
	}
	return rig, s
}

func TestStreamRouteDeclared(t *testing.T) {
	_, s := newRigStream(t)
	route := s.route()
	d := route.Operation.Descriptor()
	if d.ID != "dashboard_stream" || d.Method != "GET" || d.Path != PathStream {
		t.Errorf("descriptor %q %s %s, want dashboard_stream GET %s", d.ID, d.Method, d.Path, PathStream)
	}
	if d.Access != http.AccessPublic || d.Tool != nil {
		t.Errorf("access %v, tool %v; want public and no tool", d.Access, d.Tool)
	}
	if route.Handler == nil {
		t.Error("the route has no handler")
	}
	var routes Routes
	if err := routes.Add(route); err != nil {
		t.Fatalf("Routes.Add refused the route: %v", err)
	}
}

// TestStreamOverHTTP serves the route on a bare engine and reads it with a
// plain client: the snapshot carries the scripted blocks, the requested
// project and the named conversation; a change yields an update; closing the
// client ends the connection, its waits and its shared reader.
func TestStreamOverHTTP(t *testing.T) {
	rig, s := newRigStream(t)
	raw, err := os.ReadFile("testdata/events/snapshot.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Data SnapshotEvent `json:"data"`
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for n, block := range fixture.Data.Blocks {
		v, ok := NewBlockValue(n)
		if !ok {
			t.Fatalf("the fixture has an unknown block %q", n)
		}
		if err = json.Unmarshal(block, v); err != nil {
			t.Fatalf("decode block %s: %v", n, err)
		}
		rig.readers[n].script(v, nil)
	}
	rig.feeds.add(OpenConversation{ID: routeConversation, Entries: []ConversationEntry{}})
	srv, _ := mountStream(t, s, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := url.Values{"project": {string(routeProject)}, "conversation": {string(routeConversation)}}
	req, err := nethttp.NewRequestWithContext(ctx, nethttp.MethodGet, srv.URL+"/api/v1"+PathStream+"?"+q.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != nethttp.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type %q, want text/event-stream", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", cc)
	}

	events := sseEvents(resp.Body)
	snap := decodeEvent[SnapshotEvent](t, nextSSE(t, events), "snapshot")
	if snap.Project == nil || *snap.Project != routeProject || snap.PageVersion != "page-test" {
		t.Errorf("snapshot project %v, page version %q; want %s and page-test", snap.Project, snap.PageVersion, routeProject)
	}
	if snap.Conversation == nil || snap.Conversation.ID != routeConversation {
		t.Errorf("snapshot conversation %+v, want %s", snap.Conversation, routeConversation)
	}
	if len(snap.Blocks) != len(fixture.Data.Blocks) {
		t.Errorf("snapshot has %d blocks, want %d", len(snap.Blocks), len(fixture.Data.Blocks))
	}
	for n, want := range fixture.Data.Blocks {
		sameJSON(t, "block "+string(n), want, snap.Blocks[n])
	}
	if last, nilTx := rig.readers[BlockUnits].lastRead(); nilTx || last.Project != routeProject {
		t.Errorf("the reader was asked for project %q (nil tx %v), want %s in a transaction", last.Project, nilTx, routeProject)
	}

	rig.readers[BlockUnits].script(unitsValue("changed"), nil)
	rig.seqs[SourceLedger].Bump()
	advanceWhenArmed(t, rig.clock, 3, coalesceWindow)
	up := decodeEvent[UpdateEvent](t, nextSSE(t, events), "update")
	requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: blockJSON(t, unitsValue("changed"))})

	s.hubs.mu.Lock()
	var hubs []*hub
	for _, h := range s.hubs.hubs {
		hubs = append(hubs, h)
	}
	s.hubs.mu.Unlock()
	if len(hubs) != 1 {
		t.Fatalf("%d shared readers, want 1", len(hubs))
	}
	cancel()
	resp.Body.Close()
	awaitStopped(t, hubs[0])
	rig.waits.awaitActive(t, 0)
	s.hubs.mu.Lock()
	left := len(s.hubs.hubs)
	s.hubs.mu.Unlock()
	if left != 0 {
		t.Errorf("%d shared readers after the client left, want 0", left)
	}
}

func TestStreamRefusesMalformedParameters(t *testing.T) {
	rig, s := newRigStream(t)
	srv, _ := mountStream(t, s, true)
	for name, query := range map[string]string{
		"project":                 "project=not-an-identifier",
		"conversation":            "conversation=7E1D5C3A-9B24-4F68-8C0D-2A6B4E9F1D35",
		"valid project, bad conv": "project=" + string(routeProject) + "&conversation=x",
	} {
		resp, err := srv.Client().Get(srv.URL + "/api/v1" + PathStream + "?" + query)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != nethttp.StatusUnprocessableEntity {
			t.Errorf("%s: status %d, want 422: %s", name, resp.StatusCode, body)
		}
		var problem struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(body, &problem); err != nil || problem.Type != ProblemInvalidRequest {
			t.Errorf("%s: problem %s (%v), want type %s", name, body, err, ProblemInvalidRequest)
		}
	}
	requireNothingRead(t, rig)
}

func TestStreamRefusesWithoutTenant(t *testing.T) {
	rig, s := newRigStream(t)
	srv, logs := mountStream(t, s, false)
	resp, err := srv.Client().Get(srv.URL + "/api/v1" + PathStream)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != nethttp.StatusInternalServerError {
		t.Errorf("status %d, want 500: %s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); strings.HasPrefix(ct, "text/event-stream") || strings.Contains(string(body), "event:") {
		t.Errorf("an event stream was started: %q %s", ct, body)
	}
	requireNothingRead(t, rig)
	errs := recordsAt(t, logs, "ERROR")
	if len(errs) != 1 || errs[0]["operation"] != "dashboard_stream" || errs[0]["status"] != float64(nethttp.StatusInternalServerError) ||
		!strings.Contains(fmt.Sprint(errs[0]["error"]), tenant.ErrNoTenantInContext.Error()) {
		t.Errorf("error records %v, want one of dashboard_stream with status 500 naming the missing tenant", errs)
	}
}

// noDeadlineWriter offers only the methods of gin.ResponseWriter, without
// Unwrap, so no write deadline can be set through it.
type noDeadlineWriter struct{ gin.ResponseWriter }

// TestStreamWriteDeadlineUnsupported checks that a response writer on which
// no write deadline can be set ends the stream with an error that speed
// records once at Error, not as a failed write of a client that left.
func TestStreamWriteDeadlineUnsupported(t *testing.T) {
	_, s := newRigStream(t)
	srv, logs := mountStream(t, s, true, func(c *gin.Context) {
		c.Writer = noDeadlineWriter{ResponseWriter: c.Writer}
		c.Next()
	})
	resp, err := srv.Client().Get(srv.URL + "/api/v1" + PathStream)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != nethttp.StatusOK || strings.Contains(string(body), "event:") {
		t.Errorf("status %d, body %s; want 200 and no event", resp.StatusCode, body)
	}
	errs := recordsAt(t, logs, "ERROR")
	if len(errs) != 1 || !strings.Contains(fmt.Sprint(errs[0]["error"]), nethttp.ErrNotSupported.Error()) {
		t.Errorf("error records %v, want one naming %q", errs, nethttp.ErrNotSupported)
	}
	if infos := recordsAt(t, logs, "INFO"); len(infos) != 0 {
		t.Errorf("info records %v, want none", infos)
	}
}

func requireNothingRead(t *testing.T, rig *streamRig) {
	t.Helper()
	for n, r := range rig.readers {
		if c := r.readCount(); c != 0 {
			t.Errorf("reader %s was called %d times, want 0", n, c)
		}
	}
	if calls := rig.feeds.openCalls(); len(calls) != 0 {
		t.Errorf("Open was called %d times, want 0", len(calls))
	}
	if n := rig.waits.count(); n != 0 {
		t.Errorf("%d waits started, want 0", n)
	}
}

func TestNewStreamRefusesBadConfig(t *testing.T) {
	rig := newStreamRig(t)
	cases := map[string]func(*streamConfig){
		"no database":      func(c *streamConfig) { c.DB = nil },
		"no feeds":         func(c *streamConfig) { c.Feeds = nil },
		"no clock":         func(c *streamConfig) { c.Clock = nil },
		"negative timeout": func(c *streamConfig) { c.WriteTimeout = -time.Second },
		"a reader missing": func(c *streamConfig) { c.Readers = c.Readers[1:] },
		"a waiter missing": func(c *streamConfig) { c.Waiters = Waiters{} },
		"several problems": func(c *streamConfig) { c.DB, c.Clock, c.Readers = nil, nil, nil },
	}
	for name, spoil := range cases {
		cfg := rig.cfg
		cfg.Readers = append([]BlockReader(nil), rig.cfg.Readers...)
		spoil(&cfg)
		_, want := cfg.validate()
		if want == nil {
			t.Fatalf("%s: validate accepted the configuration", name)
		}
		s, err := newStream(cfg)
		if s != nil || err == nil || err.Error() != want.Error() {
			t.Errorf("%s: newStream = %v, %v; want no stream and %v", name, s, err, want)
		}
	}
	if s, err := newStream(rig.cfg); err != nil || s == nil || s.hubs == nil {
		t.Errorf("newStream of a valid configuration = %v, %v", s, err)
	}
}
