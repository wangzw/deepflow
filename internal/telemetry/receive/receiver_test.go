package receive

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	testTenant tenant.ID = "acme"
	testRun    ids.RunID = "00000000-0000-4000-8000-0000000000aa"
	// sampleRun is the deepflow.run attribute of the recorded samples.
	sampleRun = "00000000-0000-4000-8000-000000000081"
	testLimit = 1 << 20
	// requestMarker is put into the content of refused requests; no answer may
	// repeat it.
	requestMarker = "MARKER-5c1e7a90"
)

type fakeCallers struct {
	caller telemetry.Caller
	err    error
}

func (f fakeCallers) CallerOf(context.Context) (telemetry.Caller, error) { return f.caller, f.err }

var testCaller = fakeCallers{caller: telemetry.Caller{Tenant: testTenant, Run: testRun}}

type harness struct {
	t     *testing.T
	queue *queue.Queue
	h     http.Handler
	now   time.Time
}

func newHarness(t *testing.T, callers telemetry.Callers, capacity int, limit int64) *harness {
	t.Helper()
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	q := queue.New(capacity, func() time.Time { return now })
	r, err := New(Config{
		Queue: q, Callers: callers, Clock: clocktest.New(now),
		CommandTextLimit: testCommandLimit, RequestSizeLimit: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &harness{t: t, queue: q, h: r.Handler(), now: now}
}

func sample(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// marked returns b followed by requestMarker.
func marked(b []byte) []byte {
	return append(append([]byte(nil), b...), requestMarker...)
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type post struct {
	body        []byte
	contentType string
	encoding    string
	tenant      tenant.ID
	chunked     bool
}

func protobufPost(body []byte) post {
	return post{body: body, contentType: "application/x-protobuf", tenant: testTenant}
}

func (h *harness) do(p post) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodPost, telemetry.ReceivePath, bytes.NewReader(p.body))
	if p.chunked {
		req.ContentLength = -1
	}
	req.Header.Set("Content-Type", p.contentType)
	if p.encoding != "" {
		req.Header.Set("Content-Encoding", p.encoding)
	}
	ctx := req.Context()
	if p.tenant != "" {
		ctx = tenanttest.Enter(h.t, ctx, p.tenant)
	}
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req.WithContext(ctx))
	return rec
}

func (h *harness) batches() []queue.Batch { return h.queue.Take(1 << 30) }

type dropKey struct {
	tenant tenant.ID
	run    ids.RunID
	reason telemetry.DropReason
}

func (h *harness) drops() map[dropKey]int64 {
	out := make(map[dropKey]int64)
	for _, d := range h.queue.TakeDrops() {
		if !d.Day.Equal(h.now.Truncate(24 * time.Hour)) {
			h.t.Errorf("drop dated %v, want the clock's day", d.Day)
		}
		out[dropKey{d.Tenant, d.Run, d.Reason}] += d.Count
	}
	return out
}

func wantDrops(t *testing.T, got, want map[dropKey]int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("drops = %v, want %v", got, want)
		return
	}
	for k, n := range want {
		if got[k] != n {
			t.Errorf("drops = %v, want %v", got, want)
			return
		}
	}
}

func wantOK(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "application/x-protobuf" {
		t.Errorf("answer = %d %q %q, want 200, empty, application/x-protobuf", rec.Code, rec.Body.String(), rec.Header().Get("Content-Type"))
	}
}

func wantStatus(t *testing.T, rec *httptest.ResponseRecorder, code int) {
	t.Helper()
	if rec.Code != code {
		t.Fatalf("status = %d, want %d", rec.Code, code)
	}
	var st rpcstatus.Status
	if err := proto.Unmarshal(rec.Body.Bytes(), &st); err != nil || st.GetMessage() == "" {
		t.Errorf("body is not a google.rpc.Status with a message: %v %q", err, rec.Body.String())
	}
	if st.GetCode() != rpcInvalidArgument {
		t.Errorf("status code = %d, want INVALID_ARGUMENT (%d)", st.GetCode(), rpcInvalidArgument)
	}
	if strings.Contains(st.GetMessage(), requestMarker) || strings.Contains(rec.Body.String(), requestMarker) {
		t.Errorf("the answer repeats the request's content: %q", rec.Body.String())
	}
	if rec.Header().Get("Content-Type") != "application/x-protobuf" {
		t.Errorf("content type = %q", rec.Header().Get("Content-Type"))
	}
}

func TestNewRequiresConfig(t *testing.T) {
	q := queue.New(1, time.Now)
	full := Config{Queue: q, Callers: testCaller, Clock: clocktest.New(time.Now()), CommandTextLimit: 1, RequestSizeLimit: 1}
	if _, err := New(full); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	for _, tc := range []struct {
		field string
		mod   func(*Config)
	}{
		{"Queue", func(c *Config) { c.Queue = nil }},
		{"Callers", func(c *Config) { c.Callers = nil }},
		{"Clock", func(c *Config) { c.Clock = nil }},
		{"CommandTextLimit", func(c *Config) { c.CommandTextLimit = 0 }},
		{"RequestSizeLimit", func(c *Config) { c.RequestSizeLimit = -1 }},
	} {
		c := full
		tc.mod(&c)
		if _, err := New(c); err == nil || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s: error = %v, want it named", tc.field, err)
		}
	}
	_, err := New(Config{})
	if err == nil {
		t.Fatal("empty config accepted")
	}
	for _, f := range []string{"Queue", "Callers", "Clock", "CommandTextLimit", "RequestSizeLimit"} {
		if !strings.Contains(err.Error(), f) {
			t.Errorf("empty config error %q does not name %s", err, f)
		}
	}
}

func TestQueuesBatchForCaller(t *testing.T) {
	h := newHarness(t, testCaller, 1000, testLimit)
	body := sample(t, "logs-subagent-1.pb")
	wantOK(t, h.do(protobufPost(body)))

	want, err := decodeRequest(body, testCommandLimit)
	if err != nil || len(want.events) == 0 {
		t.Fatalf("decodeRequest: %v, %d events", err, len(want.events))
	}
	got := h.batches()
	if len(got) != 1 || got[0].Tenant != testTenant || got[0].Run != testRun {
		t.Fatalf("batches = %+v, want one for %s/%s", got, testTenant, testRun)
	}
	if len(got[0].Events) != len(want.events) {
		t.Fatalf("%d events, want %d", len(got[0].Events), len(want.events))
	}
	for i, e := range got[0].Events {
		w := want.events[i]
		if e.Sequence != w.Sequence || e.Kind != w.Kind || e.Executor != w.Executor {
			t.Errorf("event %d = %d %s %q, want %d %s %q", i, e.Sequence, e.Kind, e.Executor, w.Sequence, w.Kind, w.Executor)
		}
	}
	wantDrops(t, h.drops(), nil)
}

func TestRunAttributeIgnored(t *testing.T) {
	body := sample(t, "logs-main-tools-1.pb")
	if !bytes.Contains(body, []byte(sampleRun)) {
		t.Fatal("sample does not carry deepflow.run")
	}
	h := newHarness(t, testCaller, 1000, testLimit)
	wantOK(t, h.do(protobufPost(body)))
	got := h.batches()
	if len(got) != 1 || got[0].Run != testRun || string(got[0].Run) == sampleRun {
		t.Errorf("batches = %+v, want run %s", got, testRun)
	}

	h = newHarness(t, fakeCallers{err: telemetry.ErrNoCaller}, 1000, testLimit)
	wantOK(t, h.do(protobufPost(body)))
	if b := h.batches(); len(b) != 0 {
		t.Errorf("batches without a caller: %+v", b)
	}
	n, _ := decodeRequest(body, testCommandLimit)
	wantDrops(t, h.drops(), map[dropKey]int64{{"", "", telemetry.DropUnknownRun}: int64(len(n.events))})
}

func TestNoCallerDropsUnknownRun(t *testing.T) {
	body := sample(t, "logs-subagent-1.pb")
	n, _ := decodeRequest(body, testCommandLimit)
	for name, err := range map[string]error{
		"no caller":     telemetry.ErrNoCaller,
		"other failure": errors.New("verifier unavailable"),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, fakeCallers{err: err}, 1000, testLimit)
			wantOK(t, h.do(protobufPost(body)))
			if b := h.batches(); len(b) != 0 {
				t.Errorf("batches: %+v", b)
			}
			wantDrops(t, h.drops(), map[dropKey]int64{{"", "", telemetry.DropUnknownRun}: int64(len(n.events))})
		})
	}
}

func TestCallerTenantMismatch(t *testing.T) {
	body := sample(t, "logs-main-tools-1.pb")
	n, _ := decodeRequest(body, testCommandLimit)
	for name, tn := range map[string]tenant.ID{"no tenant": "", "other tenant": "globex"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testCaller, 1000, testLimit)
			p := protobufPost(body)
			p.tenant = tn
			wantOK(t, h.do(p))
			if b := h.batches(); len(b) != 0 {
				t.Errorf("batches: %+v", b)
			}
			wantDrops(t, h.drops(), map[dropKey]int64{{"", "", telemetry.DropUnknownRun}: int64(len(n.events))})
		})
	}
	t.Run("empty caller tenant", func(t *testing.T) {
		h := newHarness(t, fakeCallers{caller: telemetry.Caller{Run: testRun}}, 1000, testLimit)
		wantOK(t, h.do(protobufPost(body)))
		if b := h.batches(); len(b) != 0 {
			t.Errorf("batches: %+v", b)
		}
	})
}

func TestOversizeRequest(t *testing.T) {
	body := marked(sample(t, "logs-main-tools-1.pb"))
	const limit = 4096
	oversize := map[dropKey]int64{{testTenant, testRun, telemetry.DropOversize}: 1}

	for name, p := range map[string]post{
		"declared length": protobufPost(body),
		"chunked":         {body: body, contentType: "application/x-protobuf", tenant: testTenant, chunked: true},
		"gzip bomb":       {body: gz(t, marked(make([]byte, 1<<20))), contentType: "application/x-protobuf", encoding: "gzip", tenant: testTenant},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testCaller, 1000, limit)
			wantStatus(t, h.do(p), http.StatusRequestEntityTooLarge)
			if b := h.batches(); len(b) != 0 {
				t.Errorf("batches: %+v", b)
			}
			wantDrops(t, h.drops(), oversize)
		})
	}
	if n := len(gz(t, marked(make([]byte, 1<<20)))); n >= limit {
		t.Fatalf("the bomb is %d bytes compressed, not smaller than the limit", n)
	}

	t.Run("gzip is judged by its compressed length", func(t *testing.T) {
		raw := marked(incompressible(limit - 16 - len(requestMarker)))
		packed := gz(t, raw)
		if len(raw) >= limit || len(packed) <= limit {
			t.Fatalf("body is %d bytes, %d compressed: want under the limit %d and over it", len(raw), len(packed), limit)
		}
		h := newHarness(t, testCaller, 1000, limit)
		wantStatus(t, h.do(post{body: packed, contentType: "application/x-protobuf", encoding: "gzip", tenant: testTenant}), http.StatusRequestEntityTooLarge)
		if b := h.batches(); len(b) != 0 {
			t.Errorf("batches: %+v", b)
		}
		wantDrops(t, h.drops(), oversize)
	})

	t.Run("no caller", func(t *testing.T) {
		h := newHarness(t, fakeCallers{err: telemetry.ErrNoCaller}, 1000, limit)
		wantStatus(t, h.do(protobufPost(body)), http.StatusRequestEntityTooLarge)
		wantDrops(t, h.drops(), map[dropKey]int64{{"", "", telemetry.DropOversize}: 1})
	})
}

// incompressible returns n bytes that gzip cannot shrink.
func incompressible(n int) []byte {
	var b []byte
	for i := uint32(0); len(b) < n; i++ {
		sum := sha256.Sum256(binary.BigEndian.AppendUint32(nil, i))
		b = append(b, sum[:]...)
	}
	return b[:n]
}

func TestUndecodableRequest(t *testing.T) {
	good := sample(t, "logs-main-tools-1.pb")
	markedGood := marked(good)
	garbage := marked([]byte("\x0a\xff\xff\xff\xff\x0f garbage"))
	undecodable := map[dropKey]int64{{testTenant, testRun, telemetry.DropUndecodable}: 1}

	for _, tc := range []struct {
		name string
		p    post
		code int
	}{
		{"garbage", protobufPost(garbage), http.StatusBadRequest},
		{"json", post{body: marked([]byte("{}")), contentType: "application/json; x=" + requestMarker, tenant: testTenant}, http.StatusUnsupportedMediaType},
		{"no content type", post{body: markedGood, tenant: testTenant}, http.StatusUnsupportedMediaType},
		{"br", post{body: markedGood, contentType: "application/x-protobuf", encoding: "br-" + requestMarker, tenant: testTenant}, http.StatusUnsupportedMediaType},
		{"deflate", post{body: markedGood, contentType: "application/x-protobuf", encoding: "deflate-" + requestMarker, tenant: testTenant}, http.StatusUnsupportedMediaType},
		{"corrupt gzip", post{body: markedGood, contentType: "application/x-protobuf", encoding: "gzip", tenant: testTenant}, http.StatusBadRequest},
		{"gzip of garbage", post{body: gz(t, garbage), contentType: "application/x-protobuf", encoding: "gzip", tenant: testTenant}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testCaller, 1000, testLimit)
			wantStatus(t, h.do(tc.p), tc.code)
			if b := h.batches(); len(b) != 0 {
				t.Errorf("batches: %+v", b)
			}
			wantDrops(t, h.drops(), undecodable)
		})
	}

	t.Run("gzip is accepted", func(t *testing.T) {
		h := newHarness(t, testCaller, 1000, testLimit)
		wantOK(t, h.do(post{body: gz(t, good), contentType: "application/x-protobuf", encoding: "gzip", tenant: testTenant}))
		if b := h.batches(); len(b) != 1 || len(b[0].Events) == 0 {
			t.Errorf("batches: %+v", b)
		}
		wantDrops(t, h.drops(), nil)
	})
	t.Run("parameters and identity are accepted", func(t *testing.T) {
		h := newHarness(t, testCaller, 1000, testLimit)
		wantOK(t, h.do(post{body: good, contentType: "application/x-protobuf; charset=binary", encoding: "identity", tenant: testTenant}))
		if b := h.batches(); len(b) != 1 {
			t.Errorf("batches: %+v", b)
		}
	})
	t.Run("no caller", func(t *testing.T) {
		h := newHarness(t, fakeCallers{err: telemetry.ErrNoCaller}, 1000, testLimit)
		wantStatus(t, h.do(protobufPost(garbage)), http.StatusBadRequest)
		wantDrops(t, h.drops(), map[dropKey]int64{{"", "", telemetry.DropUndecodable}: 1})
	})
}

func TestNoSequenceDrop(t *testing.T) {
	body := requestOf(nil,
		record(strAttr("event.name", "api_request"), intAttr("event.sequence", 1)),
		record(strAttr("event.name", "api_request")),
		record(strAttr("event.name", "tool_result"), strAttr("event.sequence", "x")),
		record(strAttr("event.name", "tool_result"), intAttr("event.sequence", 2)),
	)
	h := newHarness(t, testCaller, 1000, testLimit)
	wantOK(t, h.do(protobufPost(body)))
	b := h.batches()
	if len(b) != 1 || len(b[0].Events) != 2 || b[0].Tenant != testTenant || b[0].Run != testRun {
		t.Fatalf("batches = %+v", b)
	}
	wantDrops(t, h.drops(), map[dropKey]int64{{testTenant, testRun, telemetry.DropNoSequence}: 2})
}

func TestAnswersWhileQueueFull(t *testing.T) {
	body := sample(t, "logs-subagent-1.pb")
	n, _ := decodeRequest(body, testCommandLimit)
	h := newHarness(t, testCaller, 1, testLimit)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- h.do(protobufPost(body)) }()
	select {
	case rec := <-done:
		wantOK(t, rec)
	case <-time.After(5 * time.Second):
		t.Fatal("the handler did not answer with a full queue")
	}
	if b := h.batches(); len(b) != 0 {
		t.Errorf("batches: %+v", b)
	}
	wantDrops(t, h.drops(), map[dropKey]int64{{testTenant, testRun, telemetry.DropQueueFull}: int64(len(n.events))})
}

func TestFilteredOnlyRequest(t *testing.T) {
	body := requestOf(nil,
		record(strAttr("event.name", "user_prompt"), intAttr("event.sequence", 1), strAttr("prompt", "secret")),
		record(strAttr("event.name", "tool_decision"), intAttr("event.sequence", 2)),
		record(),
	)
	h := newHarness(t, testCaller, 1000, testLimit)
	wantOK(t, h.do(protobufPost(body)))
	if b := h.batches(); len(b) != 0 {
		t.Errorf("batches: %+v", b)
	}
	wantDrops(t, h.drops(), nil)
}

type orderWriter struct {
	http.ResponseWriter
	queue   *queue.Queue
	queued  int
	checked bool
}

func (w *orderWriter) WriteHeader(code int) {
	w.queued = w.queue.Len()
	w.checked = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *orderWriter) Write(b []byte) (int, error) {
	if !w.checked {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

func TestOfferBeforeAnswer(t *testing.T) {
	body := sample(t, "logs-main-tools-1.pb")
	n, _ := decodeRequest(body, testCommandLimit)
	h := newHarness(t, testCaller, 1000, testLimit)
	req := httptest.NewRequest(http.MethodPost, telemetry.ReceivePath, io.NopCloser(bytes.NewReader(body)))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req = req.WithContext(tenanttest.Enter(t, req.Context(), testTenant))
	w := &orderWriter{ResponseWriter: httptest.NewRecorder(), queue: h.queue}
	h.h.ServeHTTP(w, req)
	if !w.checked || w.queued != len(n.events) {
		t.Errorf("events queued when the answer was written = %d (answered %v), want %d", w.queued, w.checked, len(n.events))
	}
}
