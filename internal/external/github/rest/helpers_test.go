package rest

import (
	"bytes"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

const testForge = "https://github.com"

// testToken has the shape of a GitHub token, so both the literal and the
// pattern redaction apply to it. Failure messages never print it.
var testToken = "ghp_" + strings.Repeat("T0k3n", 7) + "x"

// seen is one request as the test server received it.
type seen struct {
	Method string
	URI    string
	Header http.Header
	Body   []byte
}

// fixture is a TLS test server and a client wired to it.
type fixture struct {
	srv    *httptest.Server
	tokens *forgetest.TokenSource
	gate   *forgetest.Gate
	clock  *clocktest.Manual
	client *Client

	mu   sync.Mutex
	reqs []seen
}

// newFixture starts an HTTP/1.1 TLS server that records every request and then
// runs h, and a client for it whose manual clock starts at the wall clock.
// edit changes the options before New.
func newFixture(t *testing.T, h http.HandlerFunc, edit ...func(*Options)) *fixture {
	t.Helper()
	return startFixture(t, false, h, edit...)
}

// newHTTP2Fixture is newFixture with a server that speaks HTTP/2, so that
// concurrent requests share one connection.
func newHTTP2Fixture(t *testing.T, h http.HandlerFunc) *fixture {
	t.Helper()
	return startFixture(t, true, h)
}

func startFixture(t *testing.T, http2 bool, h http.HandlerFunc, edit ...func(*Options)) *fixture {
	t.Helper()
	f := &fixture{tokens: forgetest.NewTokenSource(), gate: forgetest.NewGate(), clock: clocktest.New(time.Now())}
	f.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.reqs = append(f.reqs, seen{Method: r.Method, URI: r.RequestURI, Header: r.Header.Clone(), Body: body})
		f.mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(body))
		h(w, r)
	}))
	f.srv.EnableHTTP2 = http2
	f.srv.StartTLS()
	t.Cleanup(f.srv.Close)
	f.tokens.SetToken(testForge, testToken, nil)
	o := Options{
		ForgeURL: testForge, APIBase: f.srv.URL, Tokens: f.tokens, Gate: f.gate, Clock: f.clock,
		AllowLoopback: true, RootCAs: certPool(f.srv),
	}
	for _, e := range edit {
		e(&o)
	}
	c, err := New(o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	f.client = c
	return f
}

// requests returns the requests the server received so far.
func (f *fixture) requests() []seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seen(nil), f.reqs...)
}

func certPool(servers ...*httptest.Server) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, s := range servers {
		pool.AddCert(s.Certificate())
	}
	return pool
}

// otherServer starts a TLS server on another origin that counts its requests.
func otherServer(t *testing.T) (*httptest.Server, func() int) {
	t.Helper()
	var mu sync.Mutex
	hits := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, func() int {
		mu.Lock()
		defer mu.Unlock()
		return hits
	}
}

// respond writes status with the headers of h and body.
func respond(w http.ResponseWriter, status int, h http.Header, body string) {
	for k, v := range h {
		w.Header()[k] = v
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// hangUp closes the connection without a reply.
func hangUp(w http.ResponseWriter, _ *http.Request) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// hasToken reports whether h carries testToken as its bearer token.
func hasToken(h http.Header) bool {
	return h.Get("Authorization") == "Bearer "+testToken
}
