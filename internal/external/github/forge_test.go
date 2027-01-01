package github

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/github/rest"
)

const testForge = "https://github.com"

var (
	testNow = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	// testToken has the shape of a GitHub token; failure messages never
	// print it.
	testToken = "ghp_" + strings.Repeat("T0k3n", 7) + "x"
	testHead  = strings.Repeat("a", 40)
)

// seen is one request as the test server received it, with how many admits
// and reports the gate had recorded when it arrived.
type seen struct {
	uri             string
	auth            string
	admits, reports int
}

// server is a TLS test server that answers GET requests from a table of
// JSON bodies keyed by request URI, and a forge wired to it.
type server struct {
	gate   *forgetest.Gate
	tokens *forgetest.TokenSource
	forge  *Forge

	mu   sync.Mutex
	reqs []seen
}

func newServer(t *testing.T, replies map[string]string) *server {
	t.Helper()
	s := &server{gate: forgetest.NewGate(), tokens: forgetest.NewTokenSource()}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.reqs = append(s.reqs, seen{
			uri: r.URL.RequestURI(), auth: r.Header.Get("Authorization"),
			admits: len(s.gate.Admits()), reports: len(s.gate.Reports()),
		})
		s.mu.Unlock()
		body, ok := replies[r.URL.RequestURI()]
		if r.Method != http.MethodGet || !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	s.tokens.SetToken(testForge, testToken, nil)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	f, err := New(Options{
		Tokens: s.tokens, Gate: s.gate, Clock: clocktest.New(testNow),
		APIBase: srv.URL, AllowLoopback: true, RootCAs: pool,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.forge = f
	return s
}

func (s *server) requests() []seen {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]seen(nil), s.reqs...)
}

func goodOptions() Options {
	return Options{Tokens: forgetest.NewTokenSource(), Gate: forgetest.NewGate(), Clock: clocktest.New(testNow)}
}

func newForge(t *testing.T) *Forge {
	t.Helper()
	f, err := New(goodOptions())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return f
}

// TestNewRequiresDependencies checks that New refuses a missing token source,
// gate or clock and a malformed API base, naming the field.
func TestNewRequiresDependencies(t *testing.T) {
	if f, err := New(goodOptions()); err != nil || f == nil {
		t.Fatalf("New with the default API base = %v, %v", f, err)
	}
	tests := []struct {
		name, field string
		edit        func(*Options)
	}{
		{"tokens", "Tokens", func(o *Options) { o.Tokens = nil }},
		{"gate", "Gate", func(o *Options) { o.Gate = nil }},
		{"clock", "Clock", func(o *Options) { o.Clock = nil }},
		{"base http", "APIBase", func(o *Options) { o.APIBase = "http://api.github.com" }},
		{"base relative", "APIBase", func(o *Options) { o.APIBase = "api.github.com" }},
		{"base query", "APIBase", func(o *Options) { o.APIBase = "https://api.github.com?x=1" }},
	}
	for _, tt := range tests {
		o := goodOptions()
		tt.edit(&o)
		f, err := New(o)
		if f != nil || !errors.Is(err, external.ErrInvalid) || !strings.Contains(fmt.Sprint(err), "Options."+tt.field) {
			t.Errorf("%s: New = %v, %v; want an error wrapping ErrInvalid naming %s", tt.name, f, err, tt.field)
		}
	}
}

// TestValidToken checks that only a whole text of a GitHub token shape is a
// valid token.
func TestValidToken(t *testing.T) {
	f := newForge(t)
	alnum := strings.Repeat("aZ09", 9)
	valid := []string{
		"ghp_" + alnum, "gho_" + alnum, "ghu_" + alnum, "ghs_" + alnum, "ghr_" + alnum + "Q",
		"github_pat_" + strings.Repeat("A1_b", 20) + "xy",
	}
	for i, s := range valid {
		if !f.ValidToken(s) {
			t.Errorf("valid shape %d: ValidToken = false", i)
		}
	}
	invalid := []string{
		"", " ghp_" + alnum, "ghp_" + alnum + "\n", "\tgithub_pat_" + strings.Repeat("A1_b", 6) + " ",
		"xghp_" + alnum, "Bearer ghp_" + alnum, "ghp_" + alnum + "-x", "ghp_" + alnum + " more",
		"ghp_" + alnum[:35], "ghx_" + alnum, "ghp_" + strings.Repeat("a", 256),
		strings.Repeat("0123456789abcdef", 3)[:40],
	}
	for i, s := range invalid {
		if f.ValidToken(s) {
			t.Errorf("invalid text %d: ValidToken = true", i)
		}
	}
}

// TestTokenPatternsFromTransport checks that TokenPatterns gives rest's
// patterns, freshly compiled on every call.
func TestTokenPatternsFromTransport(t *testing.T) {
	f := newForge(t)
	want := rest.TokenPatterns()
	a, b := f.TokenPatterns(), f.TokenPatterns()
	if len(a) != len(want) || len(b) != len(want) {
		t.Fatalf("TokenPatterns gave %d and %d patterns, want %d", len(a), len(b), len(want))
	}
	for i := range want {
		if a[i].String() != want[i].String() {
			t.Errorf("pattern %d = %s, want %s", i, a[i], want[i])
		}
		if a[i] == b[i] {
			t.Errorf("pattern %d is the same value on two calls", i)
		}
	}
	a[0] = nil
	if b[0] == nil {
		t.Error("two calls share one slice")
	}
}

// TestForgeSendsThroughClient checks that a read goes through the gate and
// carries the source's token, and that its reply is mapped.
func TestForgeSendsThroughClient(t *testing.T) {
	s := newServer(t, map[string]string{
		"/repos/o/r": `{"id": 42, "full_name": "o/r", "default_branch": "main"}`,
	})
	info, err := s.forge.ReadRepo(context.Background(), forge.Repo{Path: "o/r"})
	if err != nil {
		t.Fatalf("ReadRepo: %v", err)
	}
	if want := (forge.RepoInfo{ID: "42", Path: "o/r", DefaultBranch: "main"}); info != want {
		t.Errorf("ReadRepo = %+v, want %+v", info, want)
	}
	reqs := s.requests()
	if len(reqs) != 1 {
		t.Fatalf("server saw %d requests, want 1", len(reqs))
	}
	r := reqs[0]
	if r.uri != "/repos/o/r" || r.admits != 1 || r.reports != 0 {
		t.Errorf("request %s arrived after %d admits and %d reports, want /repos/o/r after 1 and 0", r.uri, r.admits, r.reports)
	}
	if r.auth != "Bearer "+testToken {
		t.Error("the request does not carry the source's token")
	}
	if a := s.gate.Admits(); len(a) != 1 || a[0] != testForge {
		t.Errorf("admits = %v, want one for %s", a, testForge)
	}
	if rs := s.gate.Reports(); len(rs) != 1 || rs[0].ForgeURL != testForge {
		t.Errorf("reports = %+v, want one for %s", rs, testForge)
	}
	if n := s.tokens.TokenCalls(); n != 1 {
		t.Errorf("token calls = %d, want 1", n)
	}
}

// TestBranchConclusionThroughForge checks that a failed required check read
// from GitHub gives a failed conclusion with its evidence and location.
func TestBranchConclusionThroughForge(t *testing.T) {
	commit := "/repos/o/r/commits/" + testHead
	s := newServer(t, map[string]string{
		"/repos/o/r/branches/main": `{"protected": true, "protection": {"enabled": false}}`,
		"/repos/o/r/rules/branches/main?page=1&per_page=100": `[{"type": "required_status_checks",
			"parameters": {"required_status_checks": [{"context": "build"}]}}]`,
		commit + "/check-runs?filter=latest&page=1&per_page=100": `{"check_runs": [
			{"id": 7, "name": "build", "status": "completed", "conclusion": "failure",
			 "started_at": "2027-01-01T00:00:00Z", "completed_at": "2027-01-01T00:05:00Z",
			 "html_url": "https://github.com/o/r/runs/7", "details_url": "https://ci.example/7",
			 "output": {"annotations_count": 2}, "check_suite": {"id": 3}, "app": {"id": 15368}},
			{"id": 8, "name": "lint", "status": "completed", "conclusion": "success",
			 "started_at": "2027-01-01T00:00:00Z", "completed_at": "2027-01-01T00:01:00Z",
			 "html_url": "https://github.com/o/r/runs/8", "check_suite": {"id": 3}, "app": {"id": 15368}}]}`,
		"/repos/o/r/actions/runs?head_sha=" + testHead + "&page=1&per_page=100": `{"workflow_runs": [
			{"id": 5, "name": "ci", "path": ".github/workflows/ci.yml", "event": "push", "head_branch": "main",
			 "status": "completed", "conclusion": "failure", "check_suite_id": 3, "run_attempt": 1,
			 "html_url": "https://github.com/o/r/actions/runs/5"}]}`,
		commit + "/status?page=1&per_page=100": `{"total_count": 0, "statuses": []}`,
		"/repos/o/r/check-runs/7/annotations?page=1&per_page=100": `[
			{"path": "main.go", "start_line": 12, "end_line": 12, "annotation_level": "failure", "message": "undefined: x"},
			{"path": ".github", "start_line": 1, "end_line": 1, "annotation_level": "failure", "message": "exit code 1"}]`,
	})
	got, err := s.forge.BranchConclusion(context.Background(), forge.Repo{Path: "o/r"}, "main", testHead)
	if err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	want := external.Conclusion{
		State: external.ConclusionFailed,
		Runs: []external.Run{{
			Name: "build", URL: "https://github.com/o/r/runs/7", Started: testNow, Ended: testNow.Add(5 * time.Minute),
		}},
		Evidence: []external.Evidence{{
			Check: "build", LogURL: "https://github.com/o/r/runs/7", Retryable: true, Class: external.FailureCode,
			Locations: []external.Location{{Path: "main.go", Line: 12, Message: "undefined: x"}},
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("BranchConclusion =\n%+v\nwant\n%+v", got, want)
	}
}
