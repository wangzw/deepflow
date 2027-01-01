package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

func ok(w http.ResponseWriter, _ *http.Request) { respond(w, http.StatusOK, nil, `{}`) }

func TestNewValidatesOptions(t *testing.T) {
	good := func() Options {
		return Options{
			ForgeURL: testForge, APIBase: DefaultAPIBase, Tokens: forgetest.NewTokenSource(),
			Gate: forgetest.NewGate(), Clock: clocktest.New(time.Now()),
		}
	}
	for _, base := range []string{DefaultAPIBase, "https://ghe.example/api/v3", "https://ghe.example:8443/api/v3/"} {
		o := good()
		o.APIBase = base
		if c, err := New(o); err != nil || c == nil {
			t.Errorf("APIBase %s: New = %v, %v", base, c, err)
		}
	}
	tests := []struct {
		name  string
		field string
		edit  func(*Options)
	}{
		{"forge empty", "ForgeURL", func(o *Options) { o.ForgeURL = "" }},
		{"forge http", "ForgeURL", func(o *Options) { o.ForgeURL = "http://github.com" }},
		{"forge no host", "ForgeURL", func(o *Options) { o.ForgeURL = "https://" }},
		{"forge path", "ForgeURL", func(o *Options) { o.ForgeURL = "https://github.com/org" }},
		{"forge user", "ForgeURL", func(o *Options) { o.ForgeURL = "https://user:hunter2@github.com" }},
		{"forge query", "ForgeURL", func(o *Options) { o.ForgeURL = "https://github.com?x=1" }},
		{"forge fragment", "ForgeURL", func(o *Options) { o.ForgeURL = "https://github.com#f" }},
		{"base empty", "APIBase", func(o *Options) { o.APIBase = "" }},
		{"base relative", "APIBase", func(o *Options) { o.APIBase = "/api" }},
		{"base http", "APIBase", func(o *Options) { o.APIBase = "http://api.github.com" }},
		{"base user", "APIBase", func(o *Options) { o.APIBase = "https://user:hunter2@api.github.com" }},
		{"base query", "APIBase", func(o *Options) { o.APIBase = "https://api.github.com?x=1" }},
		{"base fragment", "APIBase", func(o *Options) { o.APIBase = "https://api.github.com#f" }},
		{"tokens", "Tokens", func(o *Options) { o.Tokens = nil }},
		{"gate", "Gate", func(o *Options) { o.Gate = nil }},
		{"clock", "Clock", func(o *Options) { o.Clock = nil }},
	}
	for _, tt := range tests {
		o := good()
		tt.edit(&o)
		c, err := New(o)
		if c != nil || !errors.Is(err, external.ErrInvalid) || !strings.Contains(fmt.Sprint(err), "Options."+tt.field) {
			t.Errorf("%s: New = %v, %v; want an error wrapping ErrInvalid naming %s", tt.name, c, err, tt.field)
		}
		if strings.Contains(fmt.Sprint(err), "hunter2") {
			t.Errorf("%s: the error repeats the password", tt.name)
		}
	}
}

func TestRequestHeaders(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, header("ETag", `"e1"`), `{}`)
	})
	ctx := context.Background()
	c := f.client
	_, _, err1 := c.Get(ctx, "/repos/o/r/branches/feat%2Fx", url.Values{"state": {"all"}, "per_page": {"100"}}, false)
	_, _, err2 := c.Get(ctx, "/repos/o/r", nil, true)
	_, _, err3 := c.Get(ctx, "/repos/o/r", nil, true)
	_, _, err4 := c.Send(ctx, http.MethodPost, "/repos/o/r/issues", map[string]string{"title": "t"})
	_, _, err5 := c.Send(ctx, http.MethodDelete, "/repos/o/r/git/refs/heads/x", nil)
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		t.Fatal(err)
	}
	want := []struct{ method, uri, inm, ctype, body string }{
		{"GET", "/repos/o/r/branches/feat%2Fx?per_page=100&state=all", "", "", ""},
		{"GET", "/repos/o/r", "", "", ""},
		{"GET", "/repos/o/r", `"e1"`, "", ""},
		{"POST", "/repos/o/r/issues", "", "application/json", `{"title":"t"}`},
		{"DELETE", "/repos/o/r/git/refs/heads/x", "", "", ""},
	}
	reqs := f.requests()
	if len(reqs) != len(want) {
		t.Fatalf("server saw %d requests, want %d", len(reqs), len(want))
	}
	for i, w := range want {
		r := reqs[i]
		if r.Method != w.method || r.URI != w.uri || string(r.Body) != w.body {
			t.Errorf("request %d = %s %s %q, want %s %s %q", i, r.Method, r.URI, r.Body, w.method, w.uri, w.body)
		}
		h := r.Header
		if h.Get("Accept") != "application/vnd.github+json" || h.Get("X-GitHub-Api-Version") != "2026-03-10" ||
			h.Get("User-Agent") != "deepflow" {
			t.Errorf("request %d: Accept %q, version %q, user agent %q", i, h.Get("Accept"), h.Get("X-GitHub-Api-Version"), h.Get("User-Agent"))
		}
		if !hasToken(h) {
			t.Errorf("request %d: Authorization is not the bearer token", i)
		}
		if h.Get("Content-Type") != w.ctype || h.Get("If-None-Match") != w.inm {
			t.Errorf("request %d: Content-Type %q, If-None-Match %q; want %q, %q", i, h.Get("Content-Type"), h.Get("If-None-Match"), w.ctype, w.inm)
		}
	}
}

func TestTokenOnlyToAPIOrigin(t *testing.T) {
	other, otherHits := otherServer(t)
	host := strings.TrimPrefix(other.URL, "https://")
	f := newFixture(t, ok)
	ctx := context.Background()

	status, _, err := f.client.Get(ctx, "//"+host+"/x", nil, false)
	if err != nil || status != http.StatusOK {
		t.Fatalf("Get //%s/x = %d, %v", host, status, err)
	}
	if reqs := f.requests(); len(reqs) != 1 || reqs[0].URI != "//"+host+"/x" {
		t.Errorf("API server saw %+v, want the path //%s/x", reqs, host)
	}
	for _, p := range []string{"@" + host + "/x", "x", "", "/a?b=c", "/a#b"} {
		if status, _, err := f.client.Get(ctx, p, nil, false); status != 0 || !errors.Is(err, external.ErrInvalid) {
			t.Errorf("Get %q = %d, %v; want ErrInvalid", p, status, err)
		}
		if status, _, err := f.client.Send(ctx, http.MethodPost, p, nil); status != 0 || !errors.Is(err, external.ErrInvalid) {
			t.Errorf("Send %q = %d, %v; want ErrInvalid", p, status, err)
		}
	}
	if n := otherHits(); n != 0 {
		t.Errorf("the other origin received %d requests", n)
	}
	if n := len(f.requests()); n != 1 {
		t.Errorf("API server saw %d requests, want 1", n)
	}
	if n, m := len(f.gate.Admits()), f.tokens.TokenCalls(); n != 1 || m != 1 {
		t.Errorf("admits %d, token calls %d; want 1 each", n, m)
	}
}

func TestAdmitBeforeEveryRequest(t *testing.T) {
	f := newFixture(t, ok)
	ctx := context.Background()
	refused := &external.RateLimitError{ResumeAt: f.clock.Now().Add(time.Hour)}
	f.gate.SetAdmit(refused)
	s1, _, err1 := f.client.Get(ctx, "/a", nil, true)
	s2, _, err2 := f.client.Send(ctx, http.MethodPost, "/b", nil)
	for _, err := range []error{err1, err2} {
		if !errors.Is(err, refused) || err.Error() != refused.Error() {
			t.Errorf("err = %v, want the gate's error unchanged", err)
		}
	}
	if s1 != 0 || s2 != 0 || len(f.requests()) != 0 || f.tokens.TokenCalls() != 0 || len(f.gate.Reports()) != 0 {
		t.Errorf("refused admission: statuses %d %d, %d requests, %d token calls, %d reports",
			s1, s2, len(f.requests()), f.tokens.TokenCalls(), len(f.gate.Reports()))
	}
	f.gate.SetAdmit(nil)
	if _, _, err := f.client.Get(ctx, "/a", nil, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.client.Send(ctx, http.MethodPost, "/b", nil); err != nil {
		t.Fatal(err)
	}
	admits := f.gate.Admits()
	if len(admits) != 4 {
		t.Fatalf("admits = %v, want 4", admits)
	}
	for _, a := range admits {
		if a != testForge {
			t.Errorf("admitted for %q, want %q", a, testForge)
		}
	}
	if n := len(f.requests()); n != 2 {
		t.Errorf("server saw %d requests, want 2", n)
	}
}

func TestTokenFailureNotSent(t *testing.T) {
	f := newFixture(t, ok)
	ctx := context.Background()
	failure := &external.TokenError{Failure: external.TokenUnobtainable, Text: "command failed"}
	f.tokens.SetToken(testForge, "", failure)
	s1, _, err1 := f.client.Get(ctx, "/a", nil, false)
	s2, _, err2 := f.client.Send(ctx, http.MethodPatch, "/b", map[string]int{"n": 1})
	for _, err := range []error{err1, err2} {
		if !errors.Is(err, failure) || err.Error() != failure.Error() || !errors.Is(err, external.ErrTokenInvalid) {
			t.Errorf("err = %v, want the token source's error unchanged", err)
		}
	}
	if s1 != 0 || s2 != 0 || len(f.requests()) != 0 || len(f.gate.Reports()) != 0 || len(f.gate.Admits()) != 2 {
		t.Errorf("token failure: statuses %d %d, %d requests, %d reports, %d admits",
			s1, s2, len(f.requests()), len(f.gate.Reports()), len(f.gate.Admits()))
	}
}

// TestEmptyTokenNotSent checks that an empty token from the source sends no
// request and fails as an unobtainable token.
func TestEmptyTokenNotSent(t *testing.T) {
	f := newFixture(t, ok)
	ctx := context.Background()
	f.tokens.SetToken(testForge, "", nil)
	s1, _, err1 := f.client.Get(ctx, "/a", nil, false)
	s2, _, err2 := f.client.Send(ctx, http.MethodPost, "/b", map[string]int{"n": 1})
	for _, err := range []error{err1, err2} {
		var te *external.TokenError
		if !errors.As(err, &te) || te.Failure != external.TokenUnobtainable || !errors.Is(err, external.ErrTokenInvalid) {
			t.Errorf("err = %v, want a *TokenError with TokenUnobtainable", err)
		}
	}
	if s1 != 0 || s2 != 0 || len(f.requests()) != 0 || len(f.gate.Reports()) != 0 {
		t.Errorf("empty token: statuses %d %d, %d requests, %d reports", s1, s2, len(f.requests()), len(f.gate.Reports()))
	}
}

func TestReportAfterEveryReply(t *testing.T) {
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			h := quotaHeaders(4999, reset)
			if r.Header.Get("If-None-Match") == `"v"` {
				respond(w, http.StatusNotModified, h, "")
				return
			}
			h.Set("ETag", `"v"`)
			respond(w, http.StatusOK, h, `{}`)
		case "/unauthorized":
			respond(w, http.StatusUnauthorized, nil, `{"message":"Bad credentials"}`)
		case "/limited":
			respond(w, http.StatusForbidden, quotaHeaders(0, reset), `{"message":"API rate limit exceeded"}`)
		case "/broken":
			respond(w, http.StatusInternalServerError, nil, "")
		default:
			hangUp(w, r)
		}
	})
	ctx := context.Background()
	c := f.client
	_, _, _ = c.Get(ctx, "/ok", nil, true)
	if s, _, _ := c.Get(ctx, "/ok", nil, true); s != http.StatusNotModified {
		t.Fatalf("second conditional read: status %d, want 304", s)
	}
	_, _, _ = c.Get(ctx, "/unauthorized", nil, false)
	_, _, _ = c.Get(ctx, "/limited", nil, false)
	_, _, _ = c.Send(ctx, http.MethodPost, "/broken", nil)
	_, _, _ = c.Get(ctx, "/hangup", nil, false)
	_, _, _ = c.Send(ctx, http.MethodPost, "/hangup", nil)

	quota := &forge.Quota{Limit: 5000, Remaining: 4999, Reset: reset}
	want := []forge.Reply{
		{Quota: quota},
		{Quota: quota},
		{TokenRejected: true},
		{Quota: &forge.Quota{Limit: 5000, Remaining: 0, Reset: reset}, Limited: true, ResumeAt: reset},
		{},
	}
	reports := f.gate.Reports()
	if len(reports) != len(want) {
		t.Fatalf("%d reports, want %d: %+v", len(reports), len(want), reports)
	}
	for i, w := range want {
		r := reports[i]
		if r.ForgeURL != testForge || !sameReply(r.Reply, w) {
			t.Errorf("report %d = %s %+v, want %+v", i, r.ForgeURL, r.Reply, w)
		}
	}
}

func sameReply(a, b forge.Reply) bool {
	if (a.Quota == nil) != (b.Quota == nil) {
		return false
	}
	if a.Quota != nil && (a.Quota.Limit != b.Quota.Limit || a.Quota.Remaining != b.Quota.Remaining || !a.Quota.Reset.Equal(b.Quota.Reset)) {
		return false
	}
	return a.Limited == b.Limited && a.ResumeAt.Equal(b.ResumeAt) && a.TokenRejected == b.TokenRejected
}

func TestRedirectSameOriginOnlyForReads(t *testing.T) {
	other, otherHits := otherServer(t)
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/old":
			http.Redirect(w, r, "/new", http.StatusMovedPermanently)
		case "/new":
			respond(w, http.StatusOK, nil, `{"moved":true}`)
		case "/away":
			respond(w, http.StatusFound, header("Location", other.URL+"/x"), "")
		}
	})
	if !other.Certificate().Equal(f.srv.Certificate()) {
		t.Fatal("the test servers do not share a certificate, so a followed redirect would fail for another reason")
	}
	ctx := context.Background()

	status, body, err := f.client.Get(ctx, "/old", nil, false)
	if err != nil || status != http.StatusOK || string(body) != `{"moved":true}` {
		t.Fatalf("Get /old = %d, %q, %v", status, body, err)
	}
	reqs := f.requests()
	if len(reqs) != 2 || reqs[1].URI != "/new" || !hasToken(reqs[1].Header) {
		t.Fatalf("the same-origin redirect was not followed with the token: %d requests", len(reqs))
	}

	status, body, err = f.client.Get(ctx, "/away", nil, false)
	var rejected *external.RejectedError
	if status != http.StatusFound || body != nil || !errors.As(err, &rejected) {
		t.Errorf("Get /away = %d, %q, %v; want 302 and a *RejectedError", status, body, err)
	}
	if n := otherHits(); n != 0 {
		t.Errorf("the other origin received %d requests", n)
	}
	if n := len(f.gate.Reports()); n != 2 {
		t.Errorf("%d reports, want one per call", n)
	}
}

func TestWritesNeverFollowRedirects(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/r/issues":
			respond(w, http.StatusTemporaryRedirect, header("Location", "/repositories/1/issues"), "")
		case "/repos/o/r/issues/1":
			respond(w, http.StatusMovedPermanently, header("Location", "/repositories/1/issues/1"), "")
		default:
			ok(w, r)
		}
	})
	ctx := context.Background()
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPost, "/repos/o/r/issues", http.StatusTemporaryRedirect},
		{http.MethodPatch, "/repos/o/r/issues/1", http.StatusMovedPermanently},
	} {
		status, body, err := f.client.Send(ctx, tc.method, tc.path, map[string]string{"state": "closed"})
		var rejected *external.RejectedError
		if status != tc.status || body != nil || !errors.As(err, &rejected) || !strings.Contains(rejected.Text, "renamed or moved") {
			t.Errorf("%s %s = %d, %q, %v; want %d and the moved-repository refusal", tc.method, tc.path, status, body, err, tc.status)
		}
	}
	if reqs := f.requests(); len(reqs) != 2 {
		t.Errorf("server saw %d requests, want 2 (no redirect followed)", len(reqs))
	}
	if n := len(f.gate.Reports()); n != 2 {
		t.Errorf("%d reports, want 2", n)
	}
}

func TestBodyLimit(t *testing.T) {
	const limit = 1024
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		n := limit
		if r.URL.Path == "/big" {
			n++
		}
		respond(w, http.StatusOK, nil, strings.Repeat("a", n))
	}, func(o *Options) { o.bodyLimit = limit })
	ctx := context.Background()

	status, body, err := f.client.Get(ctx, "/fits", nil, false)
	if err != nil || status != http.StatusOK || len(body) != limit {
		t.Errorf("Get /fits = %d, %d bytes, %v", status, len(body), err)
	}
	status, body, err = f.client.Get(ctx, "/big", nil, false)
	if status != http.StatusOK || body != nil || external.CauseOf(err) != external.CauseOther || !strings.Contains(fmt.Sprint(err), "/big") {
		t.Errorf("Get /big = %d, %d bytes, %v; want a plain error naming the path", status, len(body), err)
	}
	status, body, err = f.client.Send(ctx, http.MethodPost, "/big", nil)
	if status != http.StatusOK || body != nil || !errors.Is(err, external.ErrUnknown) {
		t.Errorf("Send /big = %d, %d bytes, %v; want ErrUnknown", status, len(body), err)
	}
	if n := len(f.gate.Reports()); n != 3 {
		t.Errorf("%d reports, want 3", n)
	}

	c, err := New(Options{
		ForgeURL: testForge, APIBase: DefaultAPIBase, Tokens: forgetest.NewTokenSource(),
		Gate: forgetest.NewGate(), Clock: clocktest.New(time.Now()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.limit != 64<<20 {
		t.Errorf("production body limit = %d, want 64 MiB", c.limit)
	}
}

type outcome struct {
	status int
	err    error
}

func TestRequestTimeLimit(t *testing.T) {
	entered := make(chan struct{}, 4)
	f := newFixture(t, func(_ http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-r.Context().Done()
	})
	ctx := context.Background()
	for _, write := range []bool{false, true} {
		done := make(chan outcome, 1)
		go func() {
			var o outcome
			if write {
				o.status, _, o.err = f.client.Send(ctx, http.MethodPost, "/slow", map[string]string{"a": "b"})
			} else {
				o.status, _, o.err = f.client.Get(ctx, "/slow", nil, false)
			}
			done <- o
		}()
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the request did not reach the server")
		}
		f.clock.Advance(19 * time.Second)
		select {
		case o := <-done:
			t.Fatalf("write=%v: ended after 19 s: %d, %v", write, o.status, o.err)
		case <-time.After(100 * time.Millisecond):
		}
		f.clock.Advance(time.Second)
		var o outcome
		select {
		case o = <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("write=%v: still running after 20 s", write)
		}
		want := external.ErrUnreachable
		if write {
			want = external.ErrUnknown
		}
		if o.status != 0 || !errors.Is(o.err, want) || errors.Is(o.err, context.DeadlineExceeded) {
			t.Errorf("write=%v: %d, %v; want %v", write, o.status, o.err, want)
		}
	}
	if n := len(f.gate.Reports()); n != 0 {
		t.Errorf("%d reports without a reply", n)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestReplyAfterTimeLimit checks that a reply handed back after the request's
// time limit fired counts as no reply.
func TestReplyAfterTimeLimit(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	// net/http hands back a reply that races the end of the request's context.
	for _, hc := range []*http.Client{f.client.reads, f.client.writes} {
		inner := hc.Transport
		hc.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := inner.RoundTrip(r)
			f.clock.Advance(requestTimeout)
			<-r.Context().Done()
			return resp, err
		})
	}
	ctx := context.Background()
	status, _, err := f.client.Get(ctx, "/late", nil, false)
	if status != 0 || !errors.Is(err, external.ErrUnreachable) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Get = %d, %v; want ErrUnreachable", status, err)
	}
	status, _, err = f.client.Send(ctx, http.MethodPost, "/late", map[string]string{"a": "b"})
	if status != 0 || !errors.Is(err, external.ErrUnknown) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Send = %d, %v; want ErrUnknown", status, err)
	}
	if n := len(f.gate.Reports()); n != 0 {
		t.Errorf("%d reports of replies after the time limit", n)
	}
}

func TestWriteNotSentIsUnreachable(t *testing.T) {
	// Without AllowLoopback egress refuses to connect to the test server.
	f := newFixture(t, ok, func(o *Options) { o.AllowLoopback = false })
	ctx := context.Background()
	status, _, err := f.client.Send(ctx, http.MethodPost, "/repos/o/r/issues", map[string]string{"title": "t"})
	if status != 0 || !errors.Is(err, external.ErrUnreachable) || errors.Is(err, external.ErrUnknown) {
		t.Errorf("Send = %d, %v; want ErrUnreachable", status, err)
	}
	status, _, err = f.client.Get(ctx, "/repos/o/r", nil, false)
	if status != 0 || !errors.Is(err, external.ErrUnreachable) {
		t.Errorf("Get = %d, %v; want ErrUnreachable", status, err)
	}

	g := newFixture(t, ok)
	ended, cancel := context.WithCancel(ctx)
	cancel()
	status, _, err = g.client.Send(ended, http.MethodPost, "/repos/o/r/issues", nil)
	if status != 0 || !errors.Is(err, external.ErrUnreachable) || !errors.Is(err, context.Canceled) || errors.Is(err, external.ErrUnknown) {
		t.Errorf("Send with an ended context = %d, %v; want ErrUnreachable and context.Canceled", status, err)
	}
	if n, m := len(f.requests())+len(g.requests()), len(f.gate.Reports())+len(g.gate.Reports()); n != 0 || m != 0 {
		t.Errorf("%d requests received, %d reports; want none", n, m)
	}
}

func TestWriteWithoutReplyIsUnknown(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			respond(w, http.StatusBadGateway, nil, `{"message":"Server Error"}`)
			return
		}
		hangUp(w, r)
	})
	ctx := context.Background()
	for _, tc := range []struct {
		path   string
		status int
	}{{"/hangup", 0}, {"/fail", http.StatusBadGateway}} {
		status, _, err := f.client.Send(ctx, http.MethodPost, tc.path, map[string]string{"a": "b"})
		if status != tc.status || !errors.Is(err, external.ErrUnknown) {
			t.Errorf("Send %s = %d, %v; want %d and ErrUnknown", tc.path, status, err, tc.status)
		}
		status, _, err = f.client.Get(ctx, tc.path, nil, false)
		if status != tc.status || !errors.Is(err, external.ErrUnreachable) {
			t.Errorf("Get %s = %d, %v; want %d and ErrUnreachable", tc.path, status, err, tc.status)
		}
	}
}

func TestRateLimitResumeAt(t *testing.T) {
	reset := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/retry-after":
			respond(w, http.StatusForbidden, header("Retry-After", "30"), `{"message":"secondary rate limit"}`)
		case "/reset":
			respond(w, http.StatusForbidden, quotaHeaders(0, reset), `{"message":"API rate limit exceeded"}`)
		default:
			respond(w, http.StatusTooManyRequests, nil, "")
		}
	})
	now := f.clock.Now()
	ctx := context.Background()
	resumeAt := func(path string, write bool) time.Time {
		t.Helper()
		var err error
		if write {
			_, _, err = f.client.Send(ctx, http.MethodPost, path, nil)
		} else {
			_, _, err = f.client.Get(ctx, path, nil, false)
		}
		var limited *external.RateLimitError
		if !errors.As(err, &limited) {
			t.Fatalf("%s: err = %v, want a *RateLimitError", path, err)
		}
		return limited.ResumeAt
	}
	check := func(name string, got, want time.Time) {
		t.Helper()
		if !got.Equal(want) {
			t.Errorf("%s: ResumeAt = %v, want %v", name, got, want)
		}
	}
	check("Retry-After", resumeAt("/retry-after", false), now.Add(30*time.Second))
	check("reset", resumeAt("/reset", true), reset)
	f.gate.SetState(testForge, forge.GateState{Mode: forge.GatePaused, ResumeAt: now.Add(10 * time.Minute)})
	check("gate state", resumeAt("/bare", false), now.Add(10*time.Minute))
	f.gate.SetState(testForge, forge.GateState{Mode: forge.GatePaused, ResumeAt: now.Add(-time.Minute)})
	check("past gate state", resumeAt("/bare", false), now.Add(time.Minute))
	f.gate.SetState(testForge, forge.GateState{Mode: forge.GateAvailable})
	check("fallback", resumeAt("/bare", true), now.Add(time.Minute))
}

func TestConditionalRequest(t *testing.T) {
	var flips atomic.Int32
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		inm := r.Header.Get("If-None-Match")
		switch r.URL.Path {
		case "/repos/o/r/issues":
			if inm == `"v1"` {
				respond(w, http.StatusNotModified, nil, "")
				return
			}
			respond(w, http.StatusOK, header("ETag", `"v1"`), `[{"number":1}]`)
		case "/flip":
			if flips.Add(1) == 1 {
				respond(w, http.StatusOK, header("ETag", `"f"`), `1`)
				return
			}
			respond(w, http.StatusOK, nil, `2`)
		case "/stale":
			respond(w, http.StatusNotModified, nil, "")
		}
	})
	ctx := context.Background()
	c := f.client
	q := url.Values{"state": {"all"}}
	status, body, err := c.Get(ctx, "/repos/o/r/issues", q, true)
	if err != nil || status != http.StatusOK || string(body) != `[{"number":1}]` {
		t.Fatalf("first read = %d, %q, %v", status, body, err)
	}
	body[0] = 'X'
	status, body, err = c.Get(ctx, "/repos/o/r/issues", q, true)
	if err != nil || status != http.StatusNotModified || string(body) != `[{"number":1}]` {
		t.Errorf("second read = %d, %q, %v; want 304 with the cached body", status, body, err)
	}
	if _, _, err = c.Get(ctx, "/repos/o/r/issues", url.Values{"state": {"open"}}, true); err != nil {
		t.Fatal(err)
	}
	reqs := f.requests()
	for i, want := range []string{"", `"v1"`, ""} {
		if got := reqs[i].Header.Get("If-None-Match"); got != want {
			t.Errorf("request %d (%s): If-None-Match %q, want %q", i, reqs[i].URI, got, want)
		}
	}

	for range 3 {
		if _, _, err = c.Get(ctx, "/flip", nil, true); err != nil {
			t.Fatal(err)
		}
	}
	reqs = f.requests()[3:]
	for i, want := range []string{"", `"f"`, ""} {
		if got := reqs[i].Header.Get("If-None-Match"); got != want {
			t.Errorf("/flip request %d: If-None-Match %q, want %q (a 200 without ETag drops the entry)", i, got, want)
		}
	}

	for _, conditional := range []bool{true, false} {
		status, body, err = c.Get(ctx, "/stale", nil, conditional)
		if status != http.StatusNotModified || body != nil || external.CauseOf(err) != external.CauseOther {
			t.Errorf("conditional=%v: 304 without a cached entry = %d, %q, %v; want a plain error", conditional, status, body, err)
		}
	}
}

func TestFreshReadBypassesCache(t *testing.T) {
	var n atomic.Int32
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == `"v1"` {
			respond(w, http.StatusNotModified, nil, "")
			return
		}
		respond(w, http.StatusOK, header("ETag", `"v1"`), fmt.Sprintf(`{"n":%d}`, n.Add(1)))
	})
	ctx := context.Background()
	c := f.client
	read := func(path string, conditional bool, wantStatus int, wantBody string) {
		t.Helper()
		status, body, err := c.Get(ctx, path, nil, conditional)
		if err != nil || status != wantStatus || string(body) != wantBody {
			t.Errorf("Get %s conditional=%v = %d, %q, %v; want %d, %q", path, conditional, status, body, err, wantStatus, wantBody)
		}
	}
	read("/r", true, http.StatusOK, `{"n":1}`)
	read("/r", false, http.StatusOK, `{"n":2}`)
	read("/r", true, http.StatusNotModified, `{"n":1}`)
	read("/s", false, http.StatusOK, `{"n":3}`)
	read("/s", true, http.StatusOK, `{"n":4}`)
	for i, want := range []string{"", "", `"v1"`, "", ""} {
		if got := f.requests()[i].Header.Get("If-None-Match"); got != want {
			t.Errorf("request %d: If-None-Match %q, want %q", i, got, want)
		}
	}
}

func TestSendReturnsReply(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			respond(w, http.StatusCreated, nil, `{"number":7}`)
		case http.MethodPatch:
			respond(w, http.StatusUnprocessableEntity, nil, `{"message":"Update is not a fast forward","documentation_url":"https://docs.github.com/rest/git/refs#update-a-reference"}`)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	ctx := context.Background()
	c := f.client
	payload := struct {
		Title string `json:"title"`
	}{"t"}
	status, body, err := c.Send(ctx, http.MethodPost, "/repos/o/r/issues", payload)
	if err != nil || status != http.StatusCreated || string(body) != `{"number":7}` {
		t.Errorf("POST = %d, %q, %v", status, body, err)
	}
	status, body, err = c.Send(ctx, http.MethodDelete, "/repos/o/r/git/refs/heads/x", nil)
	if err != nil || status != http.StatusNoContent || len(body) != 0 {
		t.Errorf("DELETE = %d, %q, %v", status, body, err)
	}
	status, body, err = c.Send(ctx, http.MethodPatch, "/repos/o/r/git/refs/heads/main", map[string]any{"sha": "abc", "force": false})
	var rejected *external.RejectedError
	if status != http.StatusUnprocessableEntity || body != nil || !errors.As(err, &rejected) || rejected.Text != "Update is not a fast forward" {
		t.Errorf("PATCH = %d, %q, %v; want 422 with GitHub's message", status, body, err)
	}
	reqs := f.requests()
	if len(reqs) != 3 || string(reqs[0].Body) != `{"title":"t"}` || len(reqs[1].Body) != 0 {
		t.Errorf("server saw %+v", reqs)
	}

	status, _, err = c.Send(ctx, http.MethodPost, "/repos/o/r/issues", func() {})
	if status != 0 || !errors.Is(err, external.ErrInvalid) || len(f.requests()) != 3 || len(f.gate.Admits()) != 3 {
		t.Errorf("unencodable payload = %d, %v; want ErrInvalid and nothing sent", status, err)
	}
}

func TestNoTokenInErrors(t *testing.T) {
	other := "ghs_" + strings.Repeat("Z9", 18)
	f := newFixture(t, func(w http.ResponseWriter, r *http.Request) {
		message := fmt.Sprintf(`{"message":"refused %s and %s"}`, r.Header.Get("Authorization"), other)
		switch r.URL.Path {
		case "/401":
			respond(w, http.StatusUnauthorized, nil, message)
		case "/403":
			respond(w, http.StatusForbidden, nil, message)
		case "/404":
			respond(w, http.StatusNotFound, nil, message)
		case "/422":
			respond(w, http.StatusUnprocessableEntity, nil, message)
		case "/500":
			respond(w, http.StatusInternalServerError, nil, message)
		case "/moved":
			respond(w, http.StatusMovedPermanently, header("Location", "/elsewhere"), message)
		default:
			hangUp(w, r)
		}
	})
	denied := newFixture(t, ok, func(o *Options) { o.AllowLoopback = false })
	ctx := context.Background()
	leaks := func(err error) bool {
		texts := []string{fmt.Sprint(err)}
		var rejected *external.RejectedError
		if errors.As(err, &rejected) {
			texts = append(texts, rejected.Text)
		}
		var te *external.TokenError
		if errors.As(err, &te) {
			texts = append(texts, te.Text)
		}
		for _, s := range texts {
			if strings.Contains(s, testToken) || strings.Contains(s, other) {
				return true
			}
		}
		return false
	}
	for _, p := range []string{"/401", "/403", "/404", "/422", "/500", "/moved", "/hangup"} {
		_, _, gerr := f.client.Get(ctx, p, url.Values{"q": {testToken}}, false)
		_, _, serr := f.client.Send(ctx, http.MethodPost, p, map[string]string{"t": testToken})
		for _, err := range []error{gerr, serr} {
			if err == nil {
				t.Errorf("%s: no error", p)
			} else if leaks(err) {
				t.Errorf("%s: a token is in the error text (cause %s)", p, external.CauseOf(err))
			}
		}
	}
	_, _, err := denied.client.Get(ctx, "/repos/o/r", url.Values{"q": {testToken, other}}, false)
	if !errors.Is(err, external.ErrUnreachable) || leaks(err) {
		t.Errorf("unsent read: cause %s, want unreachable without a token in the text", external.CauseOf(err))
	}
}

func TestClientConcurrentUse(t *testing.T) {
	var http1 atomic.Int32
	f := newHTTP2Fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			http1.Add(1)
		}
		if r.Method == http.MethodPost {
			respond(w, http.StatusCreated, nil, `{"ok":true}`)
			return
		}
		etag := `"` + r.URL.Path + `"`
		if r.Header.Get("If-None-Match") == etag {
			respond(w, http.StatusNotModified, nil, "")
			return
		}
		respond(w, http.StatusOK, header("ETag", etag), r.URL.Path)
	})
	ctx := context.Background()
	// One request first opens the connection the workers then share.
	if _, _, err := f.client.Get(ctx, "/r/0", nil, false); err != nil {
		t.Fatal(err)
	}
	const workers, rounds = 16, 20
	var wg sync.WaitGroup
	for g := range workers {
		wg.Go(func() {
			for i := range rounds {
				path := fmt.Sprintf("/r/%d", (g+i)%4)
				var status int
				var body []byte
				var err error
				switch i % 3 {
				case 0:
					status, body, err = f.client.Get(ctx, path, nil, true)
				case 1:
					status, body, err = f.client.Get(ctx, path, nil, false)
				default:
					status, body, err = f.client.Send(ctx, http.MethodPost, "/w", map[string]int{"i": i})
					path = `{"ok":true}`
				}
				if err != nil || string(body) != path || (status != http.StatusOK && status != http.StatusNotModified && status != http.StatusCreated) {
					t.Errorf("worker %d round %d: %d, %q, %v", g, i, status, body, err)
				}
			}
		})
	}
	wg.Wait()
	if n, m := len(f.gate.Reports()), len(f.gate.Admits()); n != workers*rounds+1 || m != workers*rounds+1 {
		t.Errorf("%d reports, %d admits; want %d each", n, m, workers*rounds+1)
	}
	if n := http1.Load(); n != 0 {
		t.Errorf("%d requests did not use HTTP/2", n)
	}
}
