package host

import (
	"io/fs"
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/dashboard"
)

// browserPageUnrouted is a path under /api that no module routes.
const browserPageUnrouted = "/api/v1/browserpage/unrouted"

// TestBrowserPageServed checks, on a running service, that the browser
// listener's page endpoint answers with dashboard's embedded page, that a
// path under /api belongs to the API endpoint, where a route sees the single
// tenant, that both endpoints carry the page's headers, and that both refuse
// a foreign host.
func TestBrowserPageServed(t *testing.T) {
	cfg := asmConfig(t)
	run := serveStart(t, cfg, newAsmVerifier(), serveBrowserEntry(false, nil))
	open := run.waitOpen(t)

	entry, err := fs.ReadFile(dashboard.Assets(), "index.html")
	if err != nil {
		t.Fatal(err)
	}
	if meta := `<meta name="page-version" content="` + dashboard.PageVersion() + `">`; !strings.Contains(string(entry), meta) {
		t.Fatalf("the embedded index.html does not hold %s", meta)
	}
	headers := func(t *testing.T, what string, r serveResponse) {
		t.Helper()
		if got := r.header.Get("Content-Security-Policy"); got != dashboard.ContentSecurityPolicy {
			t.Errorf("%s: Content-Security-Policy %q, want %q", what, got, dashboard.ContentSecurityPolicy)
		}
		if got := r.header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("%s: X-Content-Type-Options %q, want nosniff", what, got)
		}
	}
	jsonBody := map[string]string{"Content-Type": "application/json"}

	t.Run("page", func(t *testing.T) {
		r := serveDo(t, http.MethodGet, open.browser, servePagePath, "", nil, "")
		if r.status != http.StatusOK || r.body != string(entry) {
			t.Errorf("GET %s: status %d, body %.200q; want 200 with the embedded index.html", servePagePath, r.status, r.body)
		}
		headers(t, "GET "+servePagePath, r)
	})

	t.Run("api", func(t *testing.T) {
		r := serveDo(t, http.MethodGet, open.browser, browserPageUnrouted, "", nil, "")
		if r.status != http.StatusNotFound || !strings.HasPrefix(r.header.Get("Content-Type"), "application/problem+json") ||
			r.body == string(entry) {
			t.Errorf("GET %s: status %d, content type %q, body %.200q; want the API endpoint's 404 problem", browserPageUnrouted,
				r.status, r.header.Get("Content-Type"), r.body)
		}
		headers(t, "GET "+browserPageUnrouted, r)

		r = serveDo(t, http.MethodPost, open.browser, serveAPIPath, "", jsonBody, "{}")
		if r.status != http.StatusOK || r.header.Get(serveTenantHeader) != singleTenantID {
			t.Errorf("POST %s: status %d, tenant %q, body %s; want 200 in tenant %s", serveAPIPath, r.status,
				r.header.Get(serveTenantHeader), r.body, singleTenantID)
		}
		headers(t, "POST "+serveAPIPath, r)
	})

	t.Run("foreign host", func(t *testing.T) {
		for _, req := range []struct{ method, path string }{{http.MethodGet, servePagePath}, {http.MethodPost, serveAPIPath}} {
			r := serveDo(t, req.method, open.browser, req.path, "evil.example", jsonBody, "{}")
			if r.status != http.StatusForbidden || !strings.Contains(r.body, "urn:speed:http:host-not-allowed") {
				t.Errorf("%s %s for evil.example: status %d, body %s; want 403 host-not-allowed", req.method, req.path, r.status, r.body)
			}
		}
	})

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	asmHealthy(t, cfg)
}
