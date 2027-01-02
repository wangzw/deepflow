package host

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
)

const (
	// dashboardAPIRoot is the root of dashboard's routes on the browser
	// listener.
	dashboardAPIRoot = "/api/v1"
	// dashboardUnknownConversation is a conversation identifier intake never
	// issued.
	dashboardUnknownConversation = "55555555-5555-4555-8555-555555555555"
	// dashboardSecret is the text of the error flow's failing read returns.
	dashboardSecret = "dashboardtest-secret-3f9c"
	// dashboardReadFailure is dashboard's fixed text for a failed read of the
	// dispatch-stop block, which reads flow's projects.
	dashboardReadFailure = "dashboard: read block " + string(dashboard.BlockDispatchStop)
)

// dashboardPageVersion matches the page-version meta of the page's entry
// document.
var dashboardPageVersion = regexp.MustCompile(`<meta name="page-version" content="([^"]*)">`)

// dashboardFirstEvent opens dashboard's stream on the browser listener at
// address and returns the name and data of its first event, or ok false when
// the stream ends before one. The test fails when the stream does not answer
// 200, or when neither happens within serveWait.
func dashboardFirstEvent(t *testing.T, address string) (name, data string, ok bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), serveWait)
	defer cancel()
	target := "http://" + address + dashboardAPIRoot + dashboard.PathStream
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s: status %d, body %.300s; want 200", target, resp.StatusCode, raw)
	}
	var lines []string
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, 1<<22)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if name != "" || len(lines) > 0 {
				return name, strings.Join(lines, "\n"), true
			}
		case strings.HasPrefix(line, "event:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			lines = append(lines, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if ctx.Err() != nil {
		t.Fatalf("GET %s: no event and no end within %v", target, serveWait)
	}
	return "", "", false
}

// TestDashboardWired checks that dashboard's entry heads the wiring list and
// builds the dashboard module alone, whose routes' Spec names the browser
// listener's API endpoint.
func TestDashboardWired(t *testing.T) {
	if len(wiring) == 0 || wiring[0].module != dashboard.ModuleName {
		var names []string
		for _, e := range wiring {
			names = append(names, e.module)
		}
		t.Fatalf("wiring entries %v, want %s first", names, dashboard.ModuleName)
	}
	modules, err := wiring[0].build(wireInput{cfg: asmConfig(t), listenersOpen: make(chan struct{})})
	if err != nil || len(modules) != 1 || modules[0].Name != dashboard.ModuleName {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, dashboard.ModuleName)
	}
	var endpoints []string
	for _, res := range modules[0].Resources {
		if spec, ok := res.(speedhttp.Spec); ok {
			endpoints = append(endpoints, spec.Endpoint)
		}
	}
	if !slices.Equal(endpoints, []string{endpointBrowserAPI}) {
		t.Errorf("the module's Specs name the endpoints %v, want %s only", endpoints, endpointBrowserAPI)
	}
}

// TestDashboardServesPageAndStream checks, on a running service, that the
// page the browser listener serves and the stream's snapshot carry the same
// page version, that the snapshot holds every block, and that the stream
// refuses a foreign host.
func TestDashboardServesPageAndStream(t *testing.T) {
	cfg := asmConfig(t)
	run := serveStart(t, cfg, newAsmVerifier())
	open := run.waitOpen(t)

	page := serveDo(t, http.MethodGet, open.browser, servePagePath, "", nil, "")
	meta := dashboardPageVersion.FindStringSubmatch(page.body)
	if page.status != http.StatusOK || meta == nil || meta[1] != dashboard.PageVersion() {
		t.Fatalf("GET %s: status %d, page-version meta %q; want 200 with %q", servePagePath, page.status, meta, dashboard.PageVersion())
	}

	name, data, ok := dashboardFirstEvent(t, open.browser)
	if !ok || name != "snapshot" {
		t.Fatalf("the stream's first event is %q (sent %v), want a snapshot", name, ok)
	}
	var snap dashboard.SnapshotEvent
	if err := json.Unmarshal([]byte(data), &snap); err != nil {
		t.Fatalf("decoding the snapshot: %v", err)
	}
	got := slices.Sorted(maps.Keys(snap.Blocks))
	if want := slices.Sorted(slices.Values(dashboard.BlockNames())); len(got) != 10 || !slices.Equal(got, want) {
		t.Errorf("the snapshot has the blocks %v, want the ten blocks %v", got, want)
	}
	if snap.PageVersion != meta[1] {
		t.Errorf("the snapshot's page version is %q, the page's %q", snap.PageVersion, meta[1])
	}

	r := serveDo(t, http.MethodGet, open.browser, dashboardAPIRoot+dashboard.PathStream, "evil.example", nil, "")
	if r.status != http.StatusForbidden || !strings.Contains(r.body, "urn:speed:http:host-not-allowed") {
		t.Errorf("the stream for evil.example: status %d, body %s; want 403 host-not-allowed", r.status, r.body)
	}

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	asmHealthy(t, cfg)
}

// TestDashboardConversationRoutes checks, on a running service, that a
// conversation route on the browser listener reaches intake, which knows no
// such conversation.
func TestDashboardConversationRoutes(t *testing.T) {
	cfg := asmConfig(t)
	run := serveStart(t, cfg, newAsmVerifier())
	open := run.waitOpen(t)

	path := dashboardAPIRoot + "/conversations/" + dashboardUnknownConversation + "/messages?before=1"
	r := serveDo(t, http.MethodGet, open.browser, path, "", nil, "")
	var problem struct {
		Type string `json:"type"`
	}
	err := json.Unmarshal([]byte(r.body), &problem)
	if r.status != http.StatusNotFound || err != nil || problem.Type != dashboard.ProblemConversationNotFound ||
		!strings.HasPrefix(r.header.Get("Content-Type"), "application/problem+json") {
		t.Errorf("GET %s: status %d, content type %q, body %s; want the 404 problem %s", path, r.status,
			r.header.Get("Content-Type"), r.body, dashboard.ProblemConversationNotFound)
	}

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	asmHealthy(t, cfg)
}

// TestDashboardReadFailureLogged checks, on a running service whose flow
// fails every read of the projects with an error whose text is a secret, that
// the stream ends before its snapshot, that the service log records the
// failure with dashboard's fixed text, and that the secret appears nowhere in
// the service log.
func TestDashboardReadFailureLogged(t *testing.T) {
	cfg := asmConfig(t)
	failing := &flowtest.Fake{}
	failing.FailMethod("Projects", errors.New(dashboardSecret))
	flowEntry := asmEntry("dashboardtest-flow", core.Module{
		Name:     "dashboardtest.flow",
		Provides: []core.Provision{{Token: (*flow.Service)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return failing, nil },
	})
	run := serveStart(t, cfg, newAsmVerifier(), flowEntry)
	open := run.waitOpen(t)

	if name, _, ok := dashboardFirstEvent(t, open.browser); ok {
		t.Errorf("the stream sent %q, want it to end before any event", name)
	}
	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}

	text := string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))
	recorded := false
	for line := range strings.Lines(text) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v: %q", err, line)
		}
		if e, _ := record["error"].(string); strings.Contains(e, dashboardReadFailure) {
			recorded = true
		}
	}
	if !recorded {
		t.Errorf("no service log record has an error holding %q; the log holds:\n%s", dashboardReadFailure, text)
	}
	if strings.Contains(text, dashboardSecret) {
		t.Errorf("the service log holds the secret %q:\n%s", dashboardSecret, text)
	}
}
