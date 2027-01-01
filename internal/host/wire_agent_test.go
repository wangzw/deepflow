package host

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	agentassembly "github.com/wangzw/deepflow/internal/agent/assembly"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// agentEntries returns the production wiring list with agent's own entry and
// no test verifier, extra, and the stand-ins asmStubs adds for the modules
// that no entry wires.
func agentEntries(extra ...wiringEntry) []wiringEntry {
	return asmStubs(append(slices.Clone(wiring), extra...))
}

// agentEntry returns agent's production wiring entry.
func agentEntry(t *testing.T) wiringEntry {
	t.Helper()
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == agent.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", agent.ModuleName)
	}
	return wiring[at]
}

// TestAgentWiringEntry checks agent's wiring entry: its place in the module
// order, the modules it returns, the options it derives from the
// configuration with an IPv6 address bracketed, and a bad value refused
// naming the field.
func TestAgentWiringEntry(t *testing.T) {
	entry := agentEntry(t)
	index := func(module string) int {
		return slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == module })
	}
	if at := index(agent.ModuleName); at <= index(telemetry.ModuleName) || at >= index(exec.ModuleName) {
		t.Errorf("agent's entry is at %d, telemetry's at %d, exec's at %d; want it after telemetry and before exec",
			at, index(telemetry.ModuleName), index(exec.ModuleName))
	}

	cfg := asmConfig(t)
	cfg.Network.SandboxAddress = netip.MustParseAddrPort("[fd00::1]:17400")
	cfg.Sandbox.DefaultImage = "registry.example/base:1"
	cfg.Sessions.TranscriptRetentionDays = 30
	modules, err := entry.build(wireInput{cfg: cfg})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{agent.ModuleName, agent.ModuleName + ".assistant", agent.ModuleName + ".verifier", agentTenancyModule}
	if got := asmModuleNames(modules); !slices.Equal(got, want) {
		t.Errorf("modules %v, want %v", got, want)
	}
	wantOptions := agentassembly.Options{
		MCPURL:            "http://[fd00::1]:17400/mcp",
		TelemetryURL:      "http://[fd00::1]:17400/otel/v1/logs",
		ClaudeConfigDir:   cfg.Paths.ClaudeConfigDir,
		ServiceDir:        cfg.Paths.ServiceDir,
		ServiceMemoryDir:  filepath.Join(cfg.Paths.MemoryRoot, "service"),
		DefaultImage:      "registry.example/base:1",
		CleanupPeriodDays: 30,
		ToolsEndpoint:     "tools",
	}
	if got := agentOptions(cfg); got != wantOptions {
		t.Errorf("options %+v, want %+v", got, wantOptions)
	}
	cfg.Network.SandboxAddress = netip.MustParseAddrPort("192.0.2.7:17400")
	if got := agentOptions(cfg); got.MCPURL != "http://192.0.2.7:17400/mcp" || got.TelemetryURL != "http://192.0.2.7:17400/otel/v1/logs" {
		t.Errorf("URLs %q and %q for an IPv4 address", got.MCPURL, got.TelemetryURL)
	}

	bad := asmConfig(t)
	bad.Sandbox.DefaultImage = ""
	if _, err := entry.build(wireInput{cfg: bad}); err == nil || !strings.Contains(err.Error(), "DefaultImage") {
		t.Errorf("build with no default image: %v, want an error naming DefaultImage", err)
	}
}

// agentRouter is a Router whose endpoints record the names of the layers
// used on them.
type agentRouter struct {
	mu   sync.Mutex
	used map[string][]string
}

func (r *agentRouter) Endpoint(name string) (speedhttp.Endpoint, error) {
	return agentEndpoint{r: r, name: name}, nil
}

func (r *agentRouter) Endpoints() []string { return []string{endpointTelemetry, endpointTools} }

type agentEndpoint struct {
	r    *agentRouter
	name string
}

func (agentEndpoint) Route(string, string, ...gin.HandlerFunc) {}

func (e agentEndpoint) Use(mw speedhttp.Middleware) {
	e.r.mu.Lock()
	defer e.r.mu.Unlock()
	e.r.used[e.name] = append(e.r.used[e.name], mw.Name)
}

func (agentEndpoint) Accepting() bool { return false }

// TestAgentTenancyLayers checks that host.agent-tenancy puts agent's tenant
// layer once on the tools endpoint and once on the telemetry endpoint, and on
// no other endpoint.
func TestAgentTenancyLayers(t *testing.T) {
	router := &agentRouter{used: map[string][]string{}}
	glue := agentTenancy(asmConfig(t))
	reg := core.New()
	reg.Register(core.Module{
		Name:     "agenttest.router",
		Provides: []core.Provision{{Token: (*speedhttp.Router)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return router, nil },
	})
	reg.Register(core.Module{
		Name:     "agenttest.catalog",
		Provides: []core.Provision{{Token: (*tenant.Catalog)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return struct{ tenant.Catalog }{}, nil },
	})
	reg.Register(glue)
	err := reg.Drive(t.Context(), core.Drive{Depth: core.StageInit, Participants: []string{"agenttest.router", "agenttest.catalog", glue.Name}})
	if err != nil {
		t.Fatal(err)
	}
	layer := agentassembly.TenantLayer(nil).Name
	want := map[string][]string{endpointTools: {layer}, endpointTelemetry: {layer}}
	router.mu.Lock()
	defer router.mu.Unlock()
	if !reflect.DeepEqual(router.used, want) {
		t.Errorf("layers used per endpoint %v, want %v", router.used, want)
	}
}

// TestAgentWired checks a running service with agent's production entry: the
// registry resolves agent's seven capabilities, the run scheme is guarded on
// the endpoints sessions call, no OAuth discovery address is mounted, the
// service memory directory exists with its mode, and the service log holds no
// Warn or Error record.
func TestAgentWired(t *testing.T) {
	cfg := asmConfig(t)
	type resolved struct {
		kinds []string
		err   error
	}
	got := make(chan resolved, 1)
	probe := asmEntry("agenttest-probe", core.Module{
		Name: "agenttest.probe",
		Requires: []core.Requirement{
			{Token: (*agent.Sessions)(nil)},
			{Token: (*agent.AssistantSessions)(nil)},
			{Token: (*agent.Reads)(nil)},
			{Token: (*agent.TelemetrySupport)(nil)},
			{Token: (*agent.Callers)(nil)},
			{Token: (*querykind.Source)(nil)},
			{Token: (*authn.Verifier)(nil)},
		},
		Start: func(_ context.Context, reg *core.Registry, _ any) error {
			var r resolved
			_, e1 := core.Resolve[agent.Sessions](reg)
			_, e2 := core.Resolve[agent.AssistantSessions](reg)
			_, e3 := core.Resolve[agent.Reads](reg)
			_, e4 := core.Resolve[agent.TelemetrySupport](reg)
			_, e5 := core.Resolve[agent.Callers](reg)
			_, e6 := core.Resolve[authn.Verifier](reg)
			r.err = errors.Join(e1, e2, e3, e4, e5, e6)
			for _, s := range core.ResolveAll[querykind.Source](reg) {
				for _, k := range s.Kinds() {
					r.kinds = append(r.kinds, k.Descriptor().Name)
				}
			}
			got <- r
			return nil
		},
	})
	watch := newServeWatch()
	run := serveRunOf(t, cfg, watch, agentEntries(watch.entry(), probe))
	open := run.waitOpen(t)

	r := <-got
	if r.err != nil {
		t.Errorf("resolving agent's capabilities: %v", r.err)
	}
	if !slices.ContainsFunc(r.kinds, func(k string) bool { return strings.HasPrefix(k, agent.ModuleName+".") }) {
		t.Errorf("query kinds %v, want agent's", r.kinds)
	}

	dir := filepath.Join(cfg.Paths.MemoryRoot, "service")
	if info, err := os.Stat(dir); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Errorf("service memory directory %s: %v, %v; want a directory with mode 0700", dir, info, err)
	}

	token := "dfr_" + strings.Repeat("A", 43)
	json := map[string]string{"Content-Type": "application/json"}
	for _, req := range []struct {
		name, path string
		header     map[string]string
	}{
		{"MCP with an unknown token", mcpServerPath, map[string]string{"Content-Type": "application/json", "Authorization": asmRunScheme + " " + token}},
		{"tool without a token", "/api/tools/agent/ask_question", json},
		{"telemetry without a token", telemetry.ReceivePath, json},
	} {
		resp := serveDo(t, http.MethodPost, open.sessions, req.path, "", req.header, "{}")
		scheme, _, _ := strings.Cut(resp.header.Get("WWW-Authenticate"), " ")
		if resp.status != http.StatusUnauthorized || !strings.EqualFold(scheme, asmRunScheme) {
			t.Errorf("%s: POST %s: status %d, WWW-Authenticate %q, want 401 asking for %s",
				req.name, req.path, resp.status, resp.header.Get("WWW-Authenticate"), asmRunScheme)
		}
	}
	for _, path := range []string{"/.well-known/oauth-authorization-server", "/.well-known/oauth-protected-resource/mcp"} {
		if resp := serveDo(t, http.MethodGet, open.sessions, path, "", nil, ""); resp.status != http.StatusNotFound {
			t.Errorf("GET %s on the sessions listener: status %d, want 404", path, resp.status)
		}
	}

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	asmHealthy(t, cfg)
}

// TestAgentLogsToServiceLog checks that what agent's runner logs reaches the
// service log with module agent: a first run leaves a run-token credential
// of a run that does not exist, and agent deletes it at the next start and
// logs that it did.
func TestAgentLogsToServiceLog(t *testing.T) {
	cfg := asmConfig(t)
	run := strings.ReplaceAll(string(ids.New[ids.RunID]()), "-", "")
	seed := asmEntry("agenttest-seed", core.Module{
		Name:     "agenttest.seed",
		Requires: []core.Requirement{{Token: (*tenant.Catalog)(nil)}, {Token: (*credential.Credentials)(nil)}},
		Start: func(ctx context.Context, reg *core.Registry, _ any) error {
			roster, err := core.Resolve[tenant.Catalog](reg)
			if err != nil {
				return err
			}
			scoped, err := roster.Enter(ctx, singleTenantID)
			if err != nil {
				return err
			}
			store, err := core.Resolve[credential.Credentials](reg)
			if err != nil {
				return err
			}
			_, err = store.Create(scoped, credential.Spec{
				Name: "named:" + agent.RunTokenVariablePrefix + run, Kind: "static",
				Fields: map[string][]byte{"value": []byte("left-over")},
			})
			return err
		},
	})
	if err := asmStart(t, cfg, func(_ context.Context, a *assembly) error { a.markStopping(); return nil }, seed); err != nil {
		t.Fatal(err)
	}

	watch := newServeWatch()
	started := serveRunOf(t, cfg, watch, agentEntries(watch.entry()))
	started.waitOpen(t)
	if err := started.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	var found bool
	for line := range strings.Lines(string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v", err)
		}
		found = found || (record["module"] == agent.ModuleName && record["msg"] == "runner: deleted left-over run-token credentials")
	}
	if !found {
		t.Errorf("the service log has no record of agent deleting the left-over credential with module %s", agent.ModuleName)
	}
}
