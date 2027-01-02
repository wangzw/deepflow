package host

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/webui"
)

// asmDocConfig returns a validated-looking Config whose directories and
// program files live under a new temporary directory, with both listeners on
// loopback addresses and the database's slow-statement threshold above what a
// statement takes on a busy machine.
func asmDocConfig(t *testing.T) Config {
	t.Helper()
	root := t.TempDir()
	dir := func(elem ...string) string {
		path := filepath.Join(append([]string{root}, elem...)...)
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
		return path
	}
	programs := dir("programs")
	program := func(name string) string {
		path := filepath.Join(programs, name)
		if err := os.WriteFile(path, []byte("asm-doc "+name+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	project := dir("projects", "web")
	claude := dir("claude")
	memoryRoot := dir("memory")
	service := dir("service")
	return Config{
		Paths: PathsConfig{
			DataDir:           filepath.Join(root, "data"),
			ProgramDir:        programs,
			ProjectRoots:      map[string]string{"web": project},
			ServiceDir:        service,
			MemoryRoot:        memoryRoot,
			ClaudeConfigDir:   claude,
			CredentialsDir:    dir("credentials"),
			KnownHosts:        filepath.Join(root, "known_hosts"),
			SSHAgent:          &SSHAgent{Name: "host-agent", Socket: filepath.Join(root, "agent.sock")},
			EncryptionKeyFile: filepath.Join(root, "data", "encryption.key"),
		},
		MountSources: []MountSource{
			{Name: mountSourceClaudeConfig, Root: claude, Setting: "paths.claude-config-dir", Auto: true},
			{Name: mountSourceMemory, Root: memoryRoot, Setting: "paths.memory-root", Auto: true},
			{Name: mountSourcePrograms, Root: programs, Setting: "paths.program-dir", Auto: true},
			{Name: mountSourceService, Root: service, Setting: "paths.service-dir", Auto: true},
			{Name: "web", Root: project, Setting: "paths.project-roots.web"},
		},
		Network: NetworkConfig{
			ListenAddress:        netip.MustParseAddrPort("127.0.0.1:17400"),
			BrowserListenAddress: netip.MustParseAddrPort("127.0.0.1:17401"),
			SandboxAddress:       netip.MustParseAddrPort("127.0.0.1:17400"),
			SandboxNetwork:       "asm-doc-net",
			DrainTimeout:         7 * time.Second,
			WriteTimeout:         11 * time.Second,
		},
		Sandbox: SandboxConfig{
			DefaultImage:      "registry.example/deepflow/sandbox:1",
			AllowedImages:     []string{"registry.example/deepflow/*", "registry.example/tools/lint:2"},
			Deployment:        "asm-doc",
			Supervisors:       map[string]string{"amd64": program("supervisor-amd64"), "arm64": program("supervisor-arm64")},
			Helpers:           map[string]string{"amd64": program("helper-amd64"), "arm64": program("helper-arm64")},
			HelperRetry:       3 * time.Minute,
			DockerHost:        "unix:///run/asm-doc/docker.sock",
			ReconcileInterval: 90 * time.Second,
			MaxSandboxes:      4,
		},
		Sessions: SessionsConfig{
			CheckInterval:               time.Minute,
			LeftoverSandboxGrace:        10 * time.Minute,
			AssistantSilentFor:          30 * time.Minute,
			AssistantStopGrace:          5 * time.Minute,
			AssistantInvalidResultLimit: 3,
			TranscriptRetentionDays:     365,
		},
		Telemetry: TelemetryConfig{
			RawEventRetention: 2160 * time.Hour,
			CommandTextLimit:  16384,
			QueueLimit:        10000,
			RequestSizeLimit:  2000000,
		},
		Database: DatabaseConfig{SlowStatementThreshold: 5 * time.Second},
		Log:      LogConfig{Level: "debug", MaxSizeMB: 7, MaxFiles: 3},
	}
}

// asmDocPrepare prepares the data directory of cfg and returns the database
// setup and the service log's path.
func asmDocPrepare(t *testing.T, cfg Config) (*DatabaseSetup, string) {
	t.Helper()
	logFile, err := PrepareServiceLog(cfg.Paths.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	setup, err := PrepareDatabase(cfg.Paths.DataDir, cfg.Paths.EncryptionKeyFile)
	if err != nil {
		t.Fatal(err)
	}
	return setup, logFile
}

// asmDocDecode returns v as JSON decodes it: numbers as float64, lists as
// []any, maps as map[string]any.
func asmDocDecode(t *testing.T, v any) map[string]any {
	t.Helper()
	data, ok := v.([]byte)
	if !ok {
		var err error
		if data, err = json.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decoding a document: %v", err)
	}
	return out
}

// asmDocDocument builds the speed document of cfg, checks that its db section
// is setup's, and returns the rest decoded.
func asmDocDocument(t *testing.T, cfg Config, withDocker bool) map[string]any {
	t.Helper()
	setup, logFile := asmDocPrepare(t, cfg)
	data, err := speedDocument(cfg, setup, logFile, withDocker)
	if err != nil {
		t.Fatal(err)
	}
	doc := asmDocDecode(t, data)
	if !reflect.DeepEqual(doc["db"], asmDocDecode(t, map[string]any{"db": setup.DBSection()})["db"]) {
		t.Error("the db section differs from DatabaseSetup.DBSection")
	}
	delete(doc, "db")
	return doc
}

func asmDocMap(t *testing.T, v any, path ...string) map[string]any {
	t.Helper()
	for _, key := range path {
		m, ok := v.(map[string]any)
		if !ok {
			t.Fatalf("%s is not a map", strings.Join(path, "."))
		}
		v = m[key]
	}
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is not a map", strings.Join(path, "."))
	}
	return m
}

func asmDocStrings(t *testing.T, v any) []string {
	t.Helper()
	list, ok := v.([]any)
	if !ok {
		t.Fatalf("%v is not a list", v)
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("%v is not a list of strings", v)
		}
		out = append(out, s)
	}
	return out
}

// TestSpeedDocument checks that every key of the inner registry's document
// carries its value from the configuration, and which sections depend on the
// SSH agent, the Docker host and the sandbox backend.
func TestSpeedDocument(t *testing.T) {
	base := asmDocConfig(t)
	mountRoots := map[string]any{}
	for _, s := range base.MountSources {
		mountRoots[s.Name] = s.Root
	}
	full := func(t *testing.T, logFile string) map[string]any {
		listener := func(address string) map[string]any {
			return map[string]any{"address": address, "write-timeout": "11s", "drain-timeout": "7s"}
		}
		return asmDocDecode(t, map[string]any{
			"log": map[string]any{
				"level": "debug",
				"outputs": []any{map[string]any{
					"to": "file", "format": "json", "path": logFile,
					"max-size-mb": 7, "max-files": 3, "max-age-days": 0,
				}},
			},
			"http": map[string]any{
				"listeners": map[string]any{
					"sessions": listener("127.0.0.1:17400"),
					"browser":  listener("127.0.0.1:17401"),
				},
				"endpoints": map[string]any{
					"mcp":         map[string]any{"listener": "sessions", "prefixes": []any{"/mcp"}},
					"tools":       map[string]any{"listener": "sessions", "prefixes": []any{"/api/tools"}},
					"telemetry":   map[string]any{"listener": "sessions", "prefixes": []any{"/otel"}, "max-body-bytes": 0},
					"browser":     map[string]any{"listener": "browser", "prefixes": []any{"/"}},
					"browser-api": map[string]any{"listener": "browser", "prefixes": []any{"/api"}},
				},
				"hostguard": map[string]any{"endpoints": map[string]any{
					"browser":     map[string]any{"allow-hosts": []any{"localhost", "127.0.0.1", "::1"}},
					"browser-api": map[string]any{"allow-hosts": []any{"localhost", "127.0.0.1", "::1"}},
				}},
			},
			"tenant": map[string]any{"resolve": map[string]any{"endpoints": []any{"browser", "browser-api"}, "extractor": "single-tenant"}},
			"authn":  map[string]any{"gate": map[string]any{"endpoints": []any{"mcp", "tools", "telemetry"}}},
			"mcp":    map[string]any{"servers": map[string]any{"deepflow": map[string]any{"endpoint": "mcp", "path": "/mcp"}}},
			"webui":  map[string]any{"endpoint": "browser"},
			"sandbox": map[string]any{
				"docker": map[string]any{
					"host":             "unix:///run/asm-doc/docker.sock",
					"deployment":       "asm-doc",
					"network":          "asm-doc-net",
					"isolated-network": "asm-doc-net-isolated",
					"mount-sources":    mountRoots,
				},
				"manager": map[string]any{
					"images":             []any{"registry.example/deepflow/*", "registry.example/tools/lint:2"},
					"supervisor":         map[string]any{"amd64": base.Sandbox.Supervisors["amd64"], "arm64": base.Sandbox.Supervisors["arm64"]},
					"reconcile-interval": "1m30s",
				},
			},
			"credential": map[string]any{
				"delivery": map[string]any{"helper": map[string]any{"amd64": base.Sandbox.Helpers["amd64"], "arm64": base.Sandbox.Helpers["arm64"]}},
				"manager": map[string]any{"kinds": map[string]any{"ssh-agent": map[string]any{"agents": map[string]any{
					"host-agent": map[string]any{"socket": base.Paths.SSHAgent.Socket, "tenants": []any{"deepflow"}},
				}}}},
			},
			"audit": map[string]any{"journal": map[string]any{"statements": false}},
		})
	}
	cases := []struct {
		name       string
		edit       func(*Config)
		withDocker bool
		want       func(*testing.T, map[string]any)
	}{
		{name: "every section", withDocker: true, want: func(*testing.T, map[string]any) {}},
		{
			name:       "no ssh agent",
			edit:       func(c *Config) { c.Paths.SSHAgent = nil },
			withDocker: true,
			want:       func(t *testing.T, doc map[string]any) { delete(asmDocMap(t, doc, "credential"), "manager") },
		},
		{
			name:       "local docker socket",
			edit:       func(c *Config) { c.Sandbox.DockerHost = "" },
			withDocker: true,
			want:       func(t *testing.T, doc map[string]any) { delete(asmDocMap(t, doc, "sandbox", "docker"), "host") },
		},
		{
			name: "substituted backend",
			want: func(t *testing.T, doc map[string]any) { delete(asmDocMap(t, doc, "sandbox"), "docker") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.Paths.DataDir = filepath.Join(t.TempDir(), "data")
			cfg.Paths.EncryptionKeyFile = filepath.Join(cfg.Paths.DataDir, "encryption.key")
			if tc.edit != nil {
				tc.edit(&cfg)
			}
			got := asmDocDocument(t, cfg, tc.withDocker)
			want := full(t, ServiceLogFile(cfg.Paths.DataDir))
			tc.want(t, want)
			if tc.withDocker {
				docker := asmDocMap(t, got, "sandbox", "docker")
				if docker["isolated-network"] == docker["network"] {
					t.Errorf("the isolated network has the network's name %v", docker["network"])
				}
			}
			if !reflect.DeepEqual(got, want) {
				gotText, _ := json.MarshalIndent(got, "", "  ")
				wantText, _ := json.MarshalIndent(want, "", "  ")
				t.Errorf("document without db:\n%s\nwant:\n%s", gotText, wantText)
			}
		})
	}
}

// asmDocSelect returns the endpoint of the listener whose longest path prefix
// claims path, or "" when none claims it.
func asmDocSelect(t *testing.T, endpoints map[string]any, listener, path string) string {
	t.Helper()
	chosen, longest := "", -1
	for name := range endpoints {
		ep := asmDocMap(t, endpoints, name)
		if ep["listener"] != listener {
			continue
		}
		for _, prefix := range asmDocStrings(t, ep["prefixes"]) {
			claims := prefix == "/" || path == prefix || strings.HasPrefix(path, prefix+"/")
			if claims && len(prefix) > longest {
				chosen, longest = name, len(prefix)
			}
		}
	}
	return chosen
}

// TestSpeedDocumentEndpoints checks the listener, endpoint and prefix table of
// the document, which endpoints the gate, tenant resolution and hostguard
// cover, the endpoint webui serves the page on, and which endpoint each route
// of the service lands on.
func TestSpeedDocumentEndpoints(t *testing.T) {
	cfg := asmDocConfig(t)
	doc := asmDocDocument(t, cfg, true)
	listeners := asmDocMap(t, doc, "http", "listeners")
	endpoints := asmDocMap(t, doc, "http", "endpoints")

	type row struct{ endpoint, listener, address, prefixes string }
	want := []row{
		{"browser", "browser", "127.0.0.1:17401", "/"},
		{"browser-api", "browser", "127.0.0.1:17401", "/api"},
		{"mcp", "sessions", "127.0.0.1:17400", "/mcp"},
		{"telemetry", "sessions", "127.0.0.1:17400", "/otel"},
		{"tools", "sessions", "127.0.0.1:17400", "/api/tools"},
	}
	var got []row
	for _, name := range slices.Sorted(maps.Keys(endpoints)) {
		ep := asmDocMap(t, endpoints, name)
		listener, _ := ep["listener"].(string)
		address, _ := asmDocMap(t, listeners, listener)["address"].(string)
		got = append(got, row{name, listener, address, strings.Join(asmDocStrings(t, ep["prefixes"]), " ")})
	}
	if !slices.Equal(got, want) {
		t.Errorf("endpoint table %v, want %v", got, want)
	}
	if names := slices.Sorted(maps.Keys(listeners)); !slices.Equal(names, []string{"browser", "sessions"}) {
		t.Errorf("listeners %v, want browser and sessions", names)
	}

	on := func(listener string) []string {
		var names []string
		for _, name := range slices.Sorted(maps.Keys(endpoints)) {
			if asmDocMap(t, endpoints, name)["listener"] == listener {
				names = append(names, name)
			}
		}
		return names
	}
	sorted := func(v any) []string { return slices.Sorted(slices.Values(asmDocStrings(t, v))) }
	if gated := sorted(asmDocMap(t, doc, "authn", "gate")["endpoints"]); !slices.Equal(gated, on("sessions")) ||
		!slices.Equal(gated, []string{"mcp", "telemetry", "tools"}) {
		t.Errorf("the gate covers %v, want exactly the sessions endpoints %v", gated, on("sessions"))
	}
	if resolved := sorted(asmDocMap(t, doc, "tenant", "resolve")["endpoints"]); !slices.Equal(resolved, on("browser")) ||
		!slices.Equal(resolved, []string{"browser", "browser-api"}) {
		t.Errorf("tenant.resolve covers %v, want exactly the browser endpoints %v", resolved, on("browser"))
	}
	if guarded := slices.Sorted(maps.Keys(asmDocMap(t, doc, "http", "hostguard", "endpoints"))); !slices.Equal(guarded, on("browser")) {
		t.Errorf("hostguard covers %v, want exactly the browser endpoints %v", guarded, on("browser"))
	}

	server := asmDocMap(t, doc, "mcp", "servers", "deepflow")
	path, _ := server["path"].(string)
	if server["endpoint"] != "mcp" || asmDocSelect(t, endpoints, "sessions", path) != "mcp" {
		t.Errorf("MCP server %v does not lie under the mcp endpoint's prefix", server)
	}
	page, _ := asmDocMap(t, doc, "webui")["endpoint"].(string)
	if page != "browser" || asmDocMap(t, endpoints, page)["listener"] != "browser" ||
		!slices.Equal(asmDocStrings(t, asmDocMap(t, endpoints, page)["prefixes"]), []string{"/"}) {
		t.Errorf("webui.endpoint is %q, want the browser listener's endpoint claiming /", page)
	}

	routes := []struct{ listener, path, endpoint string }{
		{"sessions", "/mcp", "mcp"},
		{"sessions", "/api/tools/intake/query/list", "tools"},
		{"sessions", "/otel/v1/logs", "telemetry"},
		{"sessions", "/v1/logs", ""},
		{"sessions", "/", ""},
		{"browser", "/", "browser"},
		{"browser", "/views/units", "browser"},
		{"browser", "/api", "browser-api"},
		{"browser", "/api/v1/projects", "browser-api"},
		{"browser", "/api/v1/dashboard/stream", "browser-api"},
		{"browser", "/apis", "browser"},
		{"browser", "/mcp", "browser"},
	}
	for _, r := range routes {
		if got := asmDocSelect(t, endpoints, r.listener, r.path); got != r.endpoint {
			t.Errorf("%s %s lands on endpoint %q, want %q", r.listener, r.path, got, r.endpoint)
		}
	}

	telemetry := asmDocMap(t, endpoints, "telemetry")
	if telemetry["max-body-bytes"] != float64(0) {
		t.Errorf("telemetry max-body-bytes is %v, want 0 so the handler's own limit applies", telemetry["max-body-bytes"])
	}
	for _, name := range slices.Sorted(maps.Keys(endpoints)) {
		ep := asmDocMap(t, endpoints, name)
		if _, ok := ep["request-encodings"]; ok {
			t.Errorf("endpoint %s lists request-encodings", name)
		}
	}
}

func asmDocVerifierModule() core.Module {
	return core.Module{
		Name:     "host.asmdoc-verifier",
		Provides: []core.Provision{{Token: (*authn.Verifier)(nil)}},
		Prepare: func(context.Context, *core.Registry) (core.Enablement, error) {
			return core.Enablement{State: core.StateEnabled}, nil
		},
	}
}

// TestSpeedModulesAcceptDocument checks that speed's real modules, the Docker
// backend and webui included, load the generated document and prepare with
// every module enabled, and that the load's diagnostics carry no value.
func TestSpeedModulesAcceptDocument(t *testing.T) {
	cfg := asmDocConfig(t)
	setup, logFile := asmDocPrepare(t, cfg)
	key := dbSetupKey(t, setup)
	data, err := speedDocument(cfg, setup, logFile, true)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := dockerBackend()
	if err != nil {
		t.Fatal(err)
	}
	reg := core.New()
	for _, m := range speedModules(data, backend) {
		reg.Register(m)
	}
	reg.Register(asmDocVerifierModule())

	ctx := context.Background()
	var diag bytes.Buffer
	reader, err := loadSpeedDocument(ctx, reg, &diag)
	if strings.Contains(diag.String(), key) {
		t.Fatal("the load's diagnostics carry the encryption key")
	}
	if err != nil {
		t.Fatalf("loading the document: %v\n%s", err, diag.String())
	}
	t.Logf("load diagnostics:\n%s", diag.String())
	reg.Supply(reader, config.ModuleName)

	var names []string
	for _, m := range reg.Modules() {
		names = append(names, m.Name)
	}
	for _, name := range []string{webui.ModuleName, browserPageHeadersModule} {
		if !slices.Contains(names, name) {
			t.Errorf("modules %v, want %s among them", names, name)
		}
	}
	err = reg.Drive(ctx, core.Drive{
		Depth:        core.StagePrepare,
		Participants: names,
		Action: func(_ context.Context, reg *core.Registry) error {
			for _, name := range names {
				if e, ok := reg.Enablement(name); !ok || e.State != core.StateEnabled {
					t.Errorf("module %s is not enabled: %+v", name, e)
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("driving to Prepare: %v", err)
	}
}
