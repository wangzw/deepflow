package host

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"

	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/authn/gate"
	changelogdb "github.com/vislake/speed/pkg/changelog/db"
	"github.com/vislake/speed/pkg/config"
	configyaml "github.com/vislake/speed/pkg/config/format/yaml"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential/delivery"
	credmanager "github.com/vislake/speed/pkg/credential/manager"
	credsandbox "github.com/vislake/speed/pkg/credential/sandbox"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/event/memory"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/hostguard"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/sandbox/docker"
	"github.com/vislake/speed/pkg/sandbox/manager"
	"github.com/vislake/speed/pkg/settings"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/resolve"
	"github.com/vislake/speed/pkg/webui"

	"github.com/wangzw/deepflow/internal/dashboard"
)

// The listeners, endpoints and path prefixes of the inner registry's HTTP
// module, and the MCP server on the mcp endpoint.
const (
	listenerSessions = "sessions"
	listenerBrowser  = "browser"

	endpointMCP        = "mcp"
	endpointTools      = "tools"
	endpointTelemetry  = "telemetry"
	endpointBrowser    = "browser"
	endpointBrowserAPI = "browser-api"

	prefixMCP        = "/mcp"
	prefixTools      = "/api/tools"
	prefixTelemetry  = "/otel"
	prefixBrowser    = "/"
	prefixBrowserAPI = "/api"

	mcpServerName = "deepflow"
	mcpServerPath = "/mcp"
)

const (
	// singleTenantID is the identifier of the service's only tenant.
	singleTenantID = "deepflow"
	// singleTenantExtractor is the name host's tenant extractor is registered
	// under with tenant.resolve.
	singleTenantExtractor = "single-tenant"

	speedDocumentModule = "host.config-document"
)

// gatedEndpoints are the endpoints speed's authn gate guards,
// resolvedEndpoints those tenant.resolve and http.hostguard cover, and
// browserHosts the hosts http.hostguard lets through.
var (
	gatedEndpoints    = []string{endpointMCP, endpointTools, endpointTelemetry}
	resolvedEndpoints = []string{endpointBrowser, endpointBrowserAPI}
	browserHosts      = []string{"localhost", "127.0.0.1", "::1"}
)

// speedDocument returns the JSON configuration document of the inner registry
// for cfg, with the service log written to logFile and the database of setup.
// The sandbox.docker section is present only when withDocker is true, for a
// registry whose sandbox backend is speed's Docker backend. The document
// carries the database encryption key, so it must not be logged or put in an
// error.
func speedDocument(cfg Config, setup *DatabaseSetup, logFile string, withDocker bool) ([]byte, error) {
	sandbox := map[string]any{"manager": map[string]any{
		"images":             cfg.Sandbox.AllowedImages,
		"supervisor":         cfg.Sandbox.Supervisors,
		"reconcile-interval": cfg.Sandbox.ReconcileInterval.String(),
	}}
	if withDocker {
		sandbox["docker"] = speedDocker(cfg)
	}
	doc := map[string]any{
		"log": map[string]any{
			"level": cfg.Log.Level,
			"outputs": []any{map[string]any{
				"to":           "file",
				"format":       "json",
				"path":         logFile,
				"max-size-mb":  cfg.Log.MaxSizeMB,
				"max-files":    cfg.Log.MaxFiles,
				"max-age-days": 0,
			}},
		},
		"db":         setup.DBSection(),
		"http":       speedHTTP(cfg.Network),
		"tenant":     map[string]any{"resolve": map[string]any{"endpoints": resolvedEndpoints, "extractor": singleTenantExtractor}},
		"authn":      map[string]any{"gate": map[string]any{"endpoints": gatedEndpoints}},
		"mcp":        map[string]any{"servers": map[string]any{mcpServerName: map[string]any{"endpoint": endpointMCP, "path": mcpServerPath}}},
		"webui":      map[string]any{"endpoint": endpointBrowser},
		"sandbox":    sandbox,
		"credential": speedCredential(cfg),
		"audit":      map[string]any{"journal": map[string]any{"statements": false}},
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("host: encoding the speed configuration document: %w", err)
	}
	return data, nil
}

func speedHTTP(n NetworkConfig) map[string]any {
	listener := func(address netip.AddrPort) map[string]any {
		return map[string]any{
			"address":       address.String(),
			"write-timeout": n.WriteTimeout.String(),
			"drain-timeout": n.DrainTimeout.String(),
		}
	}
	endpoint := func(listener, prefix string) map[string]any {
		return map[string]any{"listener": listener, "prefixes": []string{prefix}}
	}
	telemetry := endpoint(listenerSessions, prefixTelemetry)
	// The telemetry handler applies its own size limit and counts what it
	// refuses; a speed limit would answer first and the refusal would go
	// uncounted.
	telemetry["max-body-bytes"] = 0
	policies := make(map[string]any, len(resolvedEndpoints))
	for _, name := range resolvedEndpoints {
		policies[name] = map[string]any{"allow-hosts": browserHosts}
	}
	return map[string]any{
		"listeners": map[string]any{
			listenerSessions: listener(n.ListenAddress),
			listenerBrowser:  listener(n.BrowserListenAddress),
		},
		"endpoints": map[string]any{
			endpointMCP:        endpoint(listenerSessions, prefixMCP),
			endpointTools:      endpoint(listenerSessions, prefixTools),
			endpointTelemetry:  telemetry,
			endpointBrowser:    endpoint(listenerBrowser, prefixBrowser),
			endpointBrowserAPI: endpoint(listenerBrowser, prefixBrowserAPI),
		},
		"hostguard": map[string]any{"endpoints": policies},
	}
}

func speedDocker(cfg Config) map[string]any {
	roots := make(map[string]string, len(cfg.MountSources))
	for _, s := range cfg.MountSources {
		roots[s.Name] = s.Root
	}
	section := map[string]any{
		"deployment":       cfg.Sandbox.Deployment,
		"network":          cfg.Network.SandboxNetwork,
		"isolated-network": isolatedNetwork(cfg.Network.SandboxNetwork),
		"mount-sources":    roots,
	}
	if cfg.Sandbox.DockerHost != "" {
		section["host"] = cfg.Sandbox.DockerHost
	}
	return section
}

// isolatedNetwork returns the name of the network isolated sandboxes join.
func isolatedNetwork(network string) string { return network + "-isolated" }

func speedCredential(cfg Config) map[string]any {
	section := map[string]any{"delivery": map[string]any{"helper": cfg.Sandbox.Helpers}}
	if agent := cfg.Paths.SSHAgent; agent != nil {
		agents := map[string]any{agent.Name: map[string]any{
			"socket":  agent.Socket,
			"tenants": []string{singleTenantID},
		}}
		section["manager"] = map[string]any{"kinds": map[string]any{"ssh-agent": map[string]any{"agents": agents}}}
	}
	return section
}

// speedModules returns the speed modules of the inner registry, with backend
// as the sandbox backend, document, from speedDocument, as the only
// configuration source and webui serving dashboard's page files, together
// with host's module that registers the page's headers.
func speedModules(document []byte, backend core.Module) []core.Module {
	return []core.Module{
		config.Module(),
		configyaml.Module(),
		{Name: speedDocumentModule, Resources: []any{config.Source(documentSource{data: document})}},
		log.Module(),
		sqlite.Module(),
		memory.Module(),
		settings.Module(),
		catalog.Module(),
		resolve.Module(),
		changelogdb.Module(),
		speedhttp.Module(),
		hostguard.Module(),
		gate.Module(),
		mcp.Module(),
		webui.New(dashboard.Assets()),
		browserPageHeaders(),
		backend,
		manager.Module(),
		credmanager.Module(),
		delivery.Module(),
		credsandbox.Module(),
		journal.Module(),
	}
}

// dockerBackend returns speed's Docker sandbox backend module, which its
// package registers in core.ProcessRegistry when it is initialised.
func dockerBackend() (core.Module, error) {
	m, ok := core.ProcessRegistry.Lookup(docker.ModuleName)
	if !ok {
		return core.Module{}, fmt.Errorf("host: speed's %s module is not in the process registry", docker.ModuleName)
	}
	return m, nil
}

// loadSpeedDocument loads the configuration of reg, which holds the modules
// of speedModules, from the document source. speed's diagnostics about the
// loading, which name sensitive items but carry no value, go to diag.
func loadSpeedDocument(ctx context.Context, reg *core.Registry, diag io.Writer) (config.Reader, error) {
	return config.LoadWith(ctx, reg, []string{"--config", documentLocator}, config.LoadOptions{Stderr: diag})
}
