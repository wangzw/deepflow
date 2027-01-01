package host

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	agentassembly "github.com/wangzw/deepflow/internal/agent/assembly"
	"github.com/wangzw/deepflow/internal/telemetry"
)

const (
	// agentTenancyModule is the glue module that puts the run's tenant behind
	// the gate on the endpoints sessions call, and makes the service memory
	// directory.
	agentTenancyModule = "host.agent-tenancy"
	// serviceMemoryName is the directory under the memory root that holds the
	// service-level memory; project memory directories are named by UUID.
	serviceMemoryName = "service"
	// serviceMemoryMode is the mode of the service memory directory.
	serviceMemoryMode os.FileMode = 0o700
)

// wireAgent returns agent's modules with the options of in.cfg and the glue
// module host.agent-tenancy, or an error naming every option that is not
// valid.
func wireAgent(in wireInput) ([]core.Module, error) {
	o := agentOptions(in.cfg)
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return append(agentassembly.Modules(o), agentTenancy(in.cfg)), nil
}

// agentOptions returns agent's options for cfg: the addresses of the MCP
// endpoint and the telemetry receiver as sandboxes reach them, the paths, the
// default image, the transcript retention and the tools endpoint.
func agentOptions(cfg Config) agentassembly.Options {
	base := "http://" + cfg.Network.SandboxAddress.String()
	return agentassembly.Options{
		MCPURL:            base + mcpServerPath,
		TelemetryURL:      base + telemetry.ReceivePath,
		ClaudeConfigDir:   cfg.Paths.ClaudeConfigDir,
		ServiceDir:        cfg.Paths.ServiceDir,
		ServiceMemoryDir:  serviceMemoryDir(cfg),
		DefaultImage:      cfg.Sandbox.DefaultImage,
		CleanupPeriodDays: cfg.Sessions.TranscriptRetentionDays,
		ToolsEndpoint:     endpointTools,
	}
}

// serviceMemoryDir returns the service-level memory directory of cfg.
func serviceMemoryDir(cfg Config) string {
	return filepath.Join(cfg.Paths.MemoryRoot, serviceMemoryName)
}

// agentTenancy returns the glue module that applies agent's tenant layer on
// the tools and telemetry endpoints and creates the service memory directory.
func agentTenancy(cfg Config) core.Module {
	dir := serviceMemoryDir(cfg)
	return core.Module{
		Name: agentTenancyModule,
		Requires: []core.Requirement{
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*tenant.Catalog)(nil)},
		},
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			catalog, err := core.Resolve[tenant.Catalog](reg)
			if err != nil {
				return err
			}
			for _, name := range []string{endpointTools, endpointTelemetry} {
				endpoint, err := router.Endpoint(name)
				if err != nil {
					return fmt.Errorf("host: endpoint %s for %s: %w", name, agent.ModuleName, err)
				}
				endpoint.Use(agentassembly.TenantLayer(catalog))
			}
			if err := os.MkdirAll(dir, serviceMemoryMode); err != nil {
				return fmt.Errorf("host: creating the service memory directory: %w", err)
			}
			return nil
		},
	}
}
