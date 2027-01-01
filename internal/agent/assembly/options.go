package assembly

import (
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/runner"
)

// Options are the settings host gives agent's modules.
type Options struct {
	// MCPURL and TelemetryURL are the addresses of the service's MCP endpoint
	// and telemetry receiver as sandboxes reach them.
	MCPURL, TelemetryURL string
	// ClaudeConfigDir is Claude Code's configuration directory on the host.
	ClaudeConfigDir string
	// ServiceDir and ServiceMemoryDir are the service-level fixed directory
	// and the service memory directory on the host.
	ServiceDir, ServiceMemoryDir string
	// DefaultImage is the sandbox image of a session whose request names none.
	DefaultImage string
	// CleanupPeriodDays is how long Claude Code keeps session transcripts.
	CleanupPeriodDays int
	// ToolsEndpoint names the HTTP endpoint the tools are routed on.
	ToolsEndpoint string
}

// Validate returns every problem of o, each wrapping agent.ErrInvalidRequest:
// those runner.Settings.Validate finds and an empty ToolsEndpoint.
func (o Options) Validate() error {
	errs := []error{o.settings().Validate()}
	if o.ToolsEndpoint == "" {
		errs = append(errs, fmt.Errorf("%w: agent options: ToolsEndpoint is empty", agent.ErrInvalidRequest))
	}
	return errors.Join(errs...)
}

// settings are the runner's settings, with the runner's retry interval.
func (o Options) settings() runner.Settings {
	return runner.Settings{
		MCPURL: o.MCPURL, TelemetryURL: o.TelemetryURL, ClaudeConfigDir: o.ClaudeConfigDir,
		ServiceDir: o.ServiceDir, ServiceMemoryDir: o.ServiceMemoryDir, DefaultImage: o.DefaultImage,
		CleanupPeriodDays: o.CleanupPeriodDays,
	}
}
