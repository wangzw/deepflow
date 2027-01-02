package host

import (
	"github.com/vislake/speed/pkg/core"

	dashboardassembly "github.com/wangzw/deepflow/internal/dashboard/assembly"
)

// wireDashboard returns the dashboard module with its routes on the browser
// listener's API endpoint; it has no setting and no glue.
func wireDashboard(wireInput) ([]core.Module, error) {
	return []core.Module{dashboardassembly.Module(dashboardassembly.Options{Endpoint: endpointBrowserAPI})}, nil
}
