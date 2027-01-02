package host

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/dashboard"
)

// browserPageHeadersModule is the name of the module that registers the
// page's response headers on the browser listener's endpoints.
const browserPageHeadersModule = "host.browser-page-headers"

// browserPageHeaders returns the module that registers dashboard's page
// headers on both endpoints of the browser listener, the page's and the
// API's. It starts nothing.
func browserPageHeaders() core.Module {
	return core.Module{
		Name:     browserPageHeadersModule,
		Requires: []core.Requirement{{Token: (*speedhttp.Router)(nil)}},
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			for _, name := range []string{endpointBrowser, endpointBrowserAPI} {
				endpoint, err := router.Endpoint(name)
				if err != nil {
					return fmt.Errorf("host: endpoint %s for the page headers: %w", name, err)
				}
				endpoint.Use(dashboard.PageHeaders())
			}
			return nil
		},
	}
}
