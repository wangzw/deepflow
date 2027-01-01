package assembly

import (
	"context"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/service"
	"github.com/wangzw/deepflow/internal/stats/usagekind"
	"github.com/wangzw/deepflow/internal/telemetry"
)

var (
	_ stats.Service    = (*instance)(nil)
	_ querykind.Source = (*instance)(nil)
)

// instance is the product of the module: the usage service and the one query
// kind built over it.
type instance struct {
	svc  *service.Service
	kind querykind.Kind
}

func (i *instance) Usage(ctx context.Context, tx *gorm.DB, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	return i.svc.Usage(ctx, tx, scope, dates)
}

func (i *instance) Kinds() []querykind.Kind { return []querykind.Kind{i.kind} }

// lower is what the module reads: the capabilities of the four lower modules.
type lower struct {
	projects  external.Projects
	reader    ledger.Reader
	runs      agent.RecordReads
	telemetry telemetry.Reads
}

func build(handle *gorm.DB, clk clock.Clock, loc *time.Location, l lower) (*instance, error) {
	projects := newProjects(l.projects)
	svc, err := service.New(service.Config{
		DB:       handle,
		Clock:    clk,
		Location: loc,
		Projects: projects,
		Items:    newItems(l.reader),
		Runs:     newRuns(l.runs),
		Details:  newDetails(l.telemetry),
	})
	if err != nil {
		return nil, err
	}
	return &instance{svc: svc, kind: usagekind.New(svc, projects)}, nil
}

// Module returns the descriptor of the stats module. It declares no
// migration, service loop, endpoint or tool: the module only reads.
func Module(stats.Options) core.Module {
	return core.Module{
		Name: stats.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*external.Projects)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*agent.RecordReads)(nil)},
			{Token: (*telemetry.Reads)(nil)},
		},
		Provides: []core.Provision{
			{Token: (*stats.Service)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			database, err := core.Resolve[db.Database](reg)
			if err != nil {
				return nil, fmt.Errorf("stats: %w", err)
			}
			var l lower
			if l.projects, err = core.Resolve[external.Projects](reg); err != nil {
				return nil, fmt.Errorf("stats: %w", err)
			}
			if l.reader, err = core.Resolve[ledger.Reader](reg); err != nil {
				return nil, fmt.Errorf("stats: %w", err)
			}
			if l.runs, err = core.Resolve[agent.RecordReads](reg); err != nil {
				return nil, fmt.Errorf("stats: %w", err)
			}
			if l.telemetry, err = core.Resolve[telemetry.Reads](reg); err != nil {
				return nil, fmt.Errorf("stats: %w", err)
			}
			return build(database.DB(), clock.Of(reg), time.Local, l)
		},
	}
}
