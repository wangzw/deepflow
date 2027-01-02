package assembly

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/train"
)

// dashboardFragment is the OpenAPI fragment speed's generator makes of the
// routes' operations; TestFragmentUpToDate rewrites it.
//
//go:embed openapi/dashboard.json
var dashboardFragment []byte

// Options are what host gives the module.
type Options struct {
	// Endpoint names the HTTP endpoint dashboard's routes are mounted on.
	Endpoint string
}

// Validate refuses an empty Endpoint.
func (o Options) Validate() error {
	if o.Endpoint == "" {
		return errors.New("dashboard/assembly: Endpoint is required")
	}
	return nil
}

// Module returns the descriptor of the dashboard module. It requires the
// database, the HTTP router, intake's Conversations, external's Projects,
// ledger's Reader, agent's Reads, stats', reconcile's and flow's Service,
// train's Reader and telemetry's Reads, and takes the clock when one is
// provided. It provides nothing and declares the Spec of the routes on
// o.Endpoint, whose API root is /api/v1.
//
// New fails on an invalid o before it looks at the registry, naming every
// capability it cannot take up, and with the error of dashboard.Assemble over
// the adapters of those capabilities. Init routes every route at its full path
// on the endpoint o.Endpoint names. The module has no Start and no Stop.
func Module(o Options) core.Module {
	return core.Module{
		Name: dashboard.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*intake.Conversations)(nil)},
			{Token: (*external.Projects)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*agent.Reads)(nil)},
			{Token: (*stats.Service)(nil)},
			{Token: (*reconcile.Service)(nil)},
			{Token: (*flow.Service)(nil)},
			{Token: (*train.Reader)(nil)},
			{Token: (*telemetry.Reads)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
		},
		Resources: []any{routesSpec(o.Endpoint)},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			if err := o.Validate(); err != nil {
				return nil, err
			}
			inst, err := newInstance(reg)
			if err != nil {
				return nil, err
			}
			return inst, nil
		},
		Init: func(_ context.Context, _ *core.Registry, v any) error {
			inst, ok := v.(*instance)
			if !ok || inst == nil {
				return fmt.Errorf("dashboard/assembly: the instance is %T, not the module's", v)
			}
			return inst.mount(o.Endpoint)
		},
	}
}

func routesSpec(endpoint string) speedhttp.Spec {
	return speedhttp.Spec{
		Endpoint: endpoint, Prefix: dashboard.APIPrefix, Version: dashboard.APIVersion, Document: dashboardFragment,
	}
}

type instance struct {
	asm    *dashboard.Assembly
	router speedhttp.Router
}

func newInstance(reg *core.Registry) (*instance, error) {
	var errs []error
	database := take[db.Database](reg, &errs)
	router := take[speedhttp.Router](reg, &errs)
	l := lower{
		conversations: take[intake.Conversations](reg, &errs),
		projects:      take[external.Projects](reg, &errs),
		ledger:        take[ledger.Reader](reg, &errs),
		agent:         take[agent.Reads](reg, &errs),
		stats:         take[stats.Service](reg, &errs),
		reconcile:     take[reconcile.Service](reg, &errs),
		flow:          take[flow.Service](reg, &errs),
		train:         take[train.Reader](reg, &errs),
		telemetry:     take[telemetry.Reads](reg, &errs),
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	asm, err := dashboard.Assemble(l.deps(database.DB(), clock.Of(reg)))
	if err != nil {
		return nil, err
	}
	return &instance{asm: asm, router: router}, nil
}

func take[T any](reg *core.Registry, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("dashboard/assembly: %w", err))
	}
	return v
}

// mount routes each route at its method and its path under the API root on
// the endpoint named endpoint.
func (inst *instance) mount(endpoint string) error {
	ep, err := inst.router.Endpoint(endpoint)
	if err != nil {
		return fmt.Errorf("dashboard/assembly: the endpoint %q: %w", endpoint, err)
	}
	spec := routesSpec(endpoint)
	for _, r := range inst.asm.Routes() {
		d := r.Operation.Descriptor()
		ep.Route(d.Method, spec.ResolvePath(d.Path), r.Handler)
	}
	return nil
}

// lower holds the capabilities of the lower modules the dashboard reads.
type lower struct {
	conversations intake.Conversations
	projects      external.Projects
	ledger        ledger.Reader
	agent         agent.Reads
	stats         stats.Service
	reconcile     reconcile.Service
	flow          flow.Service
	train         train.Reader
	telemetry     telemetry.Reads
}

// deps builds each adapter of l once and waits on the change sequence of
// each of the eight sources; the zone of the days is the host's.
func (l lower) deps(h *gorm.DB, clk clock.Clock) dashboard.Deps {
	items := newItemLookup(l.ledger)
	pending := newPendings(l.ledger)
	return dashboard.Deps{
		DB:    h,
		Clock: clk,
		Waiters: dashboard.Waiters{
			dashboard.SourceExternal:  l.projects,
			dashboard.SourceTrain:     l.train,
			dashboard.SourceLedger:    l.ledger,
			dashboard.SourceAgent:     l.agent,
			dashboard.SourceTelemetry: l.telemetry,
			dashboard.SourceFlow:      l.flow,
			dashboard.SourceReconcile: l.reconcile,
			dashboard.SourceIntake:    l.conversations,
		},
		Projects:         newProjects(l.projects),
		Conversations:    newConversations(l.conversations),
		Items:            items,
		PendingQuestions: pending,
		Pendings:         pending,
		Sessions:         newSessionLabels(l.agent, items),
		Runs:             newRunSessions(l.agent),
		Actions:          newActionOwners(l.flow),
		TrainOwners:      newTrainOwners(l.train),
		DispatchStops:    newDispatchStops(l.flow),
		Anomalies:        newAnomalies(l.reconcile),
		RecentLedger:     newRecentLedger(l.ledger),
		RecentFlow:       newRecentFlow(l.flow),
		RecentAnomalies:  newRecentAnomalies(l.reconcile),
		DemandsFlow:      newDemandsFlow(l.flow),
		UnitsFlow:        newUnitsFlow(l.flow, l.ledger),
		UnitsLedger:      newUnitsLedger(l.ledger),
		UnitsReconcile:   newUnitsReconcile(l.reconcile),
		UnitsAgent:       newUnitsAgent(l.agent, l.stats, l.projects),
		TrainTrain:       newTrainTrain(l.train, l.projects),
		TrainFlow:        newTrainFlow(l.flow),
		UsageStats:       newUsageStats(l.stats),
		UsageFlow:        newUsageFlow(l.flow),
	}
}
