package assembly

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
	"github.com/wangzw/deepflow/internal/intake/openapi"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// Options are what host gives the module.
type Options struct {
	// Intake holds intake's settings.
	Intake intake.Options
	// ToolsEndpoint names the HTTP endpoint the tools are routed on; it must
	// not be empty.
	ToolsEndpoint string
	// ListenersOpen is closed once the listeners take requests; the dispatch
	// starts after that. It must not be nil.
	ListenersOpen <-chan struct{}
}

func (o Options) validate() error {
	var errs []error
	if err := o.Intake.Validate(); err != nil {
		errs = append(errs, err)
	}
	if o.ToolsEndpoint == "" {
		errs = append(errs, errors.New("intake/assembly: ToolsEndpoint is required"))
	}
	if o.ListenersOpen == nil {
		errs = append(errs, errors.New("intake/assembly: ListenersOpen is required"))
	}
	return errors.Join(errs...)
}

// Module returns the descriptor of the intake module. It requires the
// database, the tenant catalog, the HTTP router, agent's AssistantSessions,
// Reads and Callers, flow's and reconcile's Service, ledger's Reader, exec's
// Commands and Files, external's Projects, intake's ServiceLog and the query
// sources, and takes the clock and the logging capability when they are
// provided. Its instance provides intake.Conversations and
// intake.KindCatalog, neither exclusively. It declares intake's migrations,
// the spec of the tools on o.ToolsEndpoint with an empty API root, and the
// instructions of the MCP server the tools are exported to.
//
// New fails naming every invalid option of o and every capability it cannot
// take up, when intake's MCP server is not the one agent configures sessions
// with, and with the error of intake.Assemble over the adapters and the kinds
// of every query source. Init routes every tool at its full path on the
// endpoint o.ToolsEndpoint names and registers nothing else. Start starts
// intake, then waits in the background for o.ListenersOpen to close and
// starts the dispatch. Stop ends that wait and stops intake. Start and Stop
// hand intake a context carrying the logger the logging capability names
// after the module.
func Module(o Options) core.Module {
	return core.Module{
		Name: intake.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*agent.AssistantSessions)(nil)},
			{Token: (*agent.Reads)(nil)},
			{Token: (*agent.Callers)(nil)},
			{Token: (*flow.Service)(nil)},
			{Token: (*reconcile.Service)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*exec.Commands)(nil)},
			{Token: (*exec.Files)(nil)},
			{Token: (*external.Projects)(nil)},
			{Token: (*intake.ServiceLog)(nil)},
			{Token: (*querykind.Source)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*log.Logger)(nil), Optional: true},
		},
		Provides: []core.Provision{
			{Token: (*intake.Conversations)(nil)},
			{Token: (*intake.KindCatalog)(nil)},
		},
		Resources: []any{
			db.Migrations{FS: migrations.FS},
			speedhttp.Spec{Endpoint: o.ToolsEndpoint, Document: openapi.Tools},
			// Instructions reads no field of the assembly.
			mcp.Instructions{Server: intake.MCPServerName, Text: (*intake.Assembly)(nil).Instructions()},
		},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			if err := o.validate(); err != nil {
				return nil, err
			}
			if err := sameServer(intake.MCPServerName, agent.MCPServerName); err != nil {
				return nil, err
			}
			d, router, err := resolve(reg)
			if err != nil {
				return nil, err
			}
			asm, err := intake.Assemble(o.Intake, d)
			if err != nil {
				return nil, err
			}
			return newInstance(asm, router, o.ListenersOpen), nil
		},
		Init: func(_ context.Context, _ *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return err
			}
			return inst.mount(o.ToolsEndpoint)
		},
		Start: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return err
			}
			ctx, _ = log.ContextFor(ctx, reg, intake.ModuleName)
			return inst.start(ctx)
		},
		Stop: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return nil
			}
			ctx, _ = log.ContextFor(ctx, reg, intake.ModuleName)
			return inst.stop(ctx)
		},
	}
}

func sameServer(tools, sessions string) error {
	if tools != sessions {
		return fmt.Errorf("intake/assembly: the tools are exported to MCP server %q, sessions reach %q", tools, sessions)
	}
	return nil
}

func instanceOf(v any) (*instance, error) {
	inst, ok := v.(*instance)
	if !ok || inst == nil {
		return nil, fmt.Errorf("intake/assembly: the instance is %T, not the module's", v)
	}
	return inst, nil
}

func resolve(reg *core.Registry) (intake.Deps, speedhttp.Router, error) {
	var errs []error
	database := take[db.Database](reg, &errs)
	roster := take[tenant.Catalog](reg, &errs)
	router := take[speedhttp.Router](reg, &errs)
	sessions := take[agent.AssistantSessions](reg, &errs)
	reads := take[agent.Reads](reg, &errs)
	callers := take[agent.Callers](reg, &errs)
	engine := take[flow.Service](reg, &errs)
	anomalies := take[reconcile.Service](reg, &errs)
	items := take[ledger.Reader](reg, &errs)
	commands := take[exec.Commands](reg, &errs)
	files := take[exec.Files](reg, &errs)
	projects := take[external.Projects](reg, &errs)
	serviceLog := take[intake.ServiceLog](reg, &errs)
	if err := errors.Join(errs...); err != nil {
		return intake.Deps{}, nil, err
	}
	var kinds []querykind.Kind
	for _, s := range core.ResolveAll[querykind.Source](reg) {
		kinds = append(kinds, s.Kinds()...)
	}
	liveLog, _ := log.NamedFor(reg, intake.ModuleName)
	return intake.Deps{
		DB:                     database.DB(),
		Clock:                  clock.Of(reg),
		TenantRoster:           roster,
		Log:                    liveLog,
		RegisteredProjects:     newRegisteredProjects(projects),
		DiscardFlow:            newDiscardFlow(engine),
		AssistantRuns:          newAssistantRuns(sessions, reads),
		AssistantFlow:          newAssistantFlow(engine, reads),
		LiveOutputs:            newLiveOutputs(reads),
		CallerSource:           newCallerSource(callers),
		DigestLedger:           newDigestLedger(items),
		DigestAnomalies:        newDigestAnomalies(anomalies),
		DigestControls:         newDigestControls(engine),
		TellFlow:               newTellFlow(engine),
		FlowControls:           newFlowControls(engine),
		FlowItemControls:       newFlowItemControls(engine),
		ReconcileControls:      newReconcileControls(anomalies),
		ControlResultFeed:      newControlResultFeed(engine),
		QueryCommandOutputs:    newQueryCommandOutputs(commands),
		QueryRunOutputs:        newQueryRunOutputs(reads),
		QueryProjectFiles:      newQueryProjectFiles(files),
		ServiceLog:             serviceLog,
		QueryLedgerOverview:    newQueryLedgerOverview(items),
		QueryReconcileOverview: newQueryReconcileOverview(anomalies),
		QueryFlowOverview:      newQueryFlowOverview(engine),
		Kinds:                  kinds,
	}, router, nil
}

func take[T any](reg *core.Registry, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("intake/assembly: %w", err))
	}
	return v
}
