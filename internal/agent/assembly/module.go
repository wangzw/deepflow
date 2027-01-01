package assembly

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/brief"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/migrations"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/agent/runner"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
	"github.com/wangzw/deepflow/internal/agent/tools"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger"
)

const (
	assistantModule = agent.ModuleName + ".assistant"
	verifierModule  = agent.ModuleName + ".verifier"
)

// toolsFragment is the OpenAPI fragment speed's generator makes of the tools'
// operations; TestFragmentUpToDate rewrites it.
//
//go:embed openapi/tools.json
var toolsFragment []byte

// parts is the capability agent's main descriptor provides to agent's other
// descriptors alone.
type parts interface {
	assistant() agent.AssistantSessions
	verifier() *runtoken.Verifier
}

// Modules returns agent's module descriptors for o, each providing its
// capabilities not exclusively:
//
//   - agent provides agent.Sessions, agent.Reads, agent.TelemetrySupport,
//     agent.Callers and querykind.Source, and declares agent's migrations and
//     the Spec of its tools on o.ToolsEndpoint, whose paths are absolute
//     (/api/tools/agent/<name>). New fails when o is invalid or a required
//     capability is missing. Init routes each tool on o.ToolsEndpoint. Start
//     declares agent's variables outside any tenant, then, in each tenant of
//     the roster that is not deleted, deletes the left-over run-token
//     credentials and takes up the open runs; it fails when the variables
//     cannot be declared or the roster, a tenant or its open runs cannot be
//     read, while a failed deletion is logged and left for the next start.
//     Stop stops the runner's processing lines and waits for them.
//   - agent.assistant provides agent.AssistantSessions, which accepts
//     assistant sessions only.
//   - agent.verifier is enabled and provides authn.Verifier for run tokens.
//     Its New first registers the run-token redaction with the logging
//     capability, when one is provided.
//
// The last two take their implementations from the first.
func Modules(o Options) []core.Module {
	return []core.Module{
		{
			Name: agent.ModuleName,
			Requires: []core.Requirement{
				{Token: (*db.Database)(nil)},
				{Token: (*tenant.Catalog)(nil)},
				{Token: (*speedhttp.Router)(nil)},
				{Token: (*credential.Credentials)(nil)},
				{Token: (*exec.Sandboxes)(nil)},
				{Token: (*exec.Commands)(nil)},
				{Token: (*exec.Files)(nil)},
				{Token: (*exec.Credentials)(nil)},
				{Token: (*ledger.SessionWriter)(nil)},
				{Token: (*ledger.Reader)(nil)},
				{Token: (*external.Projects)(nil)},
				{Token: (*external.Materials)(nil)},
				{Token: (*log.Logger)(nil), Optional: true},
				{Token: (*clock.Clock)(nil), Optional: true},
			},
			Provides: []core.Provision{
				{Token: (*agent.Sessions)(nil)},
				{Token: (*agent.Reads)(nil)},
				{Token: (*agent.TelemetrySupport)(nil)},
				{Token: (*agent.Callers)(nil)},
				{Token: (*querykind.Source)(nil)},
				{Token: (*parts)(nil)},
			},
			Resources: []any{db.Migrations{FS: migrations.FS}, toolsSpec(o.ToolsEndpoint)},
			New: func(_ context.Context, reg *core.Registry) (any, error) {
				m, err := newModule(o, reg)
				if err != nil {
					return nil, err
				}
				return m, nil
			},
			Init: func(_ context.Context, reg *core.Registry, instance any) error {
				m, err := asModule(instance)
				if err != nil {
					return err
				}
				return m.mount(reg, o.ToolsEndpoint)
			},
			Start: func(ctx context.Context, reg *core.Registry, instance any) error {
				m, err := asModule(instance)
				if err != nil {
					return err
				}
				ctx, _ = log.ContextFor(ctx, reg, agent.ModuleName)
				return m.start(ctx)
			},
			Stop: func(_ context.Context, _ *core.Registry, instance any) error {
				m, err := asModule(instance)
				if err != nil {
					return err
				}
				return m.runner.Close()
			},
		},
		{
			Name:     assistantModule,
			Requires: []core.Requirement{{Token: (*parts)(nil)}},
			Provides: []core.Provision{{Token: (*agent.AssistantSessions)(nil)}},
			New: func(_ context.Context, reg *core.Registry) (any, error) {
				p, err := core.Resolve[parts](reg)
				if err != nil {
					return nil, fmt.Errorf("%s: resolving agent's implementations: %w", assistantModule, err)
				}
				return p.assistant(), nil
			},
		},
		{
			Name:     verifierModule,
			Requires: []core.Requirement{{Token: (*parts)(nil)}, {Token: (*log.Logger)(nil), Optional: true}},
			Provides: []core.Provision{{Token: (*authn.Verifier)(nil)}},
			Prepare: func(context.Context, *core.Registry) (core.Enablement, error) {
				return core.Enablement{State: core.StateEnabled}, nil
			},
			New: newVerifier,
		},
	}
}

func toolsSpec(endpoint string) speedhttp.Spec {
	return speedhttp.Spec{Endpoint: endpoint, Document: toolsFragment}
}

func asModule(instance any) (*module, error) {
	m, ok := instance.(*module)
	if !ok {
		return nil, fmt.Errorf("agent: an instance of type %T, not the one New builds", instance)
	}
	return m, nil
}

func newModule(o Options, reg *core.Registry) (*module, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	var errs []error
	database := need[db.Database](reg, "the database", &errs)
	roster := need[tenant.Catalog](reg, "the tenant roster", &errs)
	creds := need[credential.Credentials](reg, "the credential module", &errs)
	sandboxes := need[exec.Sandboxes](reg, "exec's sandboxes", &errs)
	commands := need[exec.Commands](reg, "exec's commands", &errs)
	files := need[exec.Files](reg, "exec's files", &errs)
	execCreds := need[exec.Credentials](reg, "exec's credentials", &errs)
	writer := need[ledger.SessionWriter](reg, "ledger's session writer", &errs)
	reader := need[ledger.Reader](reg, "ledger's reader", &errs)
	projects := need[external.Projects](reg, "external's projects", &errs)
	materials := need[external.Materials](reg, "external's materials", &errs)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	logger, err := log.NamedFor(reg, agent.ModuleName)
	if err != nil && !errors.Is(err, core.ErrMissingProvider) {
		return nil, fmt.Errorf("agent: resolving the logger: %w", err)
	}
	briefs, err := newBriefs()
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	clk := clock.Of(reg)
	h := database.DB()
	ex := &execAdapter{sandboxes: sandboxes, commands: commands, files: files, creds: execCreds}
	st := store.New(h, changeseq.New(), ex, clk)
	r, err := runner.New(runner.Config{
		Store: st, Exec: ex, External: &externalAdapter{projects: projects, materials: materials},
		Briefs: briefs, Results: resultCheck{}, Records: recordsAdapter{files: files},
		Credentials: creds, Tokens: tokens{}, Clock: clk, Logger: logger, Settings: o.settings(),
	})
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	m := &module{sessions: r, RecordReads: st, runner: r, store: st, roster: roster, clock: clk}
	m.tools = tools.Tools(tools.Deps{DB: h, Store: st, Ledger: &ledgerAdapter{writer: writer, reader: reader}, Callers: m})
	return m, nil
}

// need resolves the capability T, adding a failure to errs.
func need[T any](reg *core.Registry, what string, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("agent: resolving %s: %w", what, err))
	}
	return v
}

// newBriefs builds the briefs with one result kind per registered kind, under
// its name and derived schema. A brief's version is the digest of its whole
// text, so any byte change in a schema changes the version of every brief the
// schema enters.
func newBriefs() (*brief.Briefs, error) {
	specs := kinds.All()
	rks := make([]brief.ResultKind, len(specs))
	for i, s := range specs {
		rks[i] = brief.ResultKind{Name: string(s.Name), Schema: s.Schema}
	}
	return brief.New(brief.Options{ResultKinds: rks})
}

func newVerifier(_ context.Context, reg *core.Registry) (any, error) {
	logger, err := core.Resolve[log.Logger](reg)
	switch {
	case err == nil:
		runtoken.RegisterRedaction(logger.Redaction())
	case !errors.Is(err, core.ErrMissingProvider):
		return nil, fmt.Errorf("%s: resolving the logging capability: %w", verifierModule, err)
	}
	p, err := core.Resolve[parts](reg)
	if err != nil {
		return nil, fmt.Errorf("%s: resolving agent's implementations: %w", verifierModule, err)
	}
	return p.verifier(), nil
}

// mount routes each tool at its operation's method and path on the endpoint
// named endpoint.
func (m *module) mount(reg *core.Registry, endpoint string) error {
	router, err := core.Resolve[speedhttp.Router](reg)
	if err != nil {
		return fmt.Errorf("agent: resolving the router: %w", err)
	}
	ep, err := router.Endpoint(endpoint)
	if err != nil {
		return fmt.Errorf("agent: the tools endpoint %q: %w", endpoint, err)
	}
	spec := toolsSpec(endpoint)
	for _, t := range m.tools {
		d := t.Operation.Descriptor()
		ep.Route(d.Method, spec.ResolvePath(d.Path), t.Handler)
	}
	return nil
}

// start declares agent's variables, then deletes the left-over run-token
// credentials and takes up the open runs of each tenant of the roster that is
// not deleted, in roster order.
func (m *module) start(ctx context.Context) error {
	if err := m.runner.Declare(ctx); err != nil {
		return fmt.Errorf("agent: %w", err)
	}
	tenants, err := m.roster.List(ctx)
	if err != nil {
		return fmt.Errorf("agent: listing the tenants at startup: %w", err)
	}
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		tctx, err := m.roster.EnterRegistered(ctx, t.ID)
		if err != nil {
			return fmt.Errorf("agent: entering tenant %q at startup: %w", t.ID, err)
		}
		if err := m.runner.SweepTokens(tctx); err != nil {
			log.FromContext(tctx).WarnContext(tctx, "agent: left-over run-token credentials remain until the next start", "tenant", t.ID)
		}
		if err := m.runner.Recover(tctx); err != nil {
			return fmt.Errorf("agent: taking up the open runs of tenant %q: %w", t.ID, err)
		}
	}
	return nil
}
