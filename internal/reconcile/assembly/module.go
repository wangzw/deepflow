package assembly

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/check"
	"github.com/wangzw/deepflow/internal/reconcile/internal/querykinds"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
	"github.com/wangzw/deepflow/internal/reconcile/migrations"
	"github.com/wangzw/deepflow/internal/train"
)

var (
	_ reconcile.Service = (*instance)(nil)
	_ querykind.Source  = (*instance)(nil)
)

// instance is the product of the module: reconcile's store, which answers
// the read interface, the query kinds over it, and the checks and loops that
// fill it.
type instance struct {
	*store.Store
	checker *check.Checker
	runner  *check.Runner
}

// Kinds returns reconcile's query kinds.
func (*instance) Kinds() []querykind.Kind { return querykinds.Kinds() }

// lower is what the module reads and acts on: the capabilities of the lower
// modules, and the tenant roster.
type lower struct {
	roster       tenant.Catalog
	flow         flow.Service
	ledger       ledger.Reader
	agent        agent.RecordReads
	train        train.Reader
	sandboxes    exec.Sandboxes
	projects     external.Projects
	observations external.Observations
}

// build returns the instance over the database handle and l, without
// starting or writing anything. The service default limits carry the
// assistant's two limits; a project without a policy of its own has none of
// the others, so that judging a timed row of it fails instead of using an
// invented value.
func build(o reconcile.Options, handle *gorm.DB, clk clock.Clock, l lower) (*instance, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	st, err := store.New(store.Config{DB: handle, Seq: changeseq.New(), Stalls: newStallSource(l.flow), Clock: clk})
	if err != nil {
		return nil, err
	}
	lister := newProjectLister(l.projects)
	sandboxes := newSandboxSource(l.sandboxes)
	collector, err := reconcile.NewCollector(reconcile.CollectorConfig{
		DB:        handle,
		Flow:      newFlowSource(l.flow, l.ledger),
		Ledger:    newLedgerSource(lister, l.ledger),
		Agent:     newAgentSource(lister, l.agent),
		Train:     newTrainSource(lister, l.train),
		External:  newExternalSource(lister, l.observations),
		Sandboxes: sandboxes,
		Periods:   st,
		Clock:     clk,
		Interval:  o.CheckInterval,
		DefaultLimits: reconcile.Limits{
			SilentFor: reconcile.LimitSpec{Fixed: o.AssistantSilentFor},
			StopGrace: reconcile.LimitSpec{Fixed: o.AssistantStopGrace},
		},
	})
	if err != nil {
		return nil, err
	}
	checker, err := check.New(check.Config{
		Collector: collector, Store: st, Sink: newStallSink(l.flow), Sandboxes: sandboxes, Grace: o.LeftoverSandboxGrace,
	})
	if err != nil {
		return nil, err
	}
	runner, err := check.NewRunner(check.RunnerConfig{
		Check: checker.Check, Alive: st, Tenants: l.roster, Clock: clk, Interval: o.CheckInterval,
	})
	if err != nil {
		return nil, err
	}
	return &instance{Store: st, checker: checker, runner: runner}, nil
}

// Module returns the descriptor of the reconcile module. New builds
// everything without starting a goroutine or writing; Start starts the alive
// and check loops, whose first check comes one interval later; Stop stops
// them. The module provides reconcile.Service and querykind.Source.
func Module(o reconcile.Options) core.Module {
	return core.Module{
		Name: reconcile.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*log.Logger)(nil), Optional: true},
			{Token: (*flow.Service)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*agent.Reads)(nil)},
			{Token: (*train.Reader)(nil)},
			{Token: (*exec.Sandboxes)(nil)},
			{Token: (*external.Projects)(nil)},
			{Token: (*external.Observations)(nil)},
		},
		Provides: []core.Provision{
			{Token: (*reconcile.Service)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		Resources: []any{db.Migrations{FS: migrations.FS}},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			var errs []error
			var l lower
			database := need[db.Database](reg, "the database", &errs)
			l.roster = need[tenant.Catalog](reg, "the tenant roster", &errs)
			l.flow = need[flow.Service](reg, "flow", &errs)
			l.ledger = need[ledger.Reader](reg, "ledger's reader", &errs)
			l.agent = need[agent.Reads](reg, "agent's reads", &errs)
			l.train = need[train.Reader](reg, "train's reader", &errs)
			l.sandboxes = need[exec.Sandboxes](reg, "exec's sandboxes", &errs)
			l.projects = need[external.Projects](reg, "external's projects", &errs)
			l.observations = need[external.Observations](reg, "external's observations", &errs)
			if err := errors.Join(errs...); err != nil {
				return nil, err
			}
			return build(o, database.DB(), clock.Of(reg), l)
		},
		Start: func(ctx context.Context, reg *core.Registry, i any) error {
			m, err := asInstance(i)
			if err != nil {
				return err
			}
			ctx, _ = log.ContextFor(ctx, reg, reconcile.ModuleName)
			m.runner.Start(ctx)
			return nil
		},
		Stop: func(ctx context.Context, _ *core.Registry, i any) error {
			m, err := asInstance(i)
			if err != nil {
				return err
			}
			return m.runner.Stop(ctx)
		},
	}
}

func asInstance(i any) (*instance, error) {
	m, ok := i.(*instance)
	if !ok {
		return nil, fmt.Errorf("reconcile: an instance of type %T, not the one New builds", i)
	}
	return m, nil
}

// need resolves the capability T, adding a failure to errs.
func need[T any](reg *core.Registry, what string, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("reconcile: resolving %s: %w", what, err))
	}
	return v
}
