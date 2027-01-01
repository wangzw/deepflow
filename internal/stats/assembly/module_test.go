package assembly

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
)

func TestModuleDescriptor(t *testing.T) {
	t.Parallel()
	m := Module(stats.Options{})
	if m.Name != stats.ModuleName {
		t.Errorf("name = %q, want %q", m.Name, stats.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
		{Token: (*external.Projects)(nil)},
		{Token: (*ledger.Reader)(nil)},
		{Token: (*agent.RecordReads)(nil)},
		{Token: (*telemetry.Reads)(nil)},
	}
	if !reflect.DeepEqual(m.Requires, wantRequires) {
		t.Errorf("Requires = %+v, want %+v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*stats.Service)(nil)},
		{Token: (*querykind.Source)(nil)},
	}
	if !reflect.DeepEqual(m.Provides, wantProvides) {
		t.Errorf("Provides = %+v, want %+v", m.Provides, wantProvides)
	}
	if m.New == nil {
		t.Error("New is nil")
	}
	if m.Prepare != nil || m.Migrate != nil || m.Init != nil || m.Start != nil || m.Serve != nil || m.Stop != nil || m.Close != nil {
		t.Error("the descriptor declares a stage other than New")
	}
	if len(m.Resources) != 0 {
		t.Errorf("Resources = %v, want none", m.Resources)
	}
}

// provider is a test module that supplies one lower capability.
func provider(name string, instance any, token core.Token) core.Module {
	return core.Module{
		Name:     name,
		Provides: []core.Provision{{Token: token}},
		New:      func(context.Context, *core.Registry) (any, error) { return instance, nil },
	}
}

func TestModuleNewBuildsService(t *testing.T) {
	t.Parallel()
	ended := time.Date(2026, 3, 11, 10, 0, 0, 0, time.UTC)
	projects := &projectsStub{list: []external.Project{{ID: "p1", Name: "one"}}}
	runs := &agentStub{recs: []agent.RunRecord{{
		ID: "r1", Kind: agent.KindEngineer, StartedAt: ended.Add(-time.Hour), EndedAt: ended,
		Owner:   agent.Owner{Project: "p1", Item: "u1"},
		Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult},
		Usage: &agent.RunUsage{
			Usage:  agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Input: 7}}}, Cost: 70},
			Source: agent.UsageSourceTotal,
		},
	}}}

	reg := core.New()
	reg.Register(core.Module{
		Name:     "stats-test-db",
		Provides: []core.Provision{{Token: (*db.Database)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return sqlitetest.Open(t), nil
		},
	})
	reg.Register(core.Module{
		Name:     "stats-test-clock",
		Provides: []core.Provision{{Token: (*clock.Clock)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return clocktest.New(ended.Add(48 * time.Hour)), nil
		},
	})
	reg.Register(provider("stats-test-external", projects, (*external.Projects)(nil)))
	reg.Register(provider("stats-test-ledger", &ledgerStub{}, (*ledger.Reader)(nil)))
	reg.Register(provider("stats-test-agent", runs, (*agent.RecordReads)(nil)))
	reg.Register(provider("stats-test-telemetry", &telemetryStub{}, (*telemetry.Reads)(nil)))
	reg.Register(Module(stats.Options{}))

	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageInit,
		Participants: []string{
			"stats-test-db", "stats-test-clock", "stats-test-external", "stats-test-ledger",
			"stats-test-agent", "stats-test-telemetry", stats.ModuleName,
		},
		Action: func(ctx context.Context, reg *core.Registry) error {
			svc, err := core.Resolve[stats.Service](reg)
			if err != nil {
				return err
			}
			res, err := svc.Usage(tenantCtx(t), nil, stats.ServiceScope(), nil)
			if err != nil {
				return err
			}
			if got := res.Summary.Total.Tokens.Input; got != 7 {
				t.Errorf("total input tokens = %d, want 7", got)
			}
			if got := res.Summary.Total.Cost; got != 70 {
				t.Errorf("total cost = %d, want 70", got)
			}
			if res.Service == nil || len(res.Service.Projects) != 1 || res.Service.Projects[0].Project != ids.ProjectID("p1") {
				t.Errorf("service detail = %+v, want the one project p1", res.Service)
			}
			sources := core.ResolveAll[querykind.Source](reg)
			if len(sources) != 1 {
				t.Fatalf("%d query sources, want 1", len(sources))
			}
			kinds := sources[0].Kinds()
			if len(kinds) != 1 || kinds[0].Descriptor().Name != "stats.usage" {
				t.Errorf("kinds = %+v, want the one kind stats.usage", kinds)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

func TestTenantReachesEveryPort(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	ended := time.Date(2026, 3, 11, 10, 0, 0, 0, time.UTC)
	since := ended.Add(-48 * time.Hour)

	projects := &projectsStub{}
	reader := &ledgerStub{
		items: map[ids.ItemID]ledger.Item{"u1": unitItem("u1", "t1", ledger.StatusLanded, since)},
		plans: map[ids.ItemID]int{"u1": 1},
	}
	runs := &agentStub{recs: []agent.RunRecord{{
		ID: "r1", Kind: agent.KindEngineer, StartedAt: ended.Add(-time.Hour), EndedAt: ended,
		Owner:   agent.Owner{Project: "p1", Item: "u1"},
		Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult},
	}}}
	tel := &telemetryStub{}

	database := sqlitetest.Open(t)
	inst, err := build(database.DB(), clocktest.New(ended.Add(48*time.Hour)), time.UTC, lower{
		projects: projects, reader: reader, runs: runs, telemetry: tel,
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if _, err := inst.Usage(ctx, nil, stats.UnitScope("u1"), nil); err != nil {
		t.Fatalf("Usage: %v", err)
	}

	var own *gorm.DB
	for name, l := range map[string]*callLog{"ledger": &reader.callLog, "agent": &runs.callLog, "telemetry": &tel.callLog} {
		if len(l.calls) == 0 {
			t.Errorf("%s was not called", name)
		}
		for _, c := range l.calls {
			if !c.hasT || c.tenant != "t1" {
				t.Errorf("%s %s got tenant %q (present %v), want t1", name, c.method, c.tenant, c.hasT)
			}
			if c.tx == nil {
				t.Errorf("%s %s got no transaction", name, c.method)
			} else if own == nil {
				own = c.tx
			} else if c.tx != own {
				t.Errorf("%s %s got a different transaction than the other calls", name, c.method)
			}
		}
	}
}

func TestModuleMissingCapabilityRefusesStart(t *testing.T) {
	t.Parallel()
	reg := core.New()
	reg.Register(core.Module{
		Name:     "stats-test-db",
		Provides: []core.Provision{{Token: (*db.Database)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return sqlitetest.Open(t), nil
		},
	})
	reg.Register(provider("stats-test-external", &projectsStub{}, (*external.Projects)(nil)))
	reg.Register(provider("stats-test-ledger", &ledgerStub{}, (*ledger.Reader)(nil)))
	reg.Register(provider("stats-test-agent", &agentStub{}, (*agent.RecordReads)(nil)))
	reg.Register(Module(stats.Options{}))

	err := reg.Drive(t.Context(), core.Drive{
		Depth:        core.StageInit,
		Participants: []string{"stats-test-db", "stats-test-external", "stats-test-ledger", "stats-test-agent", stats.ModuleName},
	})
	if err == nil {
		t.Fatal("drive without a telemetry provider succeeded")
	}
}
