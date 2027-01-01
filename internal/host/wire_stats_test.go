package host

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// statsRuns answers the run reads of stats with one finished run and every
// other read of agent with its embedded double.
type statsRuns struct {
	agent.Reads
	records []agent.RunRecord
}

func (s *statsRuns) Runs(context.Context, *gorm.DB, agent.RunQuery) ([]agent.RunRecord, error) {
	return s.records, nil
}

// statsLower returns a wiring entry whose module provides the lower
// capabilities of stats that the production wiring list does not, ledger's and
// agent's, over doubles scripted with one finished run of the global assistant
// that used 7 input tokens at a cost of 70. The run belongs to no project, so
// the wired external, which holds none, is consistent with it.
func statsLower() wiringEntry {
	ended := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)
	reader := &ledgertest.Fake{
		ListItemsFunc: func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
			return ledger.ItemPage{}, nil
		},
		PlansFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) { return nil, nil },
	}
	runs := &statsRuns{Reads: agenttest.New(), records: []agent.RunRecord{{
		ID: "r1", Kind: agent.KindAssistant, StartedAt: ended.Add(-time.Hour), EndedAt: ended,
		Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult},
		Usage: &agent.RunUsage{
			Usage:  agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Input: 7}}}, Cost: 70},
			Source: agent.UsageSourceTotal,
		},
	}}}
	lower := func(name string, token core.Token, instance any) core.Module {
		return core.Module{
			Name:     "statstest." + name,
			Provides: []core.Provision{{Token: token}},
			New:      func(context.Context, *core.Registry) (any, error) { return instance, nil },
		}
	}
	return asmEntry("statstest-lower",
		lower("ledger", (*ledger.Reader)(nil), reader),
		lower("agent", (*agent.Reads)(nil), runs),
	)
}

// TestStatsWired checks stats' place in the wiring list and that an assembly
// with the entry answers a usage call and lists the query kind.
func TestStatsWired(t *testing.T) {
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == stats.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", stats.ModuleName)
	}
	var names []string
	for _, e := range wiring {
		names = append(names, e.module)
	}
	if want := []string{intake.ModuleName, stats.ModuleName, reconcile.ModuleName, telemetry.ModuleName, agent.ModuleName, exec.ModuleName, external.ModuleName}; !slices.Equal(names, want) {
		t.Errorf("wiring entries %v, want %v", names, want)
	}
	modules, err := wiring[at].build(wireInput{cfg: asmConfig(t)})
	if err != nil || len(modules) != 1 || modules[0].Name != stats.ModuleName {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, stats.ModuleName)
	}

	cfg := asmConfig(t)
	var total int64
	var kinds []string
	err = asmStart(t, cfg, func(ctx context.Context, a *assembly) error {
		defer a.markStopping()
		svc, resolveErr := core.Resolve[stats.Service](a.reg)
		if resolveErr != nil {
			return resolveErr
		}
		res, usageErr := svc.Usage(tenanttest.Enter(t, ctx, singleTenantID), nil, stats.ServiceScope(), nil)
		if usageErr != nil {
			return usageErr
		}
		total = int64(res.Summary.Total.Tokens.Input)
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			for _, k := range s.Kinds() {
				kinds = append(kinds, k.Descriptor().Name)
			}
		}
		return nil
	}, statsLower())
	if err != nil {
		t.Fatal(err)
	}
	if total != 7 {
		t.Errorf("total input tokens %d, want 7", total)
	}
	if !slices.Contains(kinds, "stats.usage") {
		t.Errorf("query kinds %v, want stats.usage", kinds)
	}
}
