package host

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	changelogdb "github.com/vislake/speed/pkg/changelog/db"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	ledgerassembly "github.com/wangzw/deepflow/internal/ledger/assembly"
	"github.com/wangzw/deepflow/internal/train"
)

// ledgerKinds are the query kinds the ledger provides.
var ledgerKinds = []string{
	"ledger.change", "ledger.constraint", "ledger.decision", "ledger.event", "ledger.hold",
	"ledger.item", "ledger.pending", "ledger.plan_version", "ledger.submission",
}

// TestLedgerWiringEntry checks the ledger's wiring entry: its place between
// agent's and train's in the list, and that it builds exactly the ledger's
// module descriptor.
func TestLedgerWiringEntry(t *testing.T) {
	index := func(module string) int {
		return slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == module })
	}
	at := index(ledger.ModuleName)
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", ledger.ModuleName)
	}
	if a, x := index(agent.ModuleName), index(train.ModuleName); at != a+1 || at != x-1 {
		t.Errorf("the ledger's entry is at %d, agent's at %d, train's at %d; want it right after agent and right before train", at, a, x)
	}
	modules, err := wiring[at].build(wireInput{cfg: asmConfig(t)})
	if err != nil || len(modules) != 1 {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, ledger.ModuleName)
	}
	got, want := modules[0], ledgerassembly.Module()
	if got.Name != want.Name || !reflect.DeepEqual(got.Requires, want.Requires) ||
		!reflect.DeepEqual(got.Provides, want.Provides) || len(got.Resources) != len(want.Resources) {
		t.Errorf("build gives %+v, want the ledger's descriptor %+v", got, want)
	}
}

// TestLedgerWired checks that an assembly of the production wiring list with
// the test kit's stand-ins resolves every capability of the ledger from the
// module ledger, holds no stand-in for it, assembles speed's change log, and
// that intake reaches the ledger's query kinds.
func TestLedgerWired(t *testing.T) {
	cfg := asmConfig(t)
	var participants, kinds []string
	var problems []string
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		participants = a.participants
		check := func(name string, instance any, err error) {
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", name, err))
			} else if _, ok := instance.(*ledgerassembly.Instance); !ok {
				problems = append(problems, fmt.Sprintf("%s resolves to %T, want the ledger's instance", name, instance))
			}
		}
		l, err := core.Resolve[ledger.Ledger](a.reg)
		check("ledger.Ledger", l, err)
		w, err := core.Resolve[ledger.Writer](a.reg)
		check("ledger.Writer", w, err)
		r, err := core.Resolve[ledger.Reader](a.reg)
		check("ledger.Reader", r, err)
		s, err := core.Resolve[ledger.SessionWriter](a.reg)
		check("ledger.SessionWriter", s, err)
		if !slices.ContainsFunc(core.ResolveAll[querykind.Source](a.reg), func(s querykind.Source) bool {
			_, ok := s.(*ledgerassembly.Instance)
			return ok
		}) {
			problems = append(problems, "no querykind.Source is the ledger's instance")
		}
		catalog, err := core.Resolve[intake.KindCatalog](a.reg)
		if err != nil {
			return err
		}
		for _, k := range catalog.Kinds() {
			if name := k.Descriptor().Name; strings.HasPrefix(name, ledger.ModuleName+".") {
				kinds = append(kinds, name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	if n := len(slices.DeleteFunc(slices.Clone(participants), func(name string) bool { return name != ledger.ModuleName })); n != 1 {
		t.Errorf("%d modules are named %s, want 1", n, ledger.ModuleName)
	}
	if slices.Contains(participants, asmStubPrefix+ledger.ModuleName) {
		t.Errorf("participants %v hold a stand-in for the ledger", participants)
	}
	if !slices.Contains(participants, changelogdb.ModuleName) {
		t.Errorf("participants %v, want %s among them", participants, changelogdb.ModuleName)
	}
	slices.Sort(kinds)
	if !slices.Equal(kinds, ledgerKinds) {
		t.Errorf("the ledger's kinds in intake's catalog %v, want %v", kinds, ledgerKinds)
	}
	asmHealthy(t, cfg)
}

// TestLedgerRefusesUnknownProject checks that the wired ledger asks the wired
// external for the project: creating items for a project external does not
// hold fails naming it, and without a tenant the write is refused.
func TestLedgerRefusesUnknownProject(t *testing.T) {
	const project = "project-unknown"
	cfg := asmConfig(t)
	var withTenant, withoutTenant error
	err := asmStart(t, cfg, func(ctx context.Context, a *assembly) error {
		defer a.markStopping()
		l, err := core.Resolve[ledger.Ledger](a.reg)
		if err != nil {
			return err
		}
		database, err := core.Resolve[db.Database](a.reg)
		if err != nil {
			return err
		}
		create := func(ctx context.Context) error {
			return db.Transact(ctx, database.DB(), func(ctx context.Context, tx *gorm.DB) error {
				_, err := l.CreateItems(ctx, tx, ledger.CreateInput{
					Project: project,
					Tasks: []ledger.NewTask{{
						Ref: "t", Title: "Wire the ledger", Origin: ledger.Origin{Requirement: "REQ-ledger-001"},
						Scope: "host wiring", DoneCriteria: "the ledger runs in the service", TargetBranch: "main",
					}},
					By: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}},
				})
				return err
			})
		}
		withTenant = create(tenanttest.Enter(t, ctx, singleTenantID))
		withoutTenant = create(ctx)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var nf *ledger.NotFoundError
	if !errors.As(withTenant, &nf) || nf.Kind != ledger.RecordKindProject || nf.ID != project {
		t.Errorf("CreateItems for %s: %v, want *ledger.NotFoundError of kind project", project, withTenant)
	}
	if !errors.Is(withoutTenant, tenant.ErrNoTenantInContext) {
		t.Errorf("CreateItems without a tenant: %v, want an error wrapping tenant.ErrNoTenantInContext", withoutTenant)
	}
	asmHealthy(t, cfg)
}
