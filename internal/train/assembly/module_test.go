package assembly_test

import (
	"context"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/assembly"
	"github.com/wangzw/deepflow/internal/train/migrations"
)

const startupRecord = "startup: processing lines and action records started"

// TestModuleDescriptor checks the module's name, requirements, provisions, resources and stages, and that New
// names every capability it cannot resolve.
func TestModuleDescriptor(t *testing.T) {
	m := assembly.Module(train.Options{})
	if m.Name != train.ModuleName {
		t.Errorf("name = %q, want %q", m.Name, train.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*tenant.Catalog)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
		{Token: (*log.Logger)(nil), Optional: true},
		{Token: (*external.Projects)(nil)},
		{Token: (*external.Materials)(nil)},
		{Token: (*external.Checks)(nil)},
		{Token: (*external.Branches)(nil)},
		{Token: (*exec.Sandboxes)(nil)},
		{Token: (*exec.Commands)(nil)},
		{Token: (*exec.Credentials)(nil)},
	}
	if !reflect.DeepEqual(m.Requires, wantRequires) {
		t.Errorf("Requires = %+v, want %+v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*train.Operations)(nil)},
		{Token: (*train.Reader)(nil)},
		{Token: (*querykind.Source)(nil)},
	}
	if !reflect.DeepEqual(m.Provides, wantProvides) {
		t.Errorf("Provides = %+v, want %+v, none exclusive", m.Provides, wantProvides)
	}
	if want := []any{db.Migrations{FS: migrations.FS}}; !reflect.DeepEqual(m.Resources, want) {
		t.Errorf("Resources = %v, want train's migrations", m.Resources)
	}
	if m.New == nil || m.Start == nil || m.Stop == nil {
		t.Error("the descriptor lacks New, Start or Stop")
	}
	if m.Prepare != nil || m.Migrate != nil || m.Init != nil || m.Serve != nil || m.Close != nil {
		t.Error("the descriptor declares a stage other than New, Start and Stop")
	}

	if m.New == nil {
		return
	}
	_, err := m.New(t.Context(), core.New())
	for _, what := range []string{
		"the database", "the tenant roster", "external's projects", "external's materials", "external's checks",
		"external's branches", "exec's sandboxes", "exec's commands", "exec's credentials",
	} {
		if err == nil || !strings.Contains(err.Error(), what) {
			t.Errorf("New on an empty registry = %v, want it to name %s", err, what)
		}
	}
}

func provide(name string, instance any, tokens ...core.Token) core.Module {
	m := core.Module{Name: name, New: func(context.Context, *core.Registry) (any, error) { return instance, nil }}
	for _, tok := range tokens {
		m.Provides = append(m.Provides, core.Provision{Token: tok})
	}
	return m
}

// TestModuleStartsAndStops checks that a registry builds the module from the capabilities it requires, that Start
// processes a project train already has and writes the startup record as train, that the operations it provides
// take a submit, and that Stop returns.
func TestModuleStartsAndStops(t *testing.T) {
	database := sqlitetest.OpenWith(t, sqlitetest.Options{
		Query: url.Values{"_pragma": {"foreign_keys(1)"}}, DeclarationsOnly: true, Log: t,
	}, catalog.Module(), assembly.Module(train.Options{}))
	project := ids.New[ids.ProjectID]()
	ext, x, logs := externaltest.New(), exectest.New(), &logSink{}
	ext.AddProject(external.Project{ID: project, Name: "repo", Root: "/projects/repo", DefaultBranch: "main"},
		"https://forge.example/o/repo.git")
	ext.SetHead(project, "main", external.BranchHead{Head: tipT0, Exists: true})
	x.AddProject(project)
	tctx := tenanttest.Enter(t, context.WithoutCancel(t.Context()), tenantOne)
	if _, err := x.Sandboxes().Create(tctx, exec.CreateRequest{
		Key: "sandbox-key", Project: project, Kind: exec.KindDedicated, Declaration: exec.Declaration{Image: "img"},
	}); err != nil {
		t.Fatalf("create the dedicated sandbox: %v", err)
	}
	st := newStore(t, database.DB())
	seedMain(t, tctx, st, project)

	reg := core.New()
	var names []string
	for _, m := range []core.Module{
		provide("test.db", database, (*db.Database)(nil)),
		provide("test.roster", &roster{t: t}, (*tenant.Catalog)(nil)),
		provide("test.clock", clock.Clock(clocktest.New(epoch)), (*clock.Clock)(nil)),
		provide("test.log", logs, (*log.Logger)(nil)),
		provide("test.external", ext, (*external.Projects)(nil), (*external.Materials)(nil), (*external.Checks)(nil),
			(*external.Branches)(nil)),
		provide("test.sandboxes", x.Sandboxes(), (*exec.Sandboxes)(nil)),
		provide("test.commands", x.Commands(), (*exec.Commands)(nil)),
		provide("test.credentials", x.Credentials(), (*exec.Credentials)(nil)),
		assembly.Module(train.Options{}),
	} {
		reg.Register(m)
		names = append(names, m.Name)
	}
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageStart, Participants: names,
		Action: func(ctx context.Context, reg *core.Registry) error {
			ops, opsErr := core.Resolve[train.Operations](reg)
			reader, readerErr := core.Resolve[train.Reader](reg)
			sources := core.ResolveAll[querykind.Source](reg)
			inst, isInstance := ops.(*assembly.Instance)
			if opsErr != nil || readerErr != nil || !isInstance || reader != train.Reader(inst) ||
				len(sources) != 1 || sources[0] != querykind.Source(inst) {
				t.Fatalf("operations %T, %v; reader %T, %v; sources %v; want the one instance", ops, opsErr, reader, readerErr, sources)
			}
			actx := tenanttest.Enter(t, ctx, tenantOne)
			waitFor(t, actx, reader, "main's observation from the processing at Start", func() bool {
				return observed(t, actx, st, project)
			})
			var startups []map[string]any
			for _, r := range logs.records(t) {
				if r["msg"] == startupRecord {
					startups = append(startups, r)
				}
			}
			if len(startups) != 1 || startups[0][log.ModuleAttrKey] != train.ModuleName || startups[0]["level"] != "INFO" {
				t.Errorf("startup records %v, want one at INFO with module %s", startups, train.ModuleName)
			}
			unit := ids.New[ids.ItemID]()
			res, submitErr := ops.Submit(actx, submitRequest(project, unit))
			if submitErr != nil || res.Outcome != train.OutcomeApplied || res.Seq != 1 {
				t.Errorf("Submit = %+v, %v; want entry 1 applied", res, submitErr)
			}
			if e, entryErr := reader.Entry(actx, nil, project, unit); entryErr != nil || e.Unit != unit || e.State != train.EntryBuilding {
				t.Errorf("Entry = %+v, %v; want the unit building", e.EntryView, entryErr)
			}
			waitFor(t, actx, reader, "the fetch's command", func() bool {
				return running(t, actx, st, project, train.ActionFetch)
			})
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Drive: %v", err)
	}
	logs.noWarnings(t)
}
