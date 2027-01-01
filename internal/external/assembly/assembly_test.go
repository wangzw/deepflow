package assembly_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/assembly"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

const (
	tenantAlpha tenant.ID = "t_alpha"
	tenantBeta  tenant.ID = "t_beta"
	tenantGone  tenant.ID = "t_gone"

	dbModule     = "test.db"
	rosterModule = "test.roster"
)

var (
	validOptions = external.Options{MemoryRoot: "/var/lib/deepflow/memory"}
	confirmedAt  = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

	// externalTables are the tables external's migrations create, by name.
	externalTables = []string{
		"external_changes",
		"external_comments",
		"external_forge_credentials",
		"external_issues",
		"external_observation_progress",
		"external_pending_registrations",
		"external_projects",
		"external_target_branches",
		"external_token_states",
		"external_write_records",
	}
)

// roster answers List and EnterRegistered and records the tenants entered;
// any other method panics on the nil Catalog.
type roster struct {
	tenant.Catalog
	t       *testing.T
	tenants []tenant.Tenant
	listErr error
	entered []tenant.ID
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	if r.listErr != nil {
		return nil, r.listErr
	}
	return slices.Clone(r.tenants), nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.entered = append(r.entered, id)
	return tenanttest.Enter(r.t, ctx, id), nil
}

// open returns a SQLite database with the migrations the descriptor declares
// applied and speed's tenant isolation installed. Failed statements are
// logged to t.
func open(t *testing.T) db.Database {
	t.Helper()
	opts := sqlitetest.Options{DeclarationsOnly: true, Log: t}
	return sqlitetest.OpenWith(t, opts, catalog.Module(), assembly.Module(validOptions))
}

// drive registers external's module beside a database module and a roster
// module supplied with d and r, and drives the three to depth, running action
// there when it is not nil.
func drive(d db.Database, r tenant.Catalog, depth core.Stage, action func(context.Context, *core.Registry) error) error {
	reg := core.New()
	reg.Register(core.Module{Name: dbModule, Provides: []core.Provision{{Token: (*db.Database)(nil)}}})
	reg.Register(core.Module{Name: rosterModule, Provides: []core.Provision{{Token: (*tenant.Catalog)(nil)}}})
	reg.Register(assembly.Module(validOptions))
	reg.Supply(d, dbModule)
	reg.Supply(r, rosterModule)
	return reg.Drive(context.Background(), core.Drive{
		Depth:        depth,
		Participants: []string{dbModule, rosterModule, external.ModuleName},
		Action:       action,
	})
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

// projectName is the name of the project seed confirms in tenant id.
func projectName(id tenant.ID) string { return "acme/" + string(id) }

// seed gives tenant id a confirmed project with a pending update of it and a
// pending first registration of another repository.
func seed(t *testing.T, st *store.Store, id tenant.ID) {
	t.Helper()
	ctx := enter(t, id)
	save := func(p external.Project, repoID string, isNew bool) {
		t.Helper()
		repo := forge.RepoInfo{ID: repoID, Path: p.Name, DefaultBranch: p.DefaultBranch}
		remote := "https://github.com/" + p.Name + ".git"
		if err := st.SavePending(ctx, p, remote, "https://github.com", repo, isNew, confirmedAt); err != nil {
			t.Fatalf("save pending %s in %s: %v", p.Name, id, err)
		}
	}
	project := func(name string) external.Project {
		pid := ids.New[ids.ProjectID]()
		return external.Project{
			ID: pid, Name: name, Root: "/srv/" + name, MemoryDir: validOptions.MemoryRoot + "/" + string(pid), DefaultBranch: "main",
		}
	}

	confirmed := project(projectName(id))
	save(confirmed, "R_1", true)
	if _, err := st.Confirm(ctx, confirmed.ID, confirmedAt); err != nil {
		t.Fatalf("confirm in %s: %v", id, err)
	}
	renamed := confirmed
	renamed.Name += "-renamed"
	save(renamed, "R_1", false)
	save(project("acme/fresh"), "R_2", true)
}

func pendingCount(t *testing.T, d db.Database, id tenant.ID) int64 {
	t.Helper()
	var n int64
	if err := d.DB().WithContext(enter(t, id)).Model(&store.PendingRegistrationRow{}).Count(&n).Error; err != nil {
		t.Fatalf("count pending registrations of %s: %v", id, err)
	}
	return n
}

func projectNames(t *testing.T, st *store.Store, id tenant.ID) []string {
	t.Helper()
	projects, err := st.ListProjects(enter(t, id), nil)
	if err != nil {
		t.Fatalf("list projects of %s: %v", id, err)
	}
	var names []string
	for _, p := range projects {
		names = append(names, p.Name)
	}
	return names
}

func kindNames(kinds []querykind.Kind) []string {
	var names []string
	for _, k := range kinds {
		names = append(names, k.Descriptor().Name)
	}
	return names
}

// TestModuleDescriptor checks the descriptor's name, requirements, migrations
// and provision, that New refuses invalid options with their validation error,
// and that the instance it builds is the query kinds' source.
func TestModuleDescriptor(t *testing.T) {
	m := assembly.Module(validOptions)
	if m.Name != external.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, external.ModuleName)
	}
	wantRequires := []core.Requirement{{Token: (*db.Database)(nil)}, {Token: (*tenant.Catalog)(nil)}}
	if !slices.Equal(m.Requires, wantRequires) {
		t.Errorf("Requires = %#v, want %#v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{{Token: (*querykind.Source)(nil)}}
	if !slices.Equal(m.Provides, wantProvides) {
		t.Errorf("Provides = %#v, want %#v", m.Provides, wantProvides)
	}
	if len(m.Resources) != 1 || !reflect.DeepEqual(m.Resources[0], migrations.Migrations()) {
		t.Errorf("Resources = %#v, want external's migrations alone", m.Resources)
	}
	if m.New == nil || m.Start == nil {
		t.Errorf("New or Start is nil")
	}

	t.Run("invalid options", func(t *testing.T) {
		for _, o := range []external.Options{{}, {MemoryRoot: "memory"}, {MemoryRoot: "/var/lib/../memory"}} {
			instance, err := assembly.Module(o).New(context.Background(), core.New())
			if err == nil {
				t.Errorf("New with %+v = %v, want an error", o, instance)
				continue
			}
			if want := o.Validate(); want == nil || err.Error() != want.Error() {
				t.Errorf("New with %+v: error %q, want the validation error %v", o, err, want)
			}
		}
	})

	t.Run("instance", func(t *testing.T) {
		err := drive(open(t), &roster{t: t}, core.StageNew, func(_ context.Context, reg *core.Registry) error {
			sources := core.ResolveAll[querykind.Source](reg)
			if len(sources) != 1 {
				return fmt.Errorf("%d query kind sources, want 1", len(sources))
			}
			got, want := kindNames(sources[0].Kinds()), kindNames(store.Kinds())
			if len(want) != len(externalTables) || !slices.Equal(got, want) {
				return fmt.Errorf("kinds = %v, want %v", got, want)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("drive: %v", err)
		}
	})
}

// TestModuleMigrates checks that the migrations the descriptor declares
// create external's ten tables.
func TestModuleMigrates(t *testing.T) {
	d := sqlitetest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, assembly.Module(validOptions))
	var tables []string
	err := d.DB().Raw(`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'external\_%' ESCAPE '\' ORDER BY name`).
		Scan(&tables).Error
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	if !slices.Equal(tables, externalTables) {
		t.Errorf("tables = %v, want %v", tables, externalTables)
	}
}

// TestStartupCleanupEveryTenant checks that Start deletes the pending
// registrations of every tenant of the roster that is not deleted and keeps
// the confirmed projects, and that it fails when listing the roster or a
// deletion fails.
func TestStartupCleanupEveryTenant(t *testing.T) {
	t.Run("cleanup", func(t *testing.T) {
		d := open(t)
		st := store.New(d)
		for _, id := range []tenant.ID{tenantAlpha, tenantBeta, tenantGone} {
			seed(t, st, id)
		}
		r := &roster{t: t, tenants: []tenant.Tenant{
			{ID: tenantAlpha, Name: "alpha", Status: tenant.StatusActive},
			{ID: tenantGone, Name: "gone", Status: tenant.StatusDeleted},
			{ID: tenantBeta, Name: "beta", Status: tenant.StatusDisabled},
		}}
		if err := drive(d, r, core.StageStart, nil); err != nil {
			t.Fatalf("drive: %v", err)
		}
		if want := []tenant.ID{tenantAlpha, tenantBeta}; !slices.Equal(r.entered, want) {
			t.Errorf("entered %v, want %v", r.entered, want)
		}
		for id, want := range map[tenant.ID]int64{tenantAlpha: 0, tenantBeta: 0, tenantGone: 2} {
			if got := pendingCount(t, d, id); got != want {
				t.Errorf("%s: %d pending registrations, want %d", id, got, want)
			}
			if got, want := projectNames(t, st, id), []string{projectName(id)}; !slices.Equal(got, want) {
				t.Errorf("%s: projects %v, want %v", id, got, want)
			}
		}
	})

	t.Run("roster fails", func(t *testing.T) {
		errList := errors.New("roster unavailable")
		r := &roster{t: t, listErr: errList}
		if err := drive(open(t), r, core.StageStart, nil); !errors.Is(err, errList) {
			t.Errorf("drive: %v, want %v", err, errList)
		}
	})

	t.Run("deletion fails", func(t *testing.T) {
		d := open(t)
		seed(t, store.New(d), tenantAlpha)
		if err := d.DB().Exec("DROP TABLE external_pending_registrations").Error; err != nil {
			t.Fatalf("drop the pending registrations table: %v", err)
		}
		r := &roster{t: t, tenants: []tenant.Tenant{{ID: tenantAlpha, Name: "alpha", Status: tenant.StatusActive}}}
		err := drive(d, r, core.StageStart, nil)
		if err == nil || !strings.Contains(err.Error(), string(tenantAlpha)) {
			t.Errorf("drive: %v, want a failed deletion in %s", err, tenantAlpha)
		}
	})
}
