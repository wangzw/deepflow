package assembly_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/assembly"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/migrations"
	"github.com/wangzw/deepflow/internal/external/token"
)

const (
	tenantAlpha tenant.ID = "t_alpha"
	tenantBeta  tenant.ID = "t_beta"
	tenantGone  tenant.ID = "t_gone"

	githubURL = "https://github.com"

	dbModule     = "test.db"
	rosterModule = "test.roster"
	credModule   = "test.credentials"
	clockModule  = "test.clock"
	logModule    = "test.log"
)

var (
	validOptions = external.Options{ProjectRoots: []string{"/srv/projects"}, MemoryRoot: "/var/lib/deepflow/memory"}
	confirmedAt  = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	clockStart   = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	// errNoRun is what rig.nextRun gives when no record run comes in time.
	errNoRun = errors.New("no token-state record run within the wait limit")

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

// roster is the tenant catalog of a test: it answers List, Enter and
// EnterRegistered from its tenants as speed's catalog does and records the
// tenants entered with EnterRegistered; any other method panics on the nil
// Catalog. It is safe for concurrent use.
type roster struct {
	tenant.Catalog
	t *testing.T

	mu      sync.Mutex
	tenants []tenant.Tenant
	listErr error
	entered []tenant.ID
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listErr != nil {
		return nil, r.listErr
	}
	return slices.Clone(r.tenants), nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.mu.Lock()
	r.entered = append(r.entered, id)
	r.mu.Unlock()
	return tenanttest.Enter(r.t, ctx, id), nil
}

func (r *roster) Enter(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.mu.Lock()
	i := slices.IndexFunc(r.tenants, func(t tenant.Tenant) bool { return t.ID == id })
	var status tenant.Status
	if i >= 0 {
		status = r.tenants[i].Status
	}
	r.mu.Unlock()
	switch {
	case i < 0:
		return nil, tenant.ErrInvalidTenant
	case status == tenant.StatusDisabled:
		return nil, tenant.ErrTenantDisabled
	case status == tenant.StatusDeleted:
		return nil, tenant.ErrTenantDeleted
	}
	return tenanttest.Enter(r.t, ctx, id), nil
}

// set replaces the tenants and the failure of List.
func (r *roster) set(tenants []tenant.Tenant, listErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tenants, r.listErr = tenants, listErr
}

func (r *roster) enteredIDs() []tenant.ID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.entered)
}

func active(id tenant.ID) tenant.Tenant {
	return tenant.Tenant{ID: id, Name: strings.TrimPrefix(string(id), "t_"), Status: tenant.StatusActive}
}

// rig is what a test drives external's module with: a database with
// external's tables, a roster, the credential fake, a manual clock, a log
// capture, the GitHub API on a loopback server that fails the test on any
// request, and the token-state record runs. newRig empties PATH, so no test
// using a rig runs a real gh.
type rig struct {
	t      *testing.T
	db     db.Database
	store  *store.Store
	roster *roster
	creds  *credFake
	clock  *clocktest.Manual
	logs   *logCapture
	module core.Module
	runs   chan recordRun
}

// recordRun is a token-state record run: its context and its result.
type recordRun struct {
	ctx context.Context
	err error
}

func newRig(t *testing.T, tenants ...tenant.Tenant) *rig {
	t.Helper()
	t.Setenv("PATH", t.TempDir())
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		t.Errorf("request to the GitHub API: %s %s", req.Method, req.URL.Path)
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(api.Close)
	roots := x509.NewCertPool()
	roots.AddCert(api.Certificate())
	d := open(t)
	r := &rig{
		t: t, db: d, store: store.New(d), roster: &roster{t: t, tenants: tenants}, creds: newCredFake(),
		clock: clocktest.New(clockStart), logs: newLogCapture(), runs: make(chan recordRun, 64),
	}
	r.module = assembly.ModuleForTest(validOptions, assembly.TestSeams{
		GitHubAPI: api.URL, RootCAs: roots,
		AfterRecord: func(ctx context.Context, err error) {
			select {
			case r.runs <- recordRun{ctx: ctx, err: err}:
			default:
			}
		},
	})
	return r
}

// drive registers the rig's module beside modules supplying the rig's parts
// and drives them to depth, running action there when it is not nil.
func (r *rig) drive(depth core.Stage, action func(context.Context, *core.Registry) error) error {
	reg := core.New()
	names := []string{external.ModuleName}
	for _, s := range []struct {
		name   string
		value  any
		tokens []core.Token
	}{
		{dbModule, r.db, []core.Token{(*db.Database)(nil)}},
		{rosterModule, r.roster, []core.Token{(*tenant.Catalog)(nil)}},
		{credModule, r.creds, []core.Token{(*credential.Credentials)(nil), (*credential.Uses)(nil)}},
		{clockModule, r.clock, []core.Token{(*clock.Clock)(nil)}},
		{logModule, r.logs, []core.Token{(*log.Logger)(nil)}},
	} {
		var provides []core.Provision
		for _, tok := range s.tokens {
			provides = append(provides, core.Provision{Token: tok})
		}
		reg.Register(core.Module{Name: s.name, Provides: provides})
		reg.Supply(s.value, s.name)
		names = append(names, s.name)
	}
	reg.Register(r.module)
	return reg.Drive(context.Background(), core.Drive{Depth: depth, Participants: names, Action: action})
}

// nextRun waits for the next token-state record run and returns it, its err
// errNoRun when none comes within waitLimit.
func (r *rig) nextRun() recordRun {
	select {
	case run := <-r.runs:
		return run
	case <-time.After(waitLimit):
		return recordRun{err: errNoRun}
	}
}

// open returns a SQLite database with the migrations the descriptor declares
// applied and speed's tenant isolation installed. Failed statements are
// logged to t.
func open(t *testing.T) db.Database {
	t.Helper()
	opts := sqlitetest.Options{DeclarationsOnly: true, Log: t}
	return dbtest.OpenWith(t, opts, catalog.Module(), assembly.Module(validOptions))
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
		remote := githubURL + "/" + p.Name + ".git"
		if err := st.SavePending(ctx, p, remote, githubURL, repo, isNew, confirmedAt); err != nil {
			t.Fatalf("save pending %s in %s: %v", p.Name, id, err)
		}
	}
	project := func(name string) external.Project {
		pid := ids.New[ids.ProjectID]()
		return external.Project{
			ID: pid, Name: name, Root: "/srv/projects/" + name, MemoryDir: validOptions.MemoryRoot + "/" + string(pid), DefaultBranch: "main",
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

// TestModuleDescriptor checks the descriptor's name, its requirements with
// the optional ones, its seven provisions, none exclusive, its migrations and
// its callbacks.
func TestModuleDescriptor(t *testing.T) {
	m := assembly.Module(validOptions)
	if m.Name != external.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, external.ModuleName)
	}
	wantRequires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*tenant.Catalog)(nil)},
		{Token: (*credential.Credentials)(nil)},
		{Token: (*credential.Uses)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
		{Token: (*log.Logger)(nil), Optional: true},
	}
	if !slices.Equal(m.Requires, wantRequires) {
		t.Errorf("Requires = %#v, want %#v", m.Requires, wantRequires)
	}
	wantProvides := []core.Provision{
		{Token: (*external.Projects)(nil)},
		{Token: (*external.Observations)(nil)},
		{Token: (*external.Issues)(nil)},
		{Token: (*external.Checks)(nil)},
		{Token: (*external.Branches)(nil)},
		{Token: (*external.Materials)(nil)},
		{Token: (*querykind.Source)(nil)},
	}
	if !slices.Equal(m.Provides, wantProvides) {
		t.Errorf("Provides = %#v, want %#v", m.Provides, wantProvides)
	}
	if len(m.Resources) != 1 || !reflect.DeepEqual(m.Resources[0], migrations.Migrations()) {
		t.Errorf("Resources = %#v, want external's migrations alone", m.Resources)
	}
	if m.New == nil || m.Start == nil || m.Stop == nil {
		t.Errorf("New, Start or Stop is nil")
	}
}

// TestNewRejectsInvalidOptions checks that New refuses invalid options with
// their validation error and names every required capability it cannot take
// up.
func TestNewRejectsInvalidOptions(t *testing.T) {
	for _, o := range []external.Options{
		{},
		{ProjectRoots: []string{"projects"}, MemoryRoot: validOptions.MemoryRoot},
		{ProjectRoots: validOptions.ProjectRoots, MemoryRoot: "/var/lib/../memory"},
	} {
		instance, err := assembly.Module(o).New(context.Background(), core.New())
		if err == nil {
			t.Errorf("New with %+v = %v, want an error", o, instance)
			continue
		}
		if want := o.Validate(); want == nil || err.Error() != want.Error() {
			t.Errorf("New with %+v: error %q, want the validation error %v", o, err, want)
		}
	}

	_, err := assembly.Module(validOptions).New(context.Background(), core.New())
	if !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("New without capabilities = %v, want ErrMissingProvider", err)
	}
	for _, want := range []string{"the database", "the tenant roster", "the credentials", "the credential uses"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New without capabilities = %v, want it to name %s", err, want)
		}
	}
}

// TestNewRegistersTokenPatterns checks that New registers each supported
// forge's token shapes once with the logging capability's redaction, and that
// the registered patterns mask GitHub-shaped tokens and leave commit ids.
func TestNewRegistersTokenPatterns(t *testing.T) {
	r := newRig(t)
	if err := r.drive(core.StageNew, nil); err != nil {
		t.Fatalf("drive: %v", err)
	}
	patterns := r.logs.registered()
	if len(patterns) != len(assembly.SupportedForgeURLs()) {
		t.Errorf("%d patterns registered, want one per supported forge", len(patterns))
	}
	var matchers []log.Matcher
	for name, m := range patterns {
		if len(m) != 1 {
			t.Errorf("pattern %q registered %d times, want once", name, len(m))
		}
		matchers = append(matchers, m...)
	}
	for _, prefix := range []string{"ghp_", "gho_", "ghs_"} {
		text := "rejected " + prefix + strings.Repeat("a1B2", 9) + " at 09:00"
		if got := log.RedactWith(text, matchers...); got != "rejected "+log.MaskedText+" at 09:00" {
			t.Errorf("a %s token is not masked by the registered patterns", prefix)
		}
	}
	if fine := "github_pat_" + strings.Repeat("Z9_", 10); log.RedactWith(fine, matchers...) != log.MaskedText {
		t.Error("a fine-grained token is not masked by the registered patterns")
	}
	if commit := strings.Repeat("0123456789", 4); log.RedactWith(commit, matchers...) != commit {
		t.Errorf("the registered patterns mask the commit id %s", commit)
	}
}

// TestModuleMigrates checks that the migrations the descriptor declares
// create external's ten tables.
func TestModuleMigrates(t *testing.T) {
	d := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, assembly.Module(validOptions))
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

// TestStartupCleanupEveryTenant checks that Start first deletes the pending
// registrations of every tenant of the roster that is not deleted and keeps
// the confirmed projects, and that it fails when listing the roster or a
// deletion fails.
func TestStartupCleanupEveryTenant(t *testing.T) {
	t.Run("cleanup", func(t *testing.T) {
		r := newRig(t, active(tenantAlpha),
			tenant.Tenant{ID: tenantGone, Name: "gone", Status: tenant.StatusDeleted},
			tenant.Tenant{ID: tenantBeta, Name: "beta", Status: tenant.StatusDisabled},
		)
		for _, id := range []tenant.ID{tenantAlpha, tenantBeta, tenantGone} {
			seed(t, r.store, id)
		}
		if err := r.drive(core.StageStart, nil); err != nil {
			t.Fatalf("drive: %v", err)
		}
		entered := r.roster.enteredIDs()
		if want := []tenant.ID{tenantAlpha, tenantBeta}; len(entered) < 2 || !slices.Equal(entered[:2], want) ||
			slices.Contains(entered, tenantGone) {
			t.Errorf("entered %v, want %v first and never %s", entered, want, tenantGone)
		}
		for id, want := range map[tenant.ID]int64{tenantAlpha: 0, tenantBeta: 0, tenantGone: 2} {
			if got := pendingCount(t, r.db, id); got != want {
				t.Errorf("%s: %d pending registrations, want %d", id, got, want)
			}
			if got, want := projectNames(t, r.store, id), []string{projectName(id)}; !slices.Equal(got, want) {
				t.Errorf("%s: projects %v, want %v", id, got, want)
			}
		}
	})

	t.Run("roster fails", func(t *testing.T) {
		errList := errors.New("roster unavailable")
		r := newRig(t)
		r.roster.set(nil, errList)
		if err := r.drive(core.StageStart, nil); !errors.Is(err, errList) {
			t.Errorf("drive: %v, want %v", err, errList)
		}
	})

	t.Run("deletion fails", func(t *testing.T) {
		r := newRig(t, active(tenantAlpha))
		seed(t, r.store, tenantAlpha)
		if err := r.db.DB().Exec("DROP TABLE external_pending_registrations").Error; err != nil {
			t.Fatalf("drop the pending registrations table: %v", err)
		}
		err := r.drive(core.StageStart, nil)
		if err == nil || !strings.Contains(err.Error(), string(tenantAlpha)) {
			t.Errorf("drive: %v, want a failed deletion in %s", err, tenantAlpha)
		}
	})
}

// TestForgeCLINames checks the CLI names of the supported forges.
func TestForgeCLINames(t *testing.T) {
	if got, want := assembly.ForgeCLINames(), []string{"gh"}; !slices.Equal(got, want) {
		t.Errorf("ForgeCLINames() = %v, want %v", got, want)
	}
}

// TestSupportedForgesDistinctHosts checks that there is a supported forge and
// that no two share a host name, case and scheme ignored.
func TestSupportedForgesDistinctHosts(t *testing.T) {
	urls := assembly.SupportedForgeURLs()
	if len(urls) == 0 {
		t.Fatal("no supported forge")
	}
	seen := map[string]string{}
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" {
			t.Errorf("forge URL %q has no host name: %v", raw, err)
			continue
		}
		host := strings.ToLower(u.Hostname())
		if other, ok := seen[host]; ok {
			t.Errorf("forges %q and %q share the host name %s", other, raw, host)
		}
		seen[host] = raw
	}
}

// TestHolderKindIsModuleName checks that the keeper holds the token
// credential under the module's name.
func TestHolderKindIsModuleName(t *testing.T) {
	if token.HolderKind != external.ModuleName {
		t.Errorf("token.HolderKind = %q, want %q", token.HolderKind, external.ModuleName)
	}
}
