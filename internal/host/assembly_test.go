package host

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/settings"
	"github.com/vislake/speed/pkg/tenant"
)

func asmModuleNames(modules []core.Module) []string {
	names := make([]string, 0, len(modules))
	for _, m := range modules {
		names = append(names, m.Name)
	}
	slices.Sort(names)
	return names
}

func asmRequiresBootstrap(m core.Module) bool {
	if len(m.Requires) == 0 {
		return false
	}
	last := m.Requires[len(m.Requires)-1]
	return reflect.TypeOf(last.Token) == reflect.TypeOf((*bootstrapped)(nil)) && !last.Optional
}

// TestAssemblyModules checks which modules the assembly registers and drives,
// that wired modules require the bootstrap, and that clashing module names are
// refused before the data directory is touched.
func TestAssemblyModules(t *testing.T) {
	catalogNeed := core.Requirement{Token: (*tenant.Catalog)(nil)}
	own := core.Module{Name: "asmtest-a"}
	glue := core.Module{Name: "host.asmtest-a-glue", Requires: []core.Requirement{catalogNeed}}
	cfg := asmConfig(t)
	a, err := asmAssemble(t, cfg, asmEntry("asmtest-a", own, glue))
	if err != nil {
		t.Fatal(err)
	}

	var want []core.Module
	want = append(want, speedModules(nil, asmBackend(t))...)
	want = append(want, core.Module{Name: ModuleName}, core.Module{Name: asmVerifierModule}, core.Module{Name: asmToolModule}, own, glue)
	for _, e := range asmStubs(asmProduction()) {
		built, err := e.build(wireInput{cfg: cfg})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, built...)
	}
	got := asmModuleNames(a.reg.Modules())
	if !slices.Equal(got, asmModuleNames(want)) {
		t.Errorf("registered modules %v, want %v", got, asmModuleNames(want))
	}
	if participants := slices.Sorted(slices.Values(a.participants)); !slices.Equal(participants, got) {
		t.Errorf("participants %v, want every registered module %v", participants, got)
	}
	for _, name := range []string{own.Name, glue.Name, asmVerifierModule, asmToolModule} {
		m, _ := a.reg.Lookup(name)
		if !asmRequiresBootstrap(m) {
			t.Errorf("module %s does not require the bootstrap: %v", name, m.Requires)
		}
	}
	if m, _ := a.reg.Lookup(glue.Name); len(m.Requires) != 2 || m.Requires[0] != catalogNeed {
		t.Errorf("module %s requires %v, want its own requirement and then the bootstrap", glue.Name, m.Requires)
	}
	if len(glue.Requires) != 1 {
		t.Errorf("wiring changed the entry's descriptor: %v", glue.Requires)
	}

	refusals := []struct {
		name    string
		entries []wiringEntry
		names   []string
	}{
		{
			name:    "one module from two entries",
			entries: []wiringEntry{asmEntry("asmtest-a", own), asmEntry("asmtest-b", core.Module{Name: own.Name})},
			names:   []string{`"asmtest-a"`, `"asmtest-b"`, `"asmtest-a"`},
		},
		{
			name:    "two entries for one module",
			entries: []wiringEntry{asmEntry("asmtest-a", own), asmEntry("asmtest-a", core.Module{Name: "asmtest-c"})},
			names:   []string{`"asmtest-a"`},
		},
		{
			name:    "speed module",
			entries: []wiringEntry{asmEntry("asmtest-a", core.Module{Name: "http"})},
			names:   []string{`"asmtest-a"`, `"http"`},
		},
		{
			name:    "host",
			entries: []wiringEntry{asmEntry("asmtest-a", core.Module{Name: ModuleName})},
			names:   []string{`"asmtest-a"`, `"host"`},
		},
		{
			name:    "test verifier",
			entries: []wiringEntry{asmEntry("asmtest-a", core.Module{Name: asmVerifierModule})},
			names:   []string{`"` + asmVerifierEntry + `"`, `"asmtest-a"`, `"` + asmVerifierModule + `"`},
		},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			cfg := asmConfig(t)
			_, err := asmAssemble(t, cfg, tc.entries...)
			if err == nil {
				t.Fatal("the assembly was built")
			}
			for _, name := range tc.names {
				if !strings.Contains(err.Error(), name) {
					t.Errorf("error %q does not name %s", err, name)
				}
			}
			if _, statErr := os.Stat(cfg.Paths.DataDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the data directory was touched: %v", statErr)
			}
		})
	}
}

type asmBootState struct {
	tenants      []tenant.Tenant
	defaultPIDs  int64
	maxSandboxes int64
	helperRetry  time.Duration
}

func asmReadBootState(ctx context.Context, reg *core.Registry) (asmBootState, error) {
	var s asmBootState
	roster, err := core.Resolve[tenant.Catalog](reg)
	if err != nil {
		return s, err
	}
	if s.tenants, err = roster.List(ctx); err != nil {
		return s, err
	}
	store, err := core.Resolve[settings.Store](reg)
	if err != nil {
		return s, err
	}
	if s.defaultPIDs, err = settings.Get[int64](store, settings.Global(), settingDefaultPIDs); err != nil {
		return s, err
	}
	if s.maxSandboxes, err = settings.Get[int64](store, settings.Global(), settingMaxSandboxes); err != nil {
		return s, err
	}
	s.helperRetry, err = settings.Get[time.Duration](store, settings.Global(), settingHelperRetry)
	return s, err
}

// TestBootstrapIsIdempotent checks that repeated starts keep one active
// tenant, rewrite the settings from the configuration, keep the service
// directories and record one start each.
func TestBootstrapIsIdempotent(t *testing.T) {
	cfg := asmConfig(t)
	second := cfg
	second.Sandbox.MaxSandboxes = cfg.Sandbox.MaxSandboxes + 5
	second.Sandbox.HelperRetry = cfg.Sandbox.HelperRetry + 4*time.Minute

	for i, c := range []Config{cfg, second} {
		var state asmBootState
		err := asmStart(t, c, func(ctx context.Context, a *assembly) error {
			var err error
			state, err = asmReadBootState(ctx, a.reg)
			return err
		})
		if err != nil {
			t.Fatalf("start %d: %v", i+1, err)
		}
		if len(state.tenants) != 1 || state.tenants[0].ID != singleTenantID || state.tenants[0].Name != singleTenantName ||
			state.tenants[0].Status != tenant.StatusActive {
			t.Errorf("start %d: tenants %+v, want only the active tenant %s named %s", i+1, state.tenants, singleTenantID, singleTenantName)
		}
		if state.defaultPIDs != 0 || state.maxSandboxes != int64(c.Sandbox.MaxSandboxes) || state.helperRetry != c.Sandbox.HelperRetry {
			t.Errorf("start %d: settings %+v, want default-pids 0, max-sandboxes %d, helper-retry %s",
				i+1, state, c.Sandbox.MaxSandboxes, c.Sandbox.HelperRetry)
		}
		for _, dir := range []string{c.Paths.ServiceDir, c.Paths.MemoryRoot} {
			info, err := os.Stat(dir)
			if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
				t.Errorf("start %d: service directory %s: %v %v, want a directory with mode 0700", i+1, dir, info, err)
			}
		}
		if got, want := asmKinds(t, c), slices.Repeat([]string{string(LifecycleStart)}, i+1); !slices.Equal(got, want) {
			t.Errorf("start %d: lifecycle rows %v, want %v", i+1, got, want)
		}
		asmHealthy(t, c)
	}
}

// TestBootstrapRefusesUnknownRecordsWhenNothingPending checks that a start
// with no pending migration is refused when the database records a migration
// no module declares, and that the refused start writes nothing.
func TestBootstrapRefusesUnknownRecordsWhenNothingPending(t *testing.T) {
	cfg := asmConfig(t)
	if err := asmStart(t, cfg, nil); err != nil {
		t.Fatalf("first start: %v", err)
	}
	live := asmDatabase(cfg)
	dbExec(t, live, "INSERT INTO db_migrations (module, file, applied_at) "+
		"SELECT 'asmtest-future', '0001_future.sql', applied_at FROM db_migrations LIMIT 1")
	records := dbRecords(t, live)

	err := asmStart(t, cfg, nil)
	if !errors.Is(err, ErrUnknownMigrations) || !strings.Contains(err.Error(), "asmtest-future/0001_future.sql") {
		t.Fatalf("second start: %v, want ErrUnknownMigrations naming asmtest-future/0001_future.sql", err)
	}
	if got := dbRecords(t, live); !slices.Equal(got, records) {
		t.Errorf("migration records %v, want %v", got, records)
	}
	if got := asmKinds(t, cfg); !slices.Equal(got, []string{string(LifecycleStart)}) {
		t.Errorf("lifecycle rows %v, want the first start's only", got)
	}
	if got := asmHostRecords(t, cfg, msgStarting); len(got) != 2 || got[1]["version"] != Version() {
		t.Errorf("records %q: %v, want one per start, the refused one with the version %s", msgStarting, got, Version())
	}
	for _, line := range asmLogProblems(t, cfg) {
		if !strings.Contains(line, "asmtest-future") {
			t.Errorf("service log: %s", line)
		}
	}
}

// asmProbe is a wired module that records its callbacks, what it saw of the
// lifecycle rows and the settings then, and writes a row of its own table in
// Init.
type asmProbe struct {
	mu                  sync.Mutex
	calls               []string
	startsAtInit        int64
	maxSandboxesAtStart int64
	stopsAtClose        int64
}

func (p *asmProbe) record(call string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, call)
}

func asmCountRows(ctx context.Context, reg *core.Registry, kind LifecycleKind) (int64, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return 0, err
	}
	var n int64
	err = database.DB().WithContext(tenant.CrossTenant(ctx)).Model(&LifecycleRecord{}).Where("kind = ?", kind).Count(&n).Error
	return n, err
}

func (p *asmProbe) module() core.Module {
	return core.Module{
		Name:      "asmtest-probe",
		Requires:  []core.Requirement{{Token: (*db.Database)(nil)}, {Token: (*settings.Store)(nil)}},
		Resources: []any{db.Migrations{FS: fstest.MapFS{"sqlite/0001_marks.sql": {Data: []byte("CREATE TABLE asmtest_marks (id INTEGER PRIMARY KEY, what TEXT NOT NULL);\n")}}}},
		Init: func(ctx context.Context, reg *core.Registry, _ any) error {
			p.record("Init")
			n, err := asmCountRows(ctx, reg, LifecycleStart)
			if err != nil {
				return err
			}
			p.startsAtInit = n
			database, err := core.Resolve[db.Database](reg)
			if err != nil {
				return err
			}
			return database.DB().WithContext(tenant.CrossTenant(ctx)).Exec("INSERT INTO asmtest_marks (what) VALUES (?)", "init").Error
		},
		Start: func(_ context.Context, reg *core.Registry, _ any) error {
			p.record("Start")
			store, err := core.Resolve[settings.Store](reg)
			if err != nil {
				return err
			}
			p.maxSandboxesAtStart, err = settings.Get[int64](store, settings.Global(), settingMaxSandboxes)
			return err
		},
		Close: func(ctx context.Context, reg *core.Registry, _ any) error {
			p.record("Close")
			n, err := asmCountRows(ctx, reg, LifecycleStop)
			p.stopsAtClose = n
			return err
		},
	}
}

// TestBusinessModulesAfterBootstrap checks that a wired module's Init runs
// after the bootstrap's Init, its Start after the bootstrap has written the
// settings, and its Close before the bootstrap's.
func TestBusinessModulesAfterBootstrap(t *testing.T) {
	cfg := asmConfig(t)
	probe := &asmProbe{}
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		a.markStopping()
		return nil
	}, asmEntry("asmtest-probe", probe.module()))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(probe.calls, []string{"Init", "Start", "Close"}) {
		t.Errorf("the probe's callbacks %v, want Init, Start and Close", probe.calls)
	}
	if probe.startsAtInit != 1 {
		t.Errorf("the probe's Init saw %d start rows, want the bootstrap's one", probe.startsAtInit)
	}
	if probe.maxSandboxesAtStart != int64(cfg.Sandbox.MaxSandboxes) {
		t.Errorf("the probe's Start read max-sandboxes %d, want the configured %d", probe.maxSandboxesAtStart, cfg.Sandbox.MaxSandboxes)
	}
	if probe.stopsAtClose != 0 {
		t.Errorf("the probe's Close saw %d stop rows, want none before the bootstrap's Close", probe.stopsAtClose)
	}
	if got := asmKinds(t, cfg); !slices.Equal(got, []string{string(LifecycleStart), string(LifecycleStop)}) {
		t.Errorf("lifecycle rows %v, want start and stop", got)
	}
	if got := dbQuery(t, asmDatabase(cfg), "SELECT what FROM asmtest_marks"); !slices.Equal(got, []string{"init"}) {
		t.Errorf("the probe's rows %v, want the one its Init wrote", got)
	}
	asmHealthy(t, cfg)
}

// TestStopRecordedOnlyWithMarker checks that the bootstrap records a stop
// only when the stop marker is set, and which stop reason it writes: a normal
// stop with the marker, a stop during startup with only the stop signal, none
// without either.
func TestStopRecordedOnlyWithMarker(t *testing.T) {
	signal := make(chan struct{})
	close(signal)
	started := []string{string(LifecycleStart)}
	for _, c := range []struct {
		name      string
		marked    bool
		signalled <-chan struct{}
		rows      []string
		reasons   []any
	}{
		{"neither", false, nil, started, nil},
		{"signal only", false, signal, started, []any{stopReasonStartup}},
		{"marker", true, signal, append(slices.Clone(started), string(LifecycleStop)), []any{stopReasonNormal}},
	} {
		cfg := asmConfig(t)
		a, err := asmAssemble(t, cfg)
		if err != nil {
			t.Fatalf("%s: building the assembly: %v", c.name, err)
		}
		a.boot.signalled = c.signalled
		err = a.drive(t.Context(), core.StageStart, func(context.Context, *core.Registry) error {
			if c.marked {
				a.markStopping()
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := asmKinds(t, cfg); !slices.Equal(got, c.rows) {
			t.Errorf("%s: lifecycle rows %v, want %v", c.name, got, c.rows)
		}
		var reasons []any
		for _, record := range asmHostRecords(t, cfg, msgStopping) {
			reasons = append(reasons, record["reason"])
		}
		if !slices.Equal(reasons, c.reasons) {
			t.Errorf("%s: stop reasons %v, want %v", c.name, reasons, c.reasons)
		}
		asmHealthy(t, cfg)
	}
}

// asmMark is the model of the rows a test module writes through the database.
type asmMark struct {
	ID   uint `gorm:"primaryKey"`
	What string
}

func (asmMark) TableName() string { return "asmtest_marks" }

// TestAuditStatementCaptureOff checks that the assembled audit journal
// records no statement for the writes modules make through a model, while
// the record the credential module writes when it removes a departed
// member's credential is written.
func TestAuditStatementCaptureOff(t *testing.T) {
	cfg := asmConfig(t)
	probe := core.Module{
		Name: "asmtest-writer",
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*credential.Credentials)(nil)},
		},
		Resources: []any{db.Migrations{FS: fstest.MapFS{"sqlite/0001_marks.sql": {Data: []byte("CREATE TABLE asmtest_marks (id INTEGER PRIMARY KEY, what TEXT NOT NULL);\n")}}}},
		Start: func(ctx context.Context, reg *core.Registry, _ any) error {
			database, err := core.Resolve[db.Database](reg)
			if err != nil {
				return err
			}
			if err = database.DB().WithContext(tenant.CrossTenant(ctx)).Create(&asmMark{What: "model"}).Error; err != nil {
				return err
			}
			roster, err := core.Resolve[tenant.Catalog](reg)
			if err != nil {
				return err
			}
			scoped, err := roster.Enter(ctx, singleTenantID)
			if err != nil {
				return err
			}
			store, err := core.Resolve[credential.Credentials](reg)
			if err != nil {
				return err
			}
			_, err = store.Create(scoped, credential.Spec{
				Name: "asmtest", Kind: "static", Owner: credential.Owner{User: "asmtest-user"},
				Fields: map[string][]byte{"value": []byte("asmtest")},
			})
			if err != nil {
				return err
			}
			var errs []error
			for _, hook := range core.ResolveAll[authn.MembershipLifecycle](reg) {
				errs = append(errs, hook.MembershipRemoved(ctx, "asmtest-user", singleTenantID))
			}
			return errors.Join(errs...)
		},
	}
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		a.markStopping()
		return nil
	}, asmEntry("asmtest-writer", probe))
	if err != nil {
		t.Fatal(err)
	}
	if got := dbQuery(t, asmDatabase(cfg), "SELECT what FROM asmtest_marks"); !slices.Equal(got, []string{"model"}) {
		t.Fatalf("the module's rows %v, want the one it wrote through the model", got)
	}
	if got := dbQuery(t, asmDatabase(cfg), "SELECT action FROM audit_entries WHERE source = 'statement'"); len(got) != 0 {
		t.Errorf("statement audit rows %v, want none", got)
	}
	if got := dbQuery(t, asmDatabase(cfg), "SELECT action FROM audit_entries WHERE source = 'seam'"); !slices.Equal(got, []string{"credential.manager.credential.removed"}) {
		t.Errorf("seam audit rows %v, want the credential module's removal record", got)
	}
	asmHealthy(t, cfg)
}
