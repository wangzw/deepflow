package flowe2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	changelogdb "github.com/vislake/speed/pkg/changelog/db"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/sqliteconn"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger"
	ledgerassembly "github.com/wangzw/deepflow/internal/ledger/assembly"
)

// tenantID is the tenant the tests write and read in.
const tenantID tenant.ID = "tenant-e2e"

// rigStart is the reading of the rig's clock when the assembly starts.
var rigStart = time.Date(2027, 1, 4, 8, 0, 0, 0, time.UTC)

// rig is the production ledger module with the speed modules it needs,
// assembled over a SQLite file and driven to the start stage.
type rig struct {
	// DB is the database handle, outside any transaction.
	DB *gorm.DB
	// Ledger is the ledger module's capability.
	Ledger ledger.Ledger
	// Clock is the clock of every module in the assembly.
	Clock *clocktest.Manual
}

// rigOption changes what newRig assembles.
type rigOption func(*rigSettings)

// rigSettings is what the options of newRig set.
type rigSettings struct {
	// modules are registered and driven with the rig's own.
	modules []core.Module
	// database is the SQLite file the rig opens; empty means a copy of the
	// migrated template database in the rig's directory.
	database string
}

// newRig assembles speed's configuration, log, db.sqlite, changelog.db,
// clock and tenant catalog modules, the production ledger module and a
// module providing external.Projects that holds every project registered,
// over a new SQLite file in t.TempDir(), or the one the options name, opened
// with the service's connection settings, and drives them to the start
// stage. The clock is a manual one reading rigStart. newRig calls t.Fatalf
// on failure, so it runs on the test's goroutine; the test's cleanup shuts
// the assembly down and calls t.Errorf when that fails.
func newRig(t testing.TB, opts ...rigOption) rig {
	t.Helper()
	var settings rigSettings
	for _, o := range opts {
		o(&settings)
	}
	dir := t.TempDir()
	database := settings.database
	if database == "" {
		database = filepath.Join(dir, "deepflow.db")
		if err := os.WriteFile(database, migratedTemplate(t), 0o600); err != nil {
			t.Fatalf("rig: copying the migrated template database: %v", err)
		}
	}
	path, err := writeRigConfig(dir, database)
	if err != nil {
		t.Fatalf("rig: writing the configuration: %v", err)
	}

	reg := core.New()
	modules := []core.Module{
		config.Module(), jsonformat.Module(), filesource.Module(), log.Module(), sqlite.Module(),
		changelogdb.Module(), clock.Module(), catalog.Module(), projectsModule(), ledgerassembly.Module(),
		migrationCounterModule(),
	}
	modules = append(modules, settings.modules...)
	names := make([]string, 0, len(modules))
	for _, m := range modules {
		reg.Register(m)
		names = append(names, m.Name)
	}
	var diag bytes.Buffer
	reader, err := config.LoadWith(context.Background(), reg, []string{"--config=file://" + path},
		config.LoadOptions{Stderr: &diag})
	if err != nil {
		t.Fatalf("rig: loading the configuration: %v\n%s", err, diag.String())
	}
	reg.Supply(reader, config.ModuleName)
	manual := clocktest.New(rigStart)
	reg.Supply(clock.Clock(manual), clock.ModuleName)

	ready := make(chan rig, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- reg.Drive(context.Background(), core.Drive{
			Depth:        core.StageStart,
			Participants: names,
			Action: func(_ context.Context, reg *core.Registry) error {
				r, err := resolveRig(reg)
				if err != nil {
					return err
				}
				r.Clock = manual
				ready <- r
				<-release
				return nil
			},
		})
	}()
	select {
	case r := <-ready:
		t.Cleanup(func() {
			close(release)
			if err := <-done; err != nil {
				t.Errorf("rig: shutting the assembly down: %v", err)
			}
		})
		return r
	case err := <-done:
		t.Fatalf("rig: driving the assembly: %v", err)
		return rig{}
	}
}

// template is the content of a SQLite file with every migration applied and
// nothing else, built once per test binary.
var template struct {
	once sync.Once
	raw  []byte
}

// migratedTemplate returns the content of a migrated, empty database. The
// first call builds it with a rig of its own over t's directory and fails t
// when that fails; every later call then fails its own t.
func migratedTemplate(t testing.TB) []byte {
	t.Helper()
	template.once.Do(func() {
		file := filepath.Join(t.TempDir(), "template.db")
		r := newRig(t, func(s *rigSettings) { s.database = file })
		out := filepath.Join(t.TempDir(), "migrated.db")
		if err := r.DB.Exec("VACUUM INTO ?", out).Error; err != nil {
			t.Fatalf("rig: writing the template database: %v", err)
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("rig: reading the template database: %v", err)
		}
		template.raw = raw
	})
	if template.raw == nil {
		t.Fatalf("rig: the template database was not written: the first test that asked for it failed")
	}
	return template.raw
}

// writeRigConfig writes the configuration document into dir: speed's log
// goes to a file there, the database is the SQLite file database.
func writeRigConfig(dir, database string) (string, error) {
	doc := map[string]any{
		"log": map[string]any{
			"level":   "info",
			"outputs": []any{map[string]any{"to": "file", "format": "json", "path": filepath.Join(dir, "speed.log")}},
		},
		"db": map[string]any{"sqlite": map[string]any{"dsn": database + sqliteconn.Options}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "speed.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// registeredProjects holds every project registered and confirmed. The
// ledger calls only Project; the other methods are not implemented.
type registeredProjects struct{ external.Projects }

func (registeredProjects) Project(_ context.Context, _ *gorm.DB, id ids.ProjectID) (external.Project, error) {
	return external.Project{ID: id}, nil
}

func projectsModule() core.Module {
	return core.Module{
		Name:     "flowe2e.projects",
		Provides: []core.Provision{{Token: (*external.Projects)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return registeredProjects{}, nil },
	}
}

// migrationRuns is how many times a rig of this test binary found migrations
// pending and ran them.
var migrationRuns atomic.Int64

// migrationCounterModule declares a step that speed calls only when a run has
// migrations pending, and counts those calls in migrationRuns.
func migrationCounterModule() core.Module {
	return core.Module{
		Name: "flowe2e.migrationcounter",
		Resources: []any{db.BeforeMigrate{Run: func(context.Context, []db.PlannedMigration) error {
			migrationRuns.Add(1)
			return nil
		}}},
	}
}

func resolveRig(reg *core.Registry) (rig, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return rig{}, fmt.Errorf("resolving the database: %w", err)
	}
	l, err := core.Resolve[ledger.Ledger](reg)
	if err != nil {
		return rig{}, fmt.Errorf("resolving the ledger: %w", err)
	}
	return rig{DB: database.DB(), Ledger: l}, nil
}
