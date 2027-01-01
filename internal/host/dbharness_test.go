package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"testing/fstest"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
)

// dbHarness drives a registry of speed's configuration, log and db.sqlite
// modules, plus the modules a test adds, from a JSON document it writes into
// dir. speed's log goes to a JSON file in dir, never to the test output.
type dbHarness struct {
	dir string
	// db is the value of the document's db key, from DBSection; tests may edit it.
	db map[string]any
	// pool holds further keys of the db.sqlite section, such as max-open-conns.
	pool map[string]any
	// sections holds further top-level sections of the document.
	sections map[string]any
	modules  []core.Module
	// build returns further modules made for the registry being driven.
	build func(reg *core.Registry) []core.Module
	depth core.Stage
	// diag receives what the configuration load writes.
	diag bytes.Buffer
}

func newDBHarness(dir string, setup *DatabaseSetup) *dbHarness {
	return &dbHarness{dir: dir, db: setup.DBSection(), depth: core.StageInit}
}

func (h *dbHarness) logFile() string { return filepath.Join(h.dir, "speed.log") }

func (h *dbHarness) sqliteSection() map[string]any {
	section, _ := h.db["sqlite"].(map[string]any)
	return section
}

func (h *dbHarness) writeDocument() (string, error) {
	sq := maps.Clone(h.sqliteSection())
	maps.Copy(sq, h.pool)
	dbValue := maps.Clone(h.db)
	dbValue["sqlite"] = sq
	doc := map[string]any{
		"log": map[string]any{
			"level":   "info",
			"outputs": []any{map[string]any{"to": "file", "format": "json", "path": h.logFile()}},
		},
	}
	maps.Copy(doc, h.sections)
	doc["db"] = dbValue
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	path := filepath.Join(h.dir, "speed.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// drive loads the document and drives every registered module to h.depth,
// running action there when it is not nil.
func (h *dbHarness) drive(ctx context.Context, action func(context.Context, *core.Registry) error) error {
	path, err := h.writeDocument()
	if err != nil {
		return fmt.Errorf("writing the document: %w", err)
	}
	reg := core.New()
	modules := []core.Module{config.Module(), jsonformat.Module(), filesource.Module(), log.Module(), sqlite.Module()}
	modules = append(modules, h.modules...)
	if h.build != nil {
		modules = append(modules, h.build(reg)...)
	}
	for _, m := range modules {
		reg.Register(m)
	}
	reader, err := config.LoadWith(ctx, reg, []string{"--config=file://" + path}, config.LoadOptions{Stderr: &h.diag})
	if err != nil {
		return fmt.Errorf("loading the document: %w", err)
	}
	reg.Supply(reader, config.ModuleName)
	var names []string
	for _, m := range reg.Modules() {
		names = append(names, m.Name)
	}
	if action == nil {
		action = func(context.Context, *core.Registry) error { return nil }
	}
	return reg.Drive(ctx, core.Drive{Depth: h.depth, Participants: names, Action: action})
}

const (
	dbGuardModuleName      = "dbtest.guard"
	dbMigrationsModuleName = "dbtest.migrations"
	dbGuardTenant          = "dbtest"
	dbGuardVersion         = "v0.0.0-dbtest"
)

// dbGuardRun is one service start of the migration tests: the sqlite
// migrations dbtest.migrations declares (file name to body) and what the Init
// of dbtest.guard, which declares host's resources, does. It records the calls
// of host's step and what Init saw.
type dbGuardRun struct {
	files map[string]string
	// checkRecords makes Init call CheckMigrationRecords first and return its error.
	checkRecords bool
	// recordStart makes Init write a start record for tenant dbtest, creating it when missing.
	recordStart bool

	mu       sync.Mutex
	steps    [][]string
	stepErrs []error
	initRan  bool
	checkErr error
}

// modules returns dbtest.migrations and dbtest.guard for reg, with host's
// step wrapped to record its calls.
func (r *dbGuardRun) modules(reg *core.Registry, setup *DatabaseSetup) []core.Module {
	fsys := fstest.MapFS{}
	for name, body := range r.files {
		fsys["sqlite/"+name] = &fstest.MapFile{Data: []byte(body)}
	}
	resources := setup.Resources(reg)
	for i, resource := range resources {
		step, ok := resource.(db.BeforeMigrate)
		if !ok {
			continue
		}
		resources[i] = db.BeforeMigrate{Run: func(ctx context.Context, pending []db.PlannedMigration) error {
			err := step.Run(ctx, pending)
			var keys []string
			for _, m := range pending {
				keys = append(keys, m.Module+"/"+m.File)
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			r.steps = append(r.steps, keys)
			r.stepErrs = append(r.stepErrs, err)
			return err
		}}
	}
	return []core.Module{
		{
			Name:      dbMigrationsModuleName,
			Requires:  []core.Requirement{{Token: (*db.Database)(nil)}},
			Resources: []any{db.Migrations{FS: fsys}},
		},
		{
			Name:      dbGuardModuleName,
			Requires:  []core.Requirement{{Token: (*db.Database)(nil)}, {Token: (*tenant.Catalog)(nil)}},
			Resources: resources,
			Init:      r.init,
		},
	}
}

func (r *dbGuardRun) init(ctx context.Context, reg *core.Registry, _ any) error {
	r.mu.Lock()
	r.initRan = true
	r.mu.Unlock()
	if r.checkRecords {
		err := CheckMigrationRecords(ctx, reg)
		r.mu.Lock()
		r.checkErr = err
		r.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if !r.recordStart {
		return nil
	}
	roster, err := core.Resolve[tenant.Catalog](reg)
	if err != nil {
		return err
	}
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return err
	}
	err = roster.Create(ctx, tenant.Tenant{ID: dbGuardTenant, Name: dbGuardTenant, Status: tenant.StatusActive, OwnerAccount: "owner-" + dbGuardTenant})
	if err != nil && !errors.Is(err, tenant.ErrTenantExists) {
		return err
	}
	return RecordLifecycle(ctx, database.DB(), roster, LifecycleStart, clock.Of(reg).Now(), dbGuardVersion)
}
