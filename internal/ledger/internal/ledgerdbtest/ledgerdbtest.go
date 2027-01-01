// Package ledgerdbtest opens a test database with speed's change log on it,
// for the ledger's tests.
package ledgerdbtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/vislake/speed/pkg/changelog"
	changelogdb "github.com/vislake/speed/pkg/changelog/db"
	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"
)

// locatorOptions are the connection settings host gives the service's database.
const locatorOptions = "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)" +
	"&_pragma=synchronous(FULL)&_txlock=immediate"

const streamsModuleName = "ledgerdbtest.streams"

// Fixture is an open test database and the change log on it.
type Fixture struct {
	// DB is the database handle, outside any transaction.
	DB *gorm.DB
	// Log and Keys are the change log capabilities delivered on DB.
	Log  changelog.Log
	Keys changelog.KeyReader
}

// Open returns a fixture on a new SQLite file in t.TempDir(), opened with the
// service's connection settings, foreign keys on included. It assembles speed's
// configuration, log, db.sqlite and changelog.db modules, a module declaring
// streams, and modules, with speed's log written to a file next to the
// database, and drives them through the init stage. A module name given twice
// or equal to one of Open's makes the registry panic. Open calls t.Fatalf on
// failure, so it must run on the test's goroutine; the test's cleanup shuts the
// assembly down and calls t.Errorf when that fails.
func Open(t testing.TB, streams []changelog.Stream, modules ...core.Module) Fixture {
	t.Helper()
	dir := t.TempDir()
	path, err := writeDocument(dir)
	if err != nil {
		t.Fatalf("ledgerdbtest: writing the configuration: %v", err)
	}

	reg := core.New()
	all := []core.Module{
		config.Module(), jsonformat.Module(), filesource.Module(), log.Module(), sqlite.Module(),
		changelogdb.Module(), streamsModule(streams),
	}
	all = append(all, modules...)
	names := make([]string, 0, len(all))
	for _, m := range all {
		reg.Register(m)
		names = append(names, m.Name)
	}
	var diag bytes.Buffer
	reader, err := config.LoadWith(context.Background(), reg, []string{"--config=file://" + path},
		config.LoadOptions{Stderr: &diag})
	if err != nil {
		t.Fatalf("ledgerdbtest: loading the configuration: %v\n%s", err, diag.String())
	}
	reg.Supply(reader, config.ModuleName)

	ready := make(chan Fixture, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- reg.Drive(context.Background(), core.Drive{
			Depth:        core.StageInit,
			Participants: names,
			Action: func(_ context.Context, reg *core.Registry) error {
				f, err := resolve(reg)
				if err != nil {
					return err
				}
				ready <- f
				<-release
				return nil
			},
		})
	}()
	select {
	case f := <-ready:
		t.Cleanup(func() {
			close(release)
			if err := <-done; err != nil {
				t.Errorf("ledgerdbtest: shutting the assembly down: %v", err)
			}
		})
		return f
	case err := <-done:
		t.Fatalf("ledgerdbtest: driving the assembly: %v", err)
		return Fixture{}
	}
}

func writeDocument(dir string) (string, error) {
	doc := map[string]any{
		"log": map[string]any{
			"level":   "info",
			"outputs": []any{map[string]any{"to": "file", "format": "json", "path": filepath.Join(dir, "speed.log")}},
		},
		"db": map[string]any{"sqlite": map[string]any{"dsn": filepath.Join(dir, "ledger.db") + locatorOptions}},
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

func streamsModule(streams []changelog.Stream) core.Module {
	resources := make([]any, 0, len(streams))
	for _, s := range streams {
		resources = append(resources, s)
	}
	return core.Module{Name: streamsModuleName, Resources: resources}
}

func resolve(reg *core.Registry) (Fixture, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return Fixture{}, fmt.Errorf("resolving the database: %w", err)
	}
	logCap, err := core.Resolve[changelog.Log](reg)
	if err != nil {
		return Fixture{}, fmt.Errorf("resolving the change log: %w", err)
	}
	keys, err := core.Resolve[changelog.KeyReader](reg)
	if err != nil {
		return Fixture{}, fmt.Errorf("resolving the change log's key reader: %w", err)
	}
	return Fixture{DB: database.DB(), Log: logCap, Keys: keys}, nil
}
