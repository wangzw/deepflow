package host

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"

	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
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
	depth    core.Stage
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
	for _, m := range append(modules, h.modules...) {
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
