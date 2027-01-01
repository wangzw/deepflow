package host

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/errclass"
)

// ErrUnknownMigrations reports that the database records migrations no
// registered module declares: a newer version of the program wrote it.
var ErrUnknownMigrations = errors.New("host: the database records migrations this version does not declare")

const (
	snapshotPrefix     = "pre-migrate-"
	snapshotSuffix     = ".db"
	snapshotTimeLayout = "20060102T150405.000000000Z"
	snapshotsKept      = 3
	guardLoggerName    = "host"
)

// CheckMigrationRecords returns an error wrapping ErrUnknownMigrations when the
// database of reg records migrations that no module registered in reg
// declares; the error lists them as module/file in sorted order. A failure to
// read the records is returned wrapped and does not match
// ErrUnknownMigrations. It writes nothing.
func CheckMigrationRecords(ctx context.Context, reg *core.Registry) error {
	_, _, unknown, err := readMigrationRecords(ctx, reg)
	if err != nil {
		return err
	}
	return unknownMigrationsError(unknown)
}

// Resources returns what the module that declares host's table registers in
// reg: host's migrations and the step speed runs before it applies pending
// migrations. Call it once for each registry; Explain reports on the step of
// the latest one.
//
// The step refuses unknown migration records. Unless the database records no
// migration yet, it then checks the database, takes a snapshot into
// SnapshotDir, or keeps the newest one when no start was recorded after it,
// and deletes all but the newest 3 snapshots.
func (s *DatabaseSetup) Resources(reg *core.Registry) []any {
	s.guard.set(false, "")
	return []any{Migrations(), db.BeforeMigrate{Run: func(ctx context.Context, pending []db.PlannedMigration) error {
		return s.beforeMigrate(ctx, reg, pending)
	}}}
}

func (s *DatabaseSetup) beforeMigrate(ctx context.Context, reg *core.Registry, pending []db.PlannedMigration) error {
	s.guard.set(false, "")
	database, applied, unknown, err := readMigrationRecords(ctx, reg)
	if err != nil {
		return err
	}
	if err = unknownMigrationsError(unknown); err != nil {
		return err
	}
	logger := guardLogger(reg)
	keys := make([]string, 0, len(pending))
	for _, m := range pending {
		keys = append(keys, migrationKey(m.Module, m.File))
	}
	if len(applied) == 0 {
		s.guard.set(true, "")
		logger.Info("first start: no migration is recorded, so the database is neither checked nor snapshotted",
			"pending", keys)
		return nil
	}
	if err = sqlite.CheckIntegrity(ctx, s.locator); err != nil {
		return fmt.Errorf("host: the integrity check of the database %s before migrating failed: %w", s.file, err)
	}
	snapshot, taken, err := s.preUpgradeSnapshot(ctx, reg, database.DB())
	if err != nil {
		return err
	}
	pruned := s.pruneSnapshots(logger)
	s.guard.set(true, snapshot)
	logger.Info("checked the database before migrating",
		"pending", keys, "snapshot", snapshot, "snapshot_taken", taken, "snapshots_pruned", pruned)
	return nil
}

func migrationKey(module, file string) string { return module + "/" + file }

// readMigrationRecords returns the database of reg, the migrations it records
// and the sorted keys of the records that no module of reg declares.
func readMigrationRecords(ctx context.Context, reg *core.Registry) (db.Database, []db.MigrationRecord, []string, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("host: resolving the database to check its migration records: %w", err)
	}
	applied, err := db.AppliedMigrations(ctx, database.DB())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("host: reading the migration records: %w", err)
	}
	declared, err := db.DeclaredMigrations(reg, database.Dialect())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("host: reading the declared migrations: %w", err)
	}
	known := make(map[string]bool, len(declared))
	for _, m := range declared {
		known[migrationKey(m.Module, m.File)] = true
	}
	var unknown []string
	for _, r := range applied {
		if key := migrationKey(r.Module, r.File); !known[key] {
			unknown = append(unknown, key)
		}
	}
	slices.Sort(unknown)
	return database, applied, unknown, nil
}

func unknownMigrationsError(unknown []string) error {
	if len(unknown) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s; a newer version of deepflow wrote the database, which is left unchanged",
		ErrUnknownMigrations, strings.Join(unknown, ", "))
}

// preUpgradeSnapshot returns the snapshot that holds the database as it was
// before this version's migrations, and whether it was taken now. The newest
// snapshot is kept when no start was recorded after it: since it was taken,
// only unfinished migrations have changed the database.
func (s *DatabaseSetup) preUpgradeSnapshot(ctx context.Context, reg *core.Registry, handle *gorm.DB) (string, bool, error) {
	dir := s.SnapshotDir()
	existing, err := listSnapshots(dir)
	if err != nil {
		return "", false, err
	}
	if len(existing) > 0 {
		newest := existing[len(existing)-1]
		lastStart, found, startErr := latestStart(ctx, handle)
		if startErr != nil {
			return "", false, startErr
		}
		if !found || newest.at.After(lastStart) {
			return newest.path, false, nil
		}
	}
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return "", false, fmt.Errorf("host: creating the snapshot directory %s: %w", dir, err)
	}
	target := filepath.Join(dir, snapshotPrefix+clock.Of(reg).Now().UTC().Format(snapshotTimeLayout)+snapshotSuffix)
	if err = sqlite.Snapshot(ctx, s.locator, target); err != nil {
		return "", false, fmt.Errorf("host: taking the snapshot %s before migrating: %w", target, err)
	}
	return target, true, nil
}

// latestStart returns the time of the newest start record of any tenant. A
// database without the lifecycle table has none.
func latestStart(ctx context.Context, handle *gorm.DB) (time.Time, bool, error) {
	session := handle.WithContext(tenant.CrossTenant(ctx))
	tables, err := session.Migrator().GetTables()
	if err != nil {
		return time.Time{}, false, fmt.Errorf("host: listing the tables to find the latest start record: %w", err)
	}
	if !slices.Contains(tables, LifecycleTable) {
		return time.Time{}, false, nil
	}
	var rows []LifecycleRecord
	// RecordLifecycle stores every time in UTC, so the text order of recorded_at is its time order.
	err = session.Where("kind = ?", LifecycleStart).Order("recorded_at DESC").Limit(1).Find(&rows).Error
	if err != nil {
		return time.Time{}, false, fmt.Errorf("host: reading the latest start record: %w", err)
	}
	if len(rows) == 0 {
		return time.Time{}, false, nil
	}
	return rows[0].RecordedAt, true, nil
}

type snapshotFile struct {
	path string
	at   time.Time
}

// listSnapshots returns the regular files in dir whose names follow the
// snapshot pattern, oldest first. A missing dir holds none.
func listSnapshots(dir string) ([]snapshotFile, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("host: reading the snapshot directory %s: %w", dir, err)
	}
	var found []snapshotFile
	for _, e := range entries {
		at, ok := snapshotTime(e.Name())
		if ok && e.Type().IsRegular() {
			found = append(found, snapshotFile{path: filepath.Join(dir, e.Name()), at: at})
		}
	}
	slices.SortFunc(found, func(a, b snapshotFile) int { return a.at.Compare(b.at) })
	return found, nil
}

func snapshotTime(name string) (time.Time, bool) {
	stamp, ok := strings.CutPrefix(name, snapshotPrefix)
	if !ok {
		return time.Time{}, false
	}
	if stamp, ok = strings.CutSuffix(stamp, snapshotSuffix); !ok {
		return time.Time{}, false
	}
	at, err := time.Parse(snapshotTimeLayout, stamp)
	return at, err == nil
}

// pruneSnapshots deletes all but the newest snapshotsKept snapshots and returns
// the paths it deleted. A failure is logged as a warning and skipped.
func (s *DatabaseSetup) pruneSnapshots(logger *slog.Logger) []string {
	existing, err := listSnapshots(s.SnapshotDir())
	if err != nil {
		logger.Warn("could not list the database snapshots to prune", "class", snapshotErrClass(err))
		return nil
	}
	var pruned []string
	for _, old := range existing[:max(0, len(existing)-snapshotsKept)] {
		if err := os.Remove(old.path); err != nil {
			logger.Warn("could not delete an old database snapshot", "file", old.path, "class", snapshotErrClass(err))
			continue
		}
		pruned = append(pruned, old.path)
	}
	return pruned
}

func guardLogger(reg *core.Registry) *slog.Logger {
	if logger, err := log.NamedFor(reg, guardLoggerName); err == nil {
		return logger
	}
	return log.Default().With(log.ModuleAttrKey, guardLoggerName)
}

// migrationGuard holds, for Explain, whether the step of the latest registry
// returned nil and the pre-upgrade snapshot it took or kept (none on a first
// start).
type migrationGuard struct {
	mu       sync.Mutex
	done     bool
	snapshot string
}

func (g *migrationGuard) set(done bool, snapshot string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done, g.snapshot = done, snapshot
}

func (g *migrationGuard) explain(err error) error {
	g.mu.Lock()
	done, snapshot := g.done, g.snapshot
	g.mu.Unlock()
	switch {
	case !done:
		return err
	case snapshot == "":
		return fmt.Errorf("host: the migrations applied before the failed one stay applied; "+
			"no pre-upgrade snapshot exists, as this is the first start: %w", err)
	default:
		return fmt.Errorf("host: the migrations applied before the failed one stay applied; "+
			"the pre-upgrade snapshot is %s: %w", snapshot, err)
	}
}

func snapshotErrClass(err error) string {
	return errclass.Of(err,
		errclass.Named{Err: fs.ErrNotExist, Name: "not-exist"},
		errclass.Named{Err: fs.ErrPermission, Name: "permission"})
}
