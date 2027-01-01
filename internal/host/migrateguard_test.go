package host

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
)

const (
	dbMigItems   = "CREATE TABLE dbtest_items (id INTEGER PRIMARY KEY, v TEXT NOT NULL);\nINSERT INTO dbtest_items (id, v) VALUES (1, 'before the upgrade');\n"
	dbMigTwo     = "CREATE TABLE dbtest_two (id INTEGER PRIMARY KEY);\n"
	dbMigThree   = "CREATE TABLE dbtest_three (id INTEGER PRIMARY KEY);\n"
	dbMigBroken  = "INSERT INTO dbtest_missing (id) VALUES (1);\n"
	dbMigFour    = "CREATE TABLE dbtest_four (id INTEGER PRIMARY KEY);\n"
	dbMigFive    = "CREATE TABLE dbtest_five (id INTEGER PRIMARY KEY);\n"
	dbMigFuture  = "CREATE TABLE dbtest_future (id INTEGER PRIMARY KEY);\n"
	dbMigFuture2 = "CREATE TABLE dbtest_future2 (id INTEGER PRIMARY KEY);\n"
	dbMigBulk    = "CREATE TABLE dbtest_bulk (id INTEGER PRIMARY KEY, v TEXT NOT NULL);\n" +
		"INSERT INTO dbtest_bulk (v) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) " +
		"SELECT printf('%0200d', i) FROM n;\n"
	dbMigrateFailed = `"db.sqlite" Migrate`
)

func dbMigKey(file string) string { return dbMigrationsModuleName + "/" + file }

// dbGuardEnv is a data directory the migration tests start the service on
// several times, each start with a fresh setup and registry.
type dbGuardEnv struct {
	t       *testing.T
	root    string
	dataDir string
	keyFile string
	starts  int
}

func newDBGuardEnv(t *testing.T) *dbGuardEnv {
	root := t.TempDir()
	return &dbGuardEnv{t: t, root: root, dataDir: filepath.Join(root, "data"), keyFile: filepath.Join(root, "data", "encryption.key")}
}

func (e *dbGuardEnv) file() string        { return filepath.Join(e.dataDir, databaseFileName) }
func (e *dbGuardEnv) snapshotDir() string { return filepath.Join(e.dataDir, snapshotDirName) }

type dbGuardStart struct {
	setup *DatabaseSetup
	err   error
	log   string
}

// start drives the catalog and run's modules through Init on the data
// directory, running action there when it is not nil.
func (e *dbGuardEnv) start(run *dbGuardRun, action func(context.Context, *core.Registry) error) dbGuardStart {
	e.t.Helper()
	e.starts++
	dir := filepath.Join(e.root, fmt.Sprintf("start-%d", e.starts))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		e.t.Fatal(err)
	}
	setup, err := PrepareDatabase(e.dataDir, e.keyFile)
	if err != nil {
		e.t.Fatal(err)
	}
	h := newDBHarness(dir, setup)
	h.modules = []core.Module{catalog.Module()}
	h.build = func(reg *core.Registry) []core.Module { return run.modules(reg, setup) }
	return dbGuardStart{setup: setup, err: h.drive(e.t.Context(), action), log: h.logFile()}
}

// dbQuery returns the first column of every row query yields on the SQLite
// database dsn, opened outside speed.
func dbQuery(t *testing.T, dsn, query string) []string {
	t.Helper()
	conn, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	rows, err := conn.QueryContext(t.Context(), query)
	if err != nil {
		t.Fatalf("%s on %s: %v", query, dsn, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func dbExec(t *testing.T, dsn, statement string) {
	t.Helper()
	conn, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err = conn.ExecContext(t.Context(), statement); err != nil {
		t.Fatalf("%s on %s: %v", statement, dsn, err)
	}
}

func dbRecords(t *testing.T, dsn string) []string {
	t.Helper()
	return dbQuery(t, dsn, "SELECT module || '/' || file FROM db_migrations ORDER BY module, file")
}

func dbTables(t *testing.T, dsn string) []string {
	t.Helper()
	return dbQuery(t, dsn, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
}

// dbSnapshotDSN opens a snapshot read-only and immutable, so that nothing is
// written beside it.
func dbSnapshotDSN(path string) string { return "file:" + path + "?mode=ro&immutable=1" }

// dbEntries returns the sorted names in dir; a missing dir has none.
func dbEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func (r *dbGuardRun) stepCalls() ([][]string, []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.steps), slices.Clone(r.stepErrs)
}

func dbMustFail(t *testing.T, s dbGuardStart, label string) {
	t.Helper()
	if s.err == nil {
		t.Fatalf("%s: the start succeeded", label)
	}
	t.Logf("%s: %v", label, s.err)
	if !errors.Is(s.err, db.ErrMigrationFailed) {
		t.Errorf("%s: the error does not match db.ErrMigrationFailed", label)
	}
}

// TestMigrationRefusesUnknownRecords checks that records of migrations this
// version does not declare stop the run before any migration or snapshot, and
// that CheckMigrationRecords finds them when nothing is pending.
func TestMigrationRefusesUnknownRecords(t *testing.T) {
	env := newDBGuardEnv(t)
	live := "file:" + env.file()
	a := env.start(&dbGuardRun{
		files:       map[string]string{"0001_items.sql": dbMigItems, "0098_future.sql": dbMigFuture2, "0099_future.sql": dbMigFuture},
		recordStart: true,
	}, nil)
	if a.err != nil {
		t.Fatalf("start A: %v", a.err)
	}
	recordsA := dbRecords(t, live)

	runB := &dbGuardRun{files: map[string]string{"0001_items.sql": dbMigItems, "0003_three.sql": dbMigThree}, recordStart: true}
	b := env.start(runB, nil)
	dbMustFail(t, b, "start B")
	if !errors.Is(b.err, ErrUnknownMigrations) {
		t.Errorf("start B: the error does not match ErrUnknownMigrations")
	}
	wantListed := dbMigKey("0098_future.sql") + ", " + dbMigKey("0099_future.sql")
	if !strings.Contains(b.err.Error(), wantListed) || !strings.Contains(b.err.Error(), dbMigrateFailed) {
		t.Errorf("start B: the error does not fail at %s listing %q", dbMigrateFailed, wantListed)
	}
	if steps, _ := runB.stepCalls(); len(steps) != 1 || !slices.Equal(steps[0], []string{dbMigKey("0003_three.sql")}) {
		t.Errorf("start B: step calls %v, want one with 0003 pending", steps)
	}
	if runB.initRan {
		t.Error("start B: Init ran after the refused run")
	}
	if got := dbRecords(t, live); !slices.Equal(got, recordsA) {
		t.Errorf("start B: records %v, want %v", got, recordsA)
	}
	if slices.Contains(dbTables(t, live), "dbtest_three") {
		t.Error("start B: 0003 was applied")
	}
	if got := dbEntries(t, env.snapshotDir()); len(got) != 0 {
		t.Errorf("start B: snapshots %v were written", got)
	}
	if explained := b.setup.Explain(b.err); explained.Error() != b.err.Error() {
		t.Errorf("start B: Explain changed the step's error to %v", explained)
	}

	runC := &dbGuardRun{files: map[string]string{"0001_items.sql": dbMigItems}, checkRecords: true}
	c := env.start(runC, nil)
	if steps, _ := runC.stepCalls(); len(steps) != 0 {
		t.Errorf("start C: the step was called with nothing pending: %v", steps)
	}
	if !errors.Is(runC.checkErr, ErrUnknownMigrations) || !strings.Contains(runC.checkErr.Error(), dbMigKey("0099_future.sql")) {
		t.Errorf("start C: CheckMigrationRecords in Init = %v, want ErrUnknownMigrations naming 0099", runC.checkErr)
	}
	if !errors.Is(c.err, ErrUnknownMigrations) {
		t.Errorf("start C: the start's error %v does not match ErrUnknownMigrations", c.err)
	}
	var warned bool
	for line := range strings.Lines(string(dbReadFile(t, c.log))) {
		if strings.Contains(line, "unknown migrations") && strings.Contains(line, "0099_future.sql") {
			warned = true
		}
	}
	if !warned {
		t.Error("start C: speed's unknown migrations warning naming 0099 is not in the log file")
	}
	if got := dbRecords(t, live); !slices.Equal(got, recordsA) {
		t.Errorf("start C: records %v, want %v", got, recordsA)
	}

	t.Run("read failure", func(t *testing.T) {
		err := CheckMigrationRecords(t.Context(), core.New())
		if err == nil || errors.Is(err, ErrUnknownMigrations) {
			t.Errorf("CheckMigrationRecords without a database = %v, want an error other than ErrUnknownMigrations", err)
		}
	})
}

// TestMigrationSnapshot checks when the step checks and snapshots the
// database, what the snapshot holds, how many are kept, and that a failure of
// the step applies nothing.
func TestMigrationSnapshot(t *testing.T) {
	t.Run("upgrade", func(t *testing.T) {
		env := newDBGuardEnv(t)
		live := "file:" + env.file()
		files := map[string]string{"0001_items.sql": dbMigItems}

		run1 := &dbGuardRun{files: files, recordStart: true}
		if s := env.start(run1, nil); s.err != nil {
			t.Fatalf("start 1: %v", s.err)
		}
		if steps, errs := run1.stepCalls(); len(steps) != 1 || errs[0] != nil {
			t.Errorf("start 1: step calls %v, errors %v, want one that succeeds", steps, errs)
		}
		if got := dbEntries(t, env.snapshotDir()); len(got) != 0 {
			t.Errorf("start 1: the first start wrote snapshots %v", got)
		}

		run2 := &dbGuardRun{files: files, recordStart: true}
		if s := env.start(run2, nil); s.err != nil {
			t.Fatalf("start 2: %v", s.err)
		}
		if steps, _ := run2.stepCalls(); len(steps) != 0 {
			t.Errorf("start 2: the step was called with nothing pending: %v", steps)
		}

		files["0002_two.sql"] = dbMigTwo
		run3 := &dbGuardRun{files: files, recordStart: true}
		s3 := env.start(run3, nil)
		if s3.err != nil {
			t.Fatalf("start 3: %v", s3.err)
		}
		if steps, _ := run3.stepCalls(); len(steps) != 1 || !slices.Equal(steps[0], []string{dbMigKey("0002_two.sql")}) {
			t.Errorf("start 3: step calls %v, want one with only 0002 pending", steps)
		}
		snaps := dbEntries(t, env.snapshotDir())
		if len(snaps) != 1 || !strings.HasPrefix(snaps[0], snapshotPrefix) {
			t.Fatalf("start 3: snapshots %v, want one", snaps)
		}
		snap3 := filepath.Join(env.snapshotDir(), snaps[0])
		if mode := dbFileMode(t, snap3); mode != 0o600 {
			t.Errorf("snapshot mode %v, want 0600", mode)
		}
		if mode := dbFileMode(t, env.snapshotDir()); mode != 0o700 {
			t.Errorf("snapshot directory mode %v, want 0700", mode)
		}
		if err := sqlite.CheckIntegrity(t.Context(), snap3); err != nil {
			t.Errorf("the snapshot fails the integrity check: %v", err)
		}
		tables := dbTables(t, dbSnapshotDSN(snap3))
		if !slices.Contains(tables, "dbtest_items") || !slices.Contains(tables, LifecycleTable) || slices.Contains(tables, "dbtest_two") {
			t.Errorf("snapshot tables %v, want dbtest_items and %s without dbtest_two", tables, LifecycleTable)
		}
		if got := dbQuery(t, dbSnapshotDSN(snap3), "SELECT v FROM dbtest_items"); !slices.Equal(got, []string{"before the upgrade"}) {
			t.Errorf("snapshot rows of dbtest_items %v", got)
		}
		if got := dbQuery(t, dbSnapshotDSN(snap3), "SELECT kind FROM "+LifecycleTable); len(got) != 2 {
			t.Errorf("snapshot start records %v, want those of starts 1 and 2", got)
		}
		records := dbRecords(t, dbSnapshotDSN(snap3))
		if !slices.Contains(records, dbMigKey("0001_items.sql")) || slices.Contains(records, dbMigKey("0002_two.sql")) {
			t.Errorf("snapshot records %v, want 0001 without 0002", records)
		}
		if !slices.Contains(dbRecords(t, live), dbMigKey("0002_two.sql")) {
			t.Error("start 3: 0002 is not recorded in the database")
		}
		var logged bool
		for line := range strings.Lines(string(dbReadFile(t, s3.log))) {
			logged = logged || strings.Contains(line, `"module":"host"`) && strings.Contains(line, snaps[0]) && strings.Contains(line, "0002_two.sql")
		}
		if !logged {
			t.Error("start 3: no host log line names the pending migration and the snapshot")
		}

		older := []string{"20200101T000000.000000000Z", "20200102T000000.000000000Z", "20200103T000000.000000000Z", "20200104T000000.000000000Z"}
		for _, stamp := range older {
			dbWriteFile(t, filepath.Join(env.snapshotDir(), snapshotPrefix+stamp+snapshotSuffix), "older snapshot")
		}
		unrelated := []string{"notes.txt", snapshotPrefix + "manual" + snapshotSuffix}
		for _, name := range unrelated {
			dbWriteFile(t, filepath.Join(env.snapshotDir(), name), "not a snapshot")
		}
		files["0003_three.sql"] = dbMigThree
		if s := env.start(&dbGuardRun{files: files, recordStart: true}, nil); s.err != nil {
			t.Fatalf("start 4: %v", s.err)
		}
		var snap4 string
		for _, name := range dbEntries(t, env.snapshotDir()) {
			if name != snaps[0] && !slices.Contains(unrelated, name) && !strings.HasPrefix(name, snapshotPrefix+"2020") {
				snap4 = name
			}
		}
		want := []string{snap4, snapshotPrefix + older[3] + snapshotSuffix, snaps[0]}
		want = append(want, unrelated...)
		slices.Sort(want)
		if got := dbEntries(t, env.snapshotDir()); snap4 == "" || !slices.Equal(got, want) {
			t.Errorf("after start 4 the snapshot directory holds %v, want %v", got, want)
		}
	})

	t.Run("unwritable directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root, which writes into a directory without write permission")
		}
		env := newDBGuardEnv(t)
		live := "file:" + env.file()
		files := map[string]string{"0001_items.sql": dbMigItems}
		if s := env.start(&dbGuardRun{files: files, recordStart: true}, nil); s.err != nil {
			t.Fatalf("start 1: %v", s.err)
		}
		records := dbRecords(t, live)
		if err := os.Mkdir(env.snapshotDir(), 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(env.snapshotDir(), 0o700) })

		files["0002_two.sql"] = dbMigTwo
		run := &dbGuardRun{files: files, recordStart: true}
		s := env.start(run, nil)
		dbMustFail(t, s, "start 2")
		target := filepath.Join(env.snapshotDir(), snapshotPrefix)
		if !strings.Contains(s.err.Error(), dbMigrateFailed) || !strings.Contains(s.err.Error(), target) {
			t.Errorf("start 2: the error does not fail at %s naming a target %s...", dbMigrateFailed, target)
		}
		if run.initRan {
			t.Error("start 2: Init ran after the failed run")
		}
		if got := dbRecords(t, live); !slices.Equal(got, records) {
			t.Errorf("start 2: records %v, want %v", got, records)
		}
		if explained := s.setup.Explain(s.err); explained.Error() != s.err.Error() {
			t.Errorf("start 2: Explain changed the step's error to %v", explained)
		}
	})

	t.Run("corrupt database", func(t *testing.T) {
		env := newDBGuardEnv(t)
		live := "file:" + env.file()
		files := map[string]string{"0001_items.sql": dbMigItems, "0002_bulk.sql": dbMigBulk}
		if s := env.start(&dbGuardRun{files: files, recordStart: true}, nil); s.err != nil {
			t.Fatalf("start 1: %v", s.err)
		}
		dbExec(t, live, "PRAGMA wal_checkpoint(TRUNCATE)")
		pageSize := dbQuery(t, live, "PRAGMA page_size")
		root := dbQuery(t, live, "SELECT rootpage FROM sqlite_master WHERE name = 'dbtest_bulk'")
		records := dbRecords(t, live)
		var size, page int64
		if _, err := fmt.Sscan(pageSize[0], &size); err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Sscan(root[0], &page); err != nil || page < 2 {
			t.Fatalf("root page of dbtest_bulk %v (%v), want one beyond the first", root, err)
		}
		if info, err := os.Stat(env.file() + "-wal"); err == nil && info.Size() > 0 {
			t.Fatalf("the closed database still has a write-ahead log of %d bytes", info.Size())
		}
		f, err := os.OpenFile(env.file(), os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.WriteAt(bytes.Repeat([]byte{0xa5}, int(size)), (page-1)*size); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}

		files["0003_three.sql"] = dbMigThree
		run := &dbGuardRun{files: files, recordStart: true}
		s := env.start(run, nil)
		dbMustFail(t, s, "start 2")
		// The step's integrity check reports it: nothing before the step reads dbtest_bulk.
		steps, errs := run.stepCalls()
		if len(steps) != 1 || !errors.Is(errs[0], sqlite.ErrCorrupt) || !strings.Contains(s.err.Error(), env.file()) {
			t.Errorf("start 2: step calls %v with errors %v, want one refused as corrupt naming %s", steps, errs, env.file())
		}
		if got := dbRecords(t, live); !slices.Equal(got, records) {
			t.Errorf("start 2: records %v, want %v", got, records)
		}
		if got := dbEntries(t, env.snapshotDir()); len(got) != 0 {
			t.Errorf("start 2: snapshots %v were written", got)
		}
	})
}

// TestMigrationResumesAfterFailure checks that a failed migration keeps the
// ones before it, that restarts resume from it without replacing the
// pre-upgrade snapshot, and that the old program opens that snapshot.
func TestMigrationResumesAfterFailure(t *testing.T) {
	t.Run("first start", func(t *testing.T) {
		env := newDBGuardEnv(t)
		s := env.start(&dbGuardRun{files: map[string]string{"0001_items.sql": dbMigItems, "0002_broken.sql": dbMigBroken}}, nil)
		dbMustFail(t, s, "start 1")
		explained := s.setup.Explain(s.err)
		if !errors.Is(explained, db.ErrMigrationFailed) || !strings.Contains(explained.Error(), "no pre-upgrade snapshot exists") {
			t.Errorf("Explain = %v, want it to say no pre-upgrade snapshot exists", explained)
		}
		if records := dbRecords(t, "file:"+env.file()); !slices.Contains(records, dbMigKey("0001_items.sql")) {
			t.Errorf("records %v lack 0001", records)
		}
	})

	t.Run("upgrade", func(t *testing.T) {
		env := newDBGuardEnv(t)
		live := "file:" + env.file()
		if s := env.start(&dbGuardRun{files: map[string]string{"0001_items.sql": dbMigItems}, recordStart: true}, nil); s.err != nil {
			t.Fatalf("start 1: %v", s.err)
		}
		upgrade := map[string]string{"0001_items.sql": dbMigItems, "0002_two.sql": dbMigTwo, "0003_three.sql": dbMigBroken, "0004_four.sql": dbMigFour}

		run2 := &dbGuardRun{files: upgrade, recordStart: true}
		s2 := env.start(run2, nil)
		dbMustFail(t, s2, "start 2")
		if !strings.Contains(s2.err.Error(), `"0003_three.sql"`) || !strings.Contains(s2.err.Error(), `"`+dbMigrationsModuleName+`"`) {
			t.Errorf("start 2: the error does not name 0003 and its module")
		}
		records := dbRecords(t, live)
		if !slices.Contains(records, dbMigKey("0002_two.sql")) || slices.Contains(records, dbMigKey("0003_three.sql")) || slices.Contains(records, dbMigKey("0004_four.sql")) {
			t.Errorf("start 2: records %v, want 0002 without 0003 and 0004", records)
		}
		snaps := dbEntries(t, env.snapshotDir())
		if len(snaps) != 1 {
			t.Fatalf("start 2: snapshots %v, want one", snaps)
		}
		snap := filepath.Join(env.snapshotDir(), snaps[0])
		explained := s2.setup.Explain(s2.err)
		t.Logf("start 2 explained: %v", explained)
		if !errors.Is(explained, db.ErrMigrationFailed) || !strings.Contains(explained.Error(), "stay applied") || !strings.Contains(explained.Error(), snap) {
			t.Errorf("start 2: Explain = %v, want it to name %s", explained, snap)
		}

		run3 := &dbGuardRun{files: upgrade, recordStart: true}
		s3 := env.start(run3, nil)
		dbMustFail(t, s3, "start 3")
		if steps, _ := run3.stepCalls(); len(steps) != 1 || !slices.Equal(steps[0], []string{dbMigKey("0003_three.sql"), dbMigKey("0004_four.sql")}) {
			t.Errorf("start 3: step calls %v, want one with 0003 and 0004 pending", steps)
		}
		if got := dbEntries(t, env.snapshotDir()); !slices.Equal(got, snaps) {
			t.Errorf("start 3: snapshots %v, want %v", got, snaps)
		}
		if explained := s3.setup.Explain(s3.err); !strings.Contains(explained.Error(), snap) {
			t.Errorf("start 3: Explain = %v, want it to name %s", explained, snap)
		}

		upgrade["0003_three.sql"] = dbMigThree
		run4 := &dbGuardRun{files: upgrade, recordStart: true}
		if s := env.start(run4, nil); s.err != nil {
			t.Fatalf("start 4: %v", s.err)
		}
		if steps, _ := run4.stepCalls(); len(steps) != 1 {
			t.Errorf("start 4: step calls %v, want one", steps)
		}
		if records := dbRecords(t, live); !slices.Contains(records, dbMigKey("0003_three.sql")) || !slices.Contains(records, dbMigKey("0004_four.sql")) {
			t.Errorf("start 4: records %v lack 0003 or 0004", records)
		}
		if got := dbEntries(t, env.snapshotDir()); !slices.Equal(got, snaps) {
			t.Errorf("start 4: snapshots %v, want %v", got, snaps)
		}

		upgrade["0005_five.sql"] = dbMigFive
		if s := env.start(&dbGuardRun{files: upgrade, recordStart: true}, nil); s.err != nil {
			t.Fatalf("start 5: %v", s.err)
		}
		if got := dbEntries(t, env.snapshotDir()); len(got) != 2 || !slices.Contains(got, snaps[0]) {
			t.Errorf("start 5: snapshots %v, want %s and a new one", got, snaps[0])
		}

		old := &dbGuardEnv{t: t, root: filepath.Join(env.root, "old"), dataDir: filepath.Join(env.root, "old", "data"), keyFile: env.keyFile}
		dbWriteFile(t, old.file(), string(dbReadFile(t, snap)))
		oldRun := &dbGuardRun{files: map[string]string{"0001_items.sql": dbMigItems}, checkRecords: true}
		var items []string
		var starts int64
		s := old.start(oldRun, func(ctx context.Context, reg *core.Registry) error {
			database, err := core.Resolve[db.Database](reg)
			if err != nil {
				return err
			}
			handle := database.DB().WithContext(ctx)
			if err = handle.Raw("SELECT v FROM dbtest_items").Scan(&items).Error; err != nil {
				return err
			}
			return handle.WithContext(tenant.CrossTenant(ctx)).Model(&LifecycleRecord{}).Where("kind = ?", LifecycleStart).Count(&starts).Error
		})
		if s.err != nil {
			t.Fatalf("the old program on the snapshot: %v", s.err)
		}
		if steps, _ := oldRun.stepCalls(); len(steps) != 0 || oldRun.checkErr != nil {
			t.Errorf("the old program: step calls %v, CheckMigrationRecords %v, want none and nil", steps, oldRun.checkErr)
		}
		if !slices.Equal(items, []string{"before the upgrade"}) || starts != 1 {
			t.Errorf("the old program reads items %v and %d start records, want the row and start 1", items, starts)
		}
	})
}

func TestPruneSnapshotsLogsClassNotErrorText(t *testing.T) {
	newSetup := func(t *testing.T) (*DatabaseSetup, *bytes.Buffer, *slog.Logger) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		return &DatabaseSetup{dataDir: filepath.Join(t.TempDir(), "data")}, &buf, logger
	}

	t.Run("listing fails", func(t *testing.T) {
		setup, buf, logger := newSetup(t)
		dbWriteFile(t, setup.SnapshotDir(), "a file where the directory belongs")
		if pruned := setup.pruneSnapshots(logger); len(pruned) != 0 {
			t.Fatalf("pruned %v after a failed listing", pruned)
		}
		out := buf.String()
		if !strings.Contains(out, "class=failed") || strings.Contains(out, setup.SnapshotDir()) || strings.Contains(out, "not a directory") {
			t.Errorf("the log %q lacks class=failed or carries the path or errno text", out)
		}
	})

	t.Run("deleting fails", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root, which deletes from a directory without write permission")
		}
		setup, buf, logger := newSetup(t)
		for i := 1; i <= snapshotsKept+1; i++ {
			name := fmt.Sprintf("%s2020010%dT000000.000000000Z%s", snapshotPrefix, i, snapshotSuffix)
			dbWriteFile(t, filepath.Join(setup.SnapshotDir(), name), "snapshot")
		}
		if err := os.Chmod(setup.SnapshotDir(), 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(setup.SnapshotDir(), 0o700) })
		if pruned := setup.pruneSnapshots(logger); len(pruned) != 0 {
			t.Fatalf("pruned %v from a directory without write permission", pruned)
		}
		out := buf.String()
		if !strings.Contains(out, "class=permission") || !strings.Contains(out, "file=") || strings.Contains(out, "permission denied") {
			t.Errorf("the log %q lacks class=permission or the file, or carries the errno text", out)
		}
	})
}
