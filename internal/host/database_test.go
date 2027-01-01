package host

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
)

type dbPragmas struct {
	synchronous, journalMode, foreignKeys, busyTimeout string
}

// dbReadPragmas holds four pooled connections at once and reads the pragmas
// of each.
func dbReadPragmas(ctx context.Context, pool *sql.DB) ([]dbPragmas, error) {
	var conns []*sql.Conn
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	for range 4 {
		c, err := pool.Conn(ctx)
		if err != nil {
			return nil, err
		}
		conns = append(conns, c)
	}
	var out []dbPragmas
	for _, c := range conns {
		var p dbPragmas
		for name, dst := range map[string]*string{
			"synchronous": &p.synchronous, "journal_mode": &p.journalMode,
			"foreign_keys": &p.foreignKeys, "busy_timeout": &p.busyTimeout,
		} {
			if err := c.QueryRowContext(ctx, "PRAGMA "+name).Scan(dst); err != nil {
				return nil, fmt.Errorf("PRAGMA %s: %w", name, err)
			}
		}
		out = append(out, p)
	}
	return out, nil
}

func dbPool(reg *core.Registry) (*sql.DB, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return nil, err
	}
	pool := db.PoolOf(database.DB())
	if pool == nil {
		return nil, errors.New("no pool behind the db handle")
	}
	return pool, nil
}

// TestDatabaseLocator checks the data directory, the paths and the db section
// PrepareDatabase produces, and that every pooled connection speed opens from
// the section, replaced ones included, uses the locator's pragmas.
func TestDatabaseLocator(t *testing.T) {
	t.Run("section and paths", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		keyFile := filepath.Join(dataDir, "encryption.key")
		setup, err := PrepareDatabase(dataDir, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		if mode := dbFileMode(t, dataDir); mode != 0o700 {
			t.Errorf("data directory mode = %o, want 700", mode)
		}
		dbFile := filepath.Join(dataDir, "deepflow.db")
		if setup.File() != dbFile {
			t.Errorf("File() = %s, want %s", setup.File(), dbFile)
		}
		if want := filepath.Join(dataDir, "snapshots"); setup.SnapshotDir() != want {
			t.Errorf("SnapshotDir() = %s, want %s", setup.SnapshotDir(), want)
		}
		want := map[string]any{"sqlite": map[string]any{
			"dsn": dbFile + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)" +
				"&_pragma=synchronous(FULL)&_txlock=immediate",
			"exclusive":      true,
			"encryption-key": strings.TrimSpace(string(dbReadFile(t, keyFile))),
		}}
		if got := setup.DBSection(); !reflect.DeepEqual(got, want) {
			t.Errorf("DBSection() = %v, want %v", got, want)
		}
	})

	t.Run("slow-statement threshold", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		setup, err := PrepareDatabase(dataDir, filepath.Join(dataDir, "encryption.key"))
		if err != nil {
			t.Fatal(err)
		}
		setup.SetSlowStatementThreshold(1500 * time.Millisecond)
		section, _ := setup.DBSection()["sqlite"].(map[string]any)
		if got := section["slow-statement-threshold"]; got != "1.5s" {
			t.Errorf("slow-statement-threshold = %v, want 1.5s", got)
		}
	})

	t.Run("existing data directory keeps its mode", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		if err := os.Mkdir(dataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dataDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if _, err := PrepareDatabase(dataDir, filepath.Join(dataDir, "encryption.key")); err != nil {
			t.Fatal(err)
		}
		if mode := dbFileMode(t, dataDir); mode != 0o750 {
			t.Errorf("data directory mode = %o, want 750", mode)
		}
	})

	t.Run("refused paths", func(t *testing.T) {
		root := t.TempDir()
		for name, tc := range map[string]struct{ dataDir, keyFile, named string }{
			"relative data directory": {"dbtest-relative-data", filepath.Join(root, "k1"), "dbtest-relative-data"},
			"relative key file":       {filepath.Join(root, "d2"), "dbtest-relative.key", "dbtest-relative.key"},
			"question mark":           {filepath.Join(root, "d?3"), filepath.Join(root, "k3"), filepath.Join(root, "d?3", "deepflow.db")},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := PrepareDatabase(tc.dataDir, tc.keyFile)
				if err == nil || !strings.Contains(err.Error(), tc.named) {
					t.Errorf("PrepareDatabase error = %v, want one naming %s", err, tc.named)
				}
				for _, p := range []string{tc.dataDir, tc.keyFile} {
					if _, err := os.Stat(p); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("%s was created or cannot be checked: %v", p, err)
					}
				}
			})
		}
	})

	t.Run("pragmas on every pooled connection", func(t *testing.T) {
		for _, tc := range []struct {
			name, replace, synchronous string
		}{
			{"locator", "", "2"},
			{"control with synchronous NORMAL", "synchronous(NORMAL)", "1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				setup, err := PrepareDatabase(dataDir, filepath.Join(dataDir, "encryption.key"))
				if err != nil {
					t.Fatal(err)
				}
				h := newDBHarness(root, setup)
				h.pool = map[string]any{"max-open-conns": 4, "max-idle-conns": 1, "conn-max-lifetime": "200ms"}
				if tc.replace != "" {
					dsn := h.sqliteSection()["dsn"].(string)
					h.sqliteSection()["dsn"] = strings.Replace(dsn, "synchronous(FULL)", tc.replace, 1)
					if h.sqliteSection()["dsn"] == dsn {
						t.Fatalf("locator %s has no synchronous(FULL) to replace", dsn)
					}
				}
				var rounds [][]dbPragmas
				var stats sql.DBStats
				driveErr := h.drive(context.Background(), func(ctx context.Context, reg *core.Registry) error {
					pool, err := dbPool(reg)
					if err != nil {
						return err
					}
					for round := range 2 {
						if round > 0 {
							time.Sleep(600 * time.Millisecond)
						}
						pragmas, err := dbReadPragmas(ctx, pool)
						if err != nil {
							return err
						}
						rounds = append(rounds, pragmas)
					}
					stats = pool.Stats()
					return nil
				})
				if driveErr != nil {
					t.Fatalf("drive: %v", driveErr)
				}
				want := dbPragmas{synchronous: tc.synchronous, journalMode: "wal", foreignKeys: "1", busyTimeout: "5000"}
				for r, round := range rounds {
					for i, got := range round {
						if got != want {
							t.Errorf("round %d connection %d: %+v, want %+v", r+1, i, got, want)
						}
					}
				}
				if stats.MaxLifetimeClosed == 0 {
					t.Errorf("no connection was replaced: %+v", stats)
				}
			})
		}
	})
}

const (
	dbChildModeEnv = "DEEPFLOW_HOST_DBTEST_MODE"
	dbChildHold    = "hold"
	dbChildSecond  = "second"
	dbChildReady   = "ready"
	dbChildInUse   = "matches sqlite.ErrDatabaseInUse"
	dbChildOpened  = 2
)

// dbChildLayout returns the data directory and the key file that the parent
// and its children use under root.
func dbChildLayout(root string) (dataDir, keyFile string) {
	dataDir = filepath.Join(root, "data")
	return dataDir, filepath.Join(dataDir, "encryption.key")
}

// dbChild is the test binary re-executed as one service process in the
// parent's root directory: hold keeps the database open until told to write a
// row, second only opens it.
func dbChild(mode string) int {
	root, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	setup, err := PrepareDatabase(dbChildLayout(root))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	h := newDBHarness(filepath.Join(root, mode), setup)
	if mode == dbChildSecond {
		openErr := h.drive(context.Background(), nil)
		if openErr == nil {
			fmt.Fprintln(os.Stderr, "the second process opened the database")
			return dbChildOpened
		}
		explained := setup.Explain(openErr)
		fmt.Fprintln(os.Stderr, explained)
		if errors.Is(explained, sqlite.ErrDatabaseInUse) {
			fmt.Println(dbChildInUse)
		}
		return 1
	}
	holdErr := h.drive(context.Background(), func(ctx context.Context, reg *core.Registry) error {
		pool, err := dbPool(reg)
		if err != nil {
			return err
		}
		fmt.Println(dbChildReady)
		if _, err = bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
			return fmt.Errorf("waiting for the parent: %w", err)
		}
		if _, err = pool.ExecContext(ctx, "CREATE TABLE dbtest_rows (v TEXT NOT NULL)"); err != nil {
			return err
		}
		_, err = pool.ExecContext(ctx, "INSERT INTO dbtest_rows (v) VALUES ('first')")
		return err
	})
	if holdErr != nil {
		fmt.Fprintln(os.Stderr, holdErr)
		return 1
	}
	return 0
}

// dbChildCommand prepares a child process in mode, working in root, whose
// standard error goes to a file in root/<mode>; the returned function reads
// that file.
func dbChildCommand(ctx context.Context, t *testing.T, root, mode string) (*exec.Cmd, func() string) {
	t.Helper()
	dir := filepath.Join(root, mode)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	stderrPath := filepath.Join(dir, "stderr.txt")
	stderr, err := os.Create(stderrPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stderr.Close() })
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestSecondProcessRefused$")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), dbChildModeEnv+"="+mode)
	cmd.Stderr = stderr
	cmd.WaitDelay = 5 * time.Second
	return cmd, func() string {
		raw, _ := os.ReadFile(stderrPath)
		return string(raw)
	}
}

// dbReadRows returns the values of the test table written by the hold child.
func dbReadRows(ctx context.Context, reg *core.Registry) ([]string, error) {
	pool, err := dbPool(reg)
	if err != nil {
		return nil, err
	}
	result, err := pool.QueryContext(ctx, "SELECT v FROM dbtest_rows")
	if err != nil {
		return nil, err
	}
	defer result.Close()
	var rows []string
	for result.Next() {
		var v string
		if err = result.Scan(&v); err != nil {
			return nil, err
		}
		rows = append(rows, v)
	}
	return rows, result.Err()
}

// TestSecondProcessRefused checks that a second service process on a data
// directory in use is refused with host's explanation while the first keeps
// working, and that Explain leaves other errors alone.
func TestSecondProcessRefused(t *testing.T) {
	if mode := os.Getenv(dbChildModeEnv); mode != "" {
		os.Exit(dbChild(mode))
	}

	t.Run("explain", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		setup, err := PrepareDatabase(dataDir, filepath.Join(dataDir, "encryption.key"))
		if err != nil {
			t.Fatal(err)
		}
		if got := setup.Explain(nil); got != nil {
			t.Errorf("Explain(nil) = %v", got)
		}
		other := errors.New("some other failure")
		if got := setup.Explain(other); !errors.Is(got, other) || got.Error() != other.Error() {
			t.Errorf("Explain(other) = %v, want the error unchanged", got)
		}
		inUse := fmt.Errorf("core: wrapped: %w", sqlite.ErrDatabaseInUse)
		got := setup.Explain(inUse)
		if !errors.Is(got, inUse) || !strings.Contains(got.Error(), "another deepflow service process") ||
			!strings.Contains(got.Error(), dataDir) {
			t.Errorf("Explain(in use) = %v", got)
		}
	})

	t.Run("two processes on one data directory", func(t *testing.T) {
		root := t.TempDir()
		dataDir, keyFile := dbChildLayout(root)
		setup, err := PrepareDatabase(dataDir, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		first, firstStderr := dbChildCommand(ctx, t, root, dbChildHold)
		stdin, err := first.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := first.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = first.Start(); err != nil {
			t.Fatal(err)
		}
		ready := make(chan string, 1)
		go func() {
			line, _ := bufio.NewReader(stdout).ReadString('\n')
			ready <- strings.TrimSpace(line)
		}()
		firstDone := make(chan error, 1)
		go func() { firstDone <- first.Wait() }()
		firstExited := false
		t.Cleanup(func() {
			if !firstExited {
				cancel()
				<-firstDone
			}
		})
		select {
		case line := <-ready:
			if line != dbChildReady {
				t.Fatalf("first process printed %q instead of %q; stderr: %s", line, dbChildReady, firstStderr())
			}
		case <-ctx.Done():
			t.Fatalf("first process not ready: %v; stderr: %s", ctx.Err(), firstStderr())
		}

		second, secondStderr := dbChildCommand(ctx, t, root, dbChildSecond)
		var secondOut bytes.Buffer
		second.Stdout = &secondOut
		runErr := second.Run()
		var exit *exec.ExitError
		if !errors.As(runErr, &exit) || exit.ExitCode() != 1 {
			t.Errorf("second process: %v, want exit status 1; stderr: %s", runErr, secondStderr())
		}
		text := secondStderr()
		t.Logf("second process stderr: %s", text)
		if !strings.Contains(text, "another deepflow service process") || !strings.Contains(text, dataDir) {
			t.Errorf("second process stderr does not explain the refusal with the data directory: %s", text)
		}
		if !strings.Contains(secondOut.String(), dbChildInUse) {
			t.Errorf("second process error does not match sqlite.ErrDatabaseInUse; stdout: %s", secondOut.String())
		}

		if _, err = stdin.Write([]byte("write\n")); err != nil {
			t.Fatal(err)
		}
		select {
		case waitErr := <-firstDone:
			firstExited = true
			if waitErr != nil {
				t.Fatalf("first process: %v; stderr: %s", waitErr, firstStderr())
			}
		case <-ctx.Done():
			t.Fatalf("first process did not exit: %v; stderr: %s", ctx.Err(), firstStderr())
		}

		var rows []string
		readErr := newDBHarness(root, setup).drive(ctx, func(ctx context.Context, reg *core.Registry) error {
			var err error
			rows, err = dbReadRows(ctx, reg)
			return err
		})
		if readErr != nil {
			t.Fatalf("reading the first process's row: %v", readErr)
		}
		if !reflect.DeepEqual(rows, []string{"first"}) {
			t.Errorf("rows = %v, want [first]", rows)
		}
	})
}
