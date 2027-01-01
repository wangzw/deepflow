package host

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"
)

const (
	databaseFileName = "deepflow.db"
	snapshotDirName  = "snapshots"
	// The driver applies pragmas only from _pragma=name(value); spellings such as _journal_mode=WAL are ignored silently.
	locatorOptions = "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)" +
		"&_pragma=synchronous(FULL)&_txlock=immediate"
)

// DatabaseSetup is what speed's db.sqlite module needs to open the service's
// database in a data directory: the database file, its locator and the
// encryption key. It is not safe to log: DBSection carries the key.
type DatabaseSetup struct {
	dataDir string
	file    string
	locator string
	key     string
	guard   migrationGuard
	// slow is the slow-statement threshold, used when slowSet.
	slow    time.Duration
	slowSet bool
}

// PrepareDatabase prepares the database <dataDir>/deepflow.db and its
// encryption key, read from keyFile. Both paths must be absolute, and the
// database path must not contain '?'. A missing dataDir is created with mode
// 0700.
//
// The key is the content of keyFile with leading and trailing whitespace
// removed; it must be at least 14 bytes of valid UTF-8 without control
// characters. When keyFile is missing and the database file is missing or
// empty, a key of 64 lowercase hexadecimal characters is written to keyFile
// with mode 0600, its missing parent directories created with mode 0700; when
// several callers create it at once, they all get the key of the first. A
// missing keyFile next to a database file with content is an error.
//
// An error names the path and the rule it breaks. An existing keyFile is never
// modified. Safe for concurrent use.
func PrepareDatabase(dataDir, keyFile string) (*DatabaseSetup, error) {
	if !filepath.IsAbs(dataDir) {
		return nil, fmt.Errorf("host: data directory %q is not an absolute path", dataDir)
	}
	if !filepath.IsAbs(keyFile) {
		return nil, fmt.Errorf("host: encryption key file %q is not an absolute path", keyFile)
	}
	dataDir = filepath.Clean(dataDir)
	file := filepath.Join(dataDir, databaseFileName)
	// The driver cuts the file name at the first '?'.
	if strings.Contains(file, "?") {
		return nil, fmt.Errorf("host: database path %s contains '?', which a SQLite locator cannot carry", file)
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("host: creating data directory %s: %w", dataDir, err)
	}
	key, err := encryptionKey(filepath.Clean(keyFile), file)
	if err != nil {
		return nil, err
	}
	return &DatabaseSetup{dataDir: dataDir, file: file, locator: file + locatorOptions, key: key}, nil
}

// File returns the path of the database file, <dataDir>/deepflow.db.
func (s *DatabaseSetup) File() string { return s.file }

// SnapshotDir returns the directory of the database snapshots,
// <dataDir>/snapshots. PrepareDatabase does not create it.
func (s *DatabaseSetup) SnapshotDir() string { return filepath.Join(s.dataDir, snapshotDirName) }

// SetSlowStatementThreshold sets the duration over which speed's db.sqlite
// logs a statement as slow; 0 logs none. Without a call DBSection leaves the
// key out and speed's default applies. Not safe for use with DBSection at
// the same time.
func (s *DatabaseSetup) SetSlowStatementThreshold(d time.Duration) {
	s.slow, s.slowSet = d, true
}

// DBSection returns a new copy of the value of the top-level db key of speed's
// configuration document: the db.sqlite locator of File with WAL, durable
// commits, foreign keys and a busy timeout on every connection, the exclusive
// lock on the database file, the encryption key and, once set, the
// slow-statement threshold. Pool keys are left to
// speed's defaults.
func (s *DatabaseSetup) DBSection() map[string]any {
	sqliteSection := map[string]any{
		"dsn":            s.locator,
		"exclusive":      true,
		"encryption-key": s.key,
	}
	if s.slowSet {
		sqliteSection["slow-statement-threshold"] = s.slow.String()
	}
	return map[string]any{"sqlite": sqliteSection}
}

// Explain returns err with the reason host knows for it, wrapping err. For an
// error matching sqlite.ErrDatabaseInUse, the result says another deepflow
// service process uses the data directory. For an error matching
// db.ErrMigrationFailed after the step of Resources returned nil, it says the
// migrations applied before the failed one stay applied and names the
// pre-upgrade snapshot, or says none exists on a first start. Any other error,
// an error the step itself returned, and nil are returned unchanged.
func (s *DatabaseSetup) Explain(err error) error {
	switch {
	case errors.Is(err, sqlite.ErrDatabaseInUse):
		return fmt.Errorf("host: another deepflow service process is using the data directory %s: %w", s.dataDir, err)
	case errors.Is(err, db.ErrMigrationFailed):
		return s.guard.explain(err)
	}
	return err
}
