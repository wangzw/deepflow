// Package sqliteconn holds the connection settings every SQLite database of
// the service is opened with, so that the service and the tests that stand in
// for it share one spelling.
package sqliteconn

// Options is the query string appended to a SQLite file name to form the
// locator. The driver applies pragmas only from _pragma=name(value); spellings
// such as _journal_mode=WAL are ignored silently.
//
//   - busy_timeout(5000): a writer waits up to 5000 ms for the lock instead of
//     failing at once.
//   - journal_mode(WAL): readers do not block the writer.
//   - foreign_keys(1): foreign keys are enforced.
//   - synchronous(FULL): a committed transaction survives a power failure.
//   - _txlock=immediate: a transaction takes the write lock when it begins, so
//     it cannot fail later while upgrading from a read lock.
const Options = "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)" +
	"&_pragma=synchronous(FULL)&_txlock=immediate"
