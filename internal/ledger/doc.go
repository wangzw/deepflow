// Package ledger is the ledger: it records items and their events, dependencies, waits, decisions and pending matters, and derives their current state.
//
// The package holds the contract that the other modules and the ledger's own
// subpackages code against. Every method takes the tenant from its context; a
// context without one fails with an error wrapping speed's
// tenant.ErrNoTenantInContext.
//
// A write takes the caller's write transaction; nil, or a handle that is not
// inside a transaction, fails with an error wrapping dbtx.ErrNotTransaction. A
// write applies completely or writes nothing. A query takes nil, and then reads
// in a read-only transaction of its own, or the caller's transaction, read-only
// or write, whose own writes it sees. Queries never write.
//
// Errors fall into two classes. After a recoverable error (IsRecoverable) the
// call wrote nothing and the caller's transaction stays usable; after any other
// error the caller must not commit.
//
// Records hold what was registered. Current status, the value of a dependency
// or wait and the validity of plan versions, submissions and approvals are
// derived when read and never stored; views add them to the records.
package ledger

// ModuleName is the name of the module in configuration, tables and logs.
const ModuleName = "ledger"
