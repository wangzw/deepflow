// Package store reads and writes the ledger's tables: it implements
// model.Store over the migrations of package migrations. It applies no ledger
// rule and derives nothing; a table's rows are written only through it.
//
// Every function follows these rules unless its comment says otherwise:
//
//   - The tenant comes from ctx and speed's tenant plugin scopes every
//     statement to it; a context without one fails with an error matching
//     tenant.ErrNoTenantInContext. No function crosses tenants. No statement
//     is raw SQL, because the plugin does not scope it.
//   - A read takes tx nil, and then runs in a read-only transaction of its own
//     opened with dbtx.ReadOnly, or the caller's transaction, read-only or
//     write, whose own writes it sees. A write needs the caller's write
//     transaction and fails with an error matching dbtx.ErrNotTransaction
//     without one. The store opens no write transaction and registers no
//     wake-up after commit.
//   - The store reads no clock and generates no identifier besides IDs: every
//     time and identifier comes from the records.
//   - A registrant, a By, an artifact, a change size, a list or a map is one
//     JSON column holding the Go field names of its type, so renaming a field
//     of a stored type needs a migration. A nil or empty list or map and a nil
//     pointer read back nil, a zero optional time reads back as not set; the
//     replaced values of a correction and a decision's options keep nil apart
//     from empty.
//   - No column holds a credential value or repository code: plan versions and
//     pending items hold credential names, plan versions the path of a copy.
//
// The indexes the reads of the ledger may rely on: items by project and kind,
// by parent and by origin; events by item and sequence, by kind and time among
// those not deleted, and the state-changing events not deleted by item;
// dependencies and waits by waiting item and by counterpart, and the live ones
// by their four parts; holds by item, by counterpart and by project among the
// unreleased; submissions by unit; decisions by session run, by item and by
// project; pending items by item, by project and the open ones of the tenant.
// A read that relies on one names it in a test that reads EXPLAIN QUERY PLAN.
package store
