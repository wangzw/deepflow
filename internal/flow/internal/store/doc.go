// Package store reads and writes flow's own tables (design-flow "核心数据结构")
// for the processing line, the action executor and flow's public interface.
//
// Every function follows these rules unless its comment says otherwise:
//
//   - The tenant comes from ctx and speed's tenant plugin scopes every
//     statement to it; a context without one fails with an error matching
//     tenant.ErrNoTenantInContext. No function crosses tenants.
//   - A read takes tx, the caller's transaction, read-only or write, or nil
//     for a read-only transaction it opens with dbtx.ReadOnly.
//   - A write takes the ctx and tx that the store's Transact handed to the
//     caller's function, or values derived from them, and returns
//     ErrOutsideTransact for any other ctx, or a tx that is not that
//     Transact's transaction, before a statement runs. A write never opens,
//     commits or rolls back a transaction.
//   - The store reads no clock, calls nothing outside the database and keeps
//     no cache; every time is the caller's and is stored as given.
//   - A kind, step, state or reason is the text of flow's type, which the
//     store checks only for being present; the reader parses it.
//   - A json.RawMessage field is opaque: nil is stored as NULL and reads back
//     nil, anything else must be valid JSON. A list reads back nil when it was
//     nil or empty.
//   - No field holds a credential value or repository code: grants, the
//     policy, unit records and hold marks hold credential names, and commits,
//     branches and paths are references.
package store
