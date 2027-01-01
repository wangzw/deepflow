// Package store reads and writes train's tables: projects with their params,
// conditions and counters, target branches, boarding entries, segments,
// reports, action records, events, unavailable periods and base check
// results. It is the only code that touches these tables.
//
// Every function follows these rules unless its comment says otherwise:
//
//   - The tenant comes from ctx and speed's tenant plugin scopes every
//     statement to it; a context without one fails with an error matching
//     tenant.ErrNoTenantInContext. No function crosses tenants.
//   - A read takes tx as dbtx.ReadOnly does: the caller's transaction,
//     read-only or write, or nil for a read-only transaction the store opens.
//   - A write takes the ctx and tx that Store.Transact handed to the caller's
//     function and refuses any other ctx with ErrOutsideTransact before a
//     statement runs; it never opens, commits or rolls back a transaction.
//   - The store reads no clock and keeps no cache: every time is passed in
//     and stored as given.
//   - Kind, state, reason and class fields hold the strings of train's
//     contract types; the store checks only that a required one is not
//     empty. A list or raw JSON field reads back nil when it was written nil
//     or empty.
//   - No field holds a credential value or repository code: credentials are
//     names, and commits, branches and paths are references.
//   - Errors are ErrInvalid, naming the field, ErrNotFound, ErrConflict where
//     a function names it, and ErrOutsideTransact; any other error is the
//     database's, wrapped so that errors.Is still matches it.
package store
