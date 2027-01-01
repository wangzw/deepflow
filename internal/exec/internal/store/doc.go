// Package store reads and writes exec's tables: sandbox records with every id
// the sandbox module gave them, command records, and credential fetch records.
//
// Every function follows these rules unless its comment says otherwise:
//
//   - The tenant comes from ctx and speed's tenant plugin scopes every
//     statement to it; a context without one fails with an error matching
//     tenant.ErrNoTenantInContext. No function crosses tenants.
//   - tx is a transaction exec opened itself. The package opens no
//     transaction, calls no sandbox or credential function and reads no clock;
//     every time comes from the caller.
//   - The mutual exclusion of a check and the write it guards, such as
//     BeginSuspend against InsertCommand and the dedicated-sandbox check of
//     CreateSandbox, relies on SQLite's single writer: speed begins each write
//     transaction with BEGIN IMMEDIATE, so no other writer runs between them.
//   - Not-found and conflict errors are exec's sentinels. A conditional change
//     that finds the record in another state returns a *StateError.
package store
