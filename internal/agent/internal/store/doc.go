// Package store reads and writes agent's tables: sessions, runs, the per-model
// token counts of a run, messages written to runs, questions and change
// records. It is the only writer of these tables; the query kinds of agent
// read them through the row types.
//
// The row types are SessionRow, RunRow, RunModelUsageRow, InputMessageRow,
// QuestionRow and RunChangeRow.
//
// Every method follows these rules unless its comment says otherwise:
//
//   - The tenant comes from ctx and speed's tenant plugin scopes every
//     statement to it; a context without one fails with an error matching
//     tenant.ErrNoTenantInContext. Only Identify and IdentifyToken run without
//     a tenant in ctx, with one read under tenant.CrossTenant.
//   - A write method opens its own transaction with db.Transact. A write
//     transaction calls no exec function and touches no file.
//   - A read goes through dbtx.ReadOnly: in the caller's transaction when one
//     is given, in a read-only transaction of its own otherwise.
//   - A time column holds UTC text, which the selections by time window compare
//     as text; writers store times in UTC.
//   - No column holds a credential value, command output or a run token in
//     clear.
package store
