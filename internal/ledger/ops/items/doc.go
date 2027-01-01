// Package items holds the ledger's write rules for items and events: the
// checks and writes of CreateItems, RecordEvent, ReportWorkItem and UpdateItem
// as pure model.Mutation values, and the Writer that runs them on a
// model.Runner. Derived state and the cycle check come in through the
// Derivation and Cycles ports; the package imports no other write-rule
// package.
package items
