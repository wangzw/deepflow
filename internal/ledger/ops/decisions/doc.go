// Package decisions holds the ledger's write rules for decisions, pending
// items, corrections and the deletion of events, each a model.Mutation, and
// the Writer that runs them through a model.Runner. It keeps no state between
// calls; the ledger's root package does not import it.
package decisions
