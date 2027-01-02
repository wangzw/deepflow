// Package queries implements flow.Queries (design-flow "给 `intake`、
// `dashboard` 和 `reconcile` 的查询"): the record queries and the state
// queries over flow's own tables, while the state of items, the queues and
// what sessions wait for come from a State that another package implements.
//
// Every method takes the tenant from its context and returns speed's
// tenant.ErrNoTenantInContext itself when there is none. A query runs in the
// caller's transaction, a write one included, or in one read-only transaction
// of its own when that is nil, and fails as a whole. No error a method
// returns carries the text of an error of the store, the database or a module
// below: it names what failed and the class of the cause.
package queries
