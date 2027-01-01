// Package querykinds holds agent's query kinds: one kind per family of
// records, each reading its own tables for intake's query tools.
//
// A kind runs in the caller's read-only transaction and takes the tenant from
// ctx, where speed's tenant plugin scopes every statement to it. A kind
// writes nothing; only the store writes agent's tables.
package querykinds
