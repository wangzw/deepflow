// Package querykinds provides reconcile's query kinds for intake's query
// tools, one kind for each family of reconcile's stored records. Every kind
// reads in the caller's read-only transaction, sees only the tenant in ctx and
// writes nothing.
package querykinds
