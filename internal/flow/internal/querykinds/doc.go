// Package querykinds holds flow's query kinds: one kind per family of flow's
// records, each reading flow's own tables for intake's query tools.
//
// A kind only reads; only the store writes flow's tables. It runs in the
// caller's read-only transaction and takes the tenant from ctx, where speed's
// tenant plugin scopes every statement to it and refuses one whose ctx carries
// no tenant with tenant.ErrNoTenantInContext. A record never carries the
// tenant column, and a JSON column comes out as its decoded value.
package querykinds
