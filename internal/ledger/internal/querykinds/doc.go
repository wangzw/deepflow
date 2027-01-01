// Package querykinds holds the ledger's query kinds: one kind per family of
// records, each reading only through ledger.Reader for intake's query tools.
//
// A kind runs in the caller's transaction, passed on to the Reader unchanged,
// and takes the tenant from ctx. A kind writes nothing and reads no table.
package querykinds
