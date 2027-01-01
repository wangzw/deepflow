// Package stats computes usage at each level from the ledger and the run records.
// It reads lower modules and keeps no table of its own; the tenant is taken
// from the context of each call.
package stats
