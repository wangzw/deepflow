// Package reads answers the queries of ledger.Reader other than the change
// reads and the wait for change. Each query runs in one transaction, selects
// records through model.Lookup, loads what the derivation needs through a
// Loader and writes nothing.
package reads
