// Package pipeline is the ledger's write pipeline and change log: it runs one
// write of the ledger inside the caller's write transaction, appends the
// write's changes to the change log stream StreamName and reads them back. The
// tenant and transaction conventions of package ledger apply to it.
package pipeline
