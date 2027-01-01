// Package port holds flow's narrow ports to the lower modules ledger, agent,
// telemetry, train, exec and external: the vocabulary flow reads and writes
// and the interfaces its assembly adapters implement (design-flow "依赖").
//
// The vocabulary is flow's own. The package imports only the standard
// library, internal/base and gorm, and never the root flow package, the
// flow core or a lower module, so flow units code and test against it before
// the lower modules exist; the adapters in the flow assembly convert between
// these values and the providers' values (decisions 1302 and 1433).
//
// The context carries the tenant, and no method takes a tenant parameter. A
// method that takes a tx follows the transaction convention of
// internal/base: the caller's transaction, or nil for a read-only one the
// adapter opens. A method without tx is called outside flow's transaction.
//
// Every enumeration is a string type with Valid, String, Values and a Parse
// function; the zero value is invalid. The package does no I/O, starts no
// goroutine and reads no clock.
package port
