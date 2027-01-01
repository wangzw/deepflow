// Package port holds the narrow ports through which stats reads the lower
// modules external, ledger, agent and telemetry (design-stats "依赖"). The
// adapters in internal/stats/assembly implement them and own every mapping
// from a lower module's records to the facts of internal/stats/tally.
//
// The context carries the tenant, and no method takes a tenant parameter. A
// method takes the caller's read transaction tx, or nil, in which case the
// lower module opens its own read-only one. Every method only reads. The
// values are tally facts; nothing carries a credential, a command text or
// transcript content.
//
// The package imports only internal/base, internal/stats/tally, gorm and the
// standard library, so stats code and test against it before the lower
// modules exist.
package port
