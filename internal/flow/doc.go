// Package flow holds the public contract of the flow engine for the upper
// modules intake, dashboard and reconcile, and ModuleName. It imports none of
// flow's subpackages; the engine itself lives in them.
//
// Every method of the contract takes the tenant from its context; without one
// it returns speed's tenant.ErrNoTenantInContext unchanged. No type of the
// contract carries a tenant.
package flow

// ModuleName is the name of the module in configuration, tables and logs.
const ModuleName = "flow"
