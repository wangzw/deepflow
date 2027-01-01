// Package assembly holds intake's speed module descriptor (module.go and
// instance.go) and its adapters to the lower modules (files adapter_*), each
// of which implements one of intake's exported ports over a lower module's
// interfaces.
//
// Every adapter takes the tenant from its context, holds nothing but its lower
// interfaces and is safe for concurrent use. An error of a lower module that
// an adapter does not map to one of intake's errors is returned with a fixed
// text naming the module and the operation; the cause is reachable with
// errors.Is and errors.As but not part of the text.
package assembly
