// Package command launches, tracks and saves the output of commands that run in sandboxes.
//
// A caller starts a command and gets its id at once; the command keeps running whatever happens to
// the service, its output is read out continuously into exec's output store, and callers query it
// and read the saved output from any offset.
//
// The tenant comes from the context of every call. A context without one fails with speed's
// tenant.ErrNoTenantInContext.
//
// The package reads and writes the command records through the Records port. Every Records method is
// one transaction of its own, and no transaction spans a call to the sandbox module or to the
// credential module.
package command
