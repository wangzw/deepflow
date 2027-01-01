// Package dispatch holds the rules of design-flow "停下来的办法" for the
// reasons why a project stops dispatching sessions: the platform token, a
// login that expired, a rate limit or a used-up quota, and a sandbox backend
// that cannot be reached. It registers the inputs that start, extend, retry
// and lift a stop, and exports the helpers the outcome rows of other
// decision units call. It is pure: it reads a snapshot and returns writes.
package dispatch
