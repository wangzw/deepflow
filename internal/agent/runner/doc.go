// Package runner implements agent's session operations. It follows each run
// on a processing line of its own and calls exec only outside store
// transactions.
package runner
