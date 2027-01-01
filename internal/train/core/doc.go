// Package core is the pure core of the merge train: from the state of one target branch and one input it
// decides the next state, the events to append and the actions to execute after commit. It performs no I/O,
// reads no clock, uses no randomness and starts no goroutines, so equal arguments give equal decisions.
package core
