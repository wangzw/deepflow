// Package executor runs the actions train's pure core decides: it records each
// action in the transaction of the decision that emits it, executes it after
// that transaction has committed and hands its result back to the processing
// line as the core's input. It is the only writer of train's action records.
package executor
