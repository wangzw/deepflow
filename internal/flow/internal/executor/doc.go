// Package executor carries out, after the commit, the actions the flow
// engine records, and brings each outcome back as one of the engine's own
// inputs (design-flow "处理一条输入").
//
// The processing line adds action records through Executor.Record in its
// own transaction and wakes the executor after the commit. One loop then
// passes over every tenant: it turns the due timers into inputs, chooses the
// actions to execute and starts each in its own goroutine. An execution
// marks the record started in one transaction, calls the kind's handler
// outside any transaction, and records the outcome on the record with its
// action-result input in one more; the project's line is woken after that
// commit. The executor never finishes a record: the line does, through
// Executor.Finish or Executor.Update, when it reads the result.
//
// A handler gets the execution key ExecKey derives from the action's key and
// the failures recorded on it after which something had started; a failure
// the handler marks as having started nothing keeps the key. A handler whose
// steps are redone after a failure, such as a script step or a session
// start, works under it; one
// that must keep a key across failures, such as a platform write whose
// result is unknown, uses the action's own key (design-flow "错误与失败语义").
// A failure counts toward the project's retry limit unless the handler marks
// it uncounted; the waits for a place, the backend or a credential, and a
// start whose result is unknown, count nothing.
//
// An execution that resends one whose end is not known (core.Execution.Resend)
// stays a resend for the executions after it until one reaches the downstream
// call: an outcome that ended before it keeps the record's started mark, so
// none is re-checked.
//
// Log records and returned errors carry an error's class and identifiers,
// never its text. The executor runs in one process: the target form's
// leasing of background jobs is not implemented.
package executor
