// Package service implements flow's public contract for the upper modules
// (design-flow "给 `intake` 的控制", "给 `intake`、`dashboard` 和 `reconcile`
// 的查询", "提出停住的运行"): the controls and the streams of control records
// and replies, the stalled runs, and the wait for changes.
//
// Every method takes the tenant from its context and returns speed's
// tenant.ErrNoTenantInContext itself when there is none. A read runs in the
// caller's transaction, or in a read-only one of its own when that is nil.
// No error a method returns and no refusal reason carries the text of an
// error of a module below.
package service
