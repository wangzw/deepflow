// Package planprep does the file and ledger reads that plans taking effect
// need (design-flow "计划的生效"): the copies of the plan and interface list
// files a result mentions, made before the line's transaction, the
// constraint checks answered inside it before registration, and the check
// of a copy's digest before a version reaches a session.
package planprep
