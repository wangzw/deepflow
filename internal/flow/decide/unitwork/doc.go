// Package unitwork holds the decisions of design-flow "单元从开工到批准" and
// "工作分支的起点": which units may start and in what order, where a unit's
// work branch starts, and what an engineer still owes an answer. It is pure:
// it reads a core.Snapshot and nothing else.
package unitwork
