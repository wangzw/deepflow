// Package review holds the decision rules that carry a unit from review to
// approval or to its end: the review's conclusion, the re-review's, the
// architect's conclusion on review issues and resumption at a time (design-flow
// "单元从开工到批准", "不改代码的单元" and "到点恢复"). It is pure: every rule
// reads the snapshot and returns what to write.
package review
