// Package tablecheck reads the decision tables of design-flow into typed
// views and checks the document against itself: every cell of a decision
// table has its handling in exactly one row of the table the design gives it
// (design-flow "算法保持的性质和验证", property 1). It is test support: it
// takes the document as bytes and does no I/O.
package tablecheck
