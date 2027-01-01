// Package modelcheck explores every state the flow engine can reach from a
// given snapshot and checks the properties of design-flow "算法保持的性质和验证"
// on each of them. It is test support and does no I/O.
//
// One input is one atomic transition of the model: the engine handles an
// input in one write transaction that commits the ledger registration, the
// engine's own records, the recorded actions and the read position together
// (design-flow "处理一条输入" and "并发与事务边界"), so no state between them is
// observable.
package modelcheck
