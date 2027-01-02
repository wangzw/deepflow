package flow

import "github.com/wangzw/deepflow/internal/base/changeseq"

// Queries is everything the upper modules read from flow that is not a
// stream of control records or replies (design-flow "给 `intake`、
// `dashboard` 和 `reconcile` 的查询"): the state queries and the queries over
// the records.
type Queries interface {
	StateQueries
	RecordQueries
}

// Service is the whole public contract of flow. The implementation raises
// the change sequence after every commit that changes anything the contract
// reads: controls, results, replies, stall records, queues and states. A
// reader reads the sequence before it reads the data, so that a change
// committed in between makes its next WaitChange return.
type Service interface {
	changeseq.Waiter
	Controls
	StalledRuns
	Queries
}
