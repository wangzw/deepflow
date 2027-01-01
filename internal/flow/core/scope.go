package core

import "github.com/wangzw/deepflow/internal/base/ids"

// Scope is what the engine decides again after registering an input, and so
// what the snapshot of the next-step stage holds (design-flow "处理一条输入"):
// with Whole, every open item, every report and the dispatcher queue of the
// project; otherwise the listed units, tasks, reports and target branches,
// and the dispatcher queue with Dispatcher.
type Scope struct {
	Whole      bool
	Units      []ids.ItemID
	Tasks      []ids.ItemID
	Reports    []ids.ReportID
	Dispatcher bool
	Branches   []string
}

// Registration is what the registration stage did with one input, from
// which the engine computes the scope to decide again (design-flow
// "处理一条输入").
type Registration struct {
	Input Input
	// Routes are the input's routes in the order they were registered, and
	// Plans the plans their rules returned, in the same order; a trigger
	// route has no plan.
	Routes []Route
	Plans  []Plan
	// Flow are the flow writes applied, in order, bound writes resolved.
	Flow []FlowWrite
	// Actions are the actions the plans recorded and those the line
	// finished.
	Actions []ActionRef
	// Changed are the items the ledger writes changed, bound ledger writes
	// included, each once.
	Changed []ids.ItemID
}
