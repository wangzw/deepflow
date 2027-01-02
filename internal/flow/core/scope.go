package core

import "github.com/wangzw/deepflow/internal/base/ids"

// Scope is what the engine decides again after registering an input, and so
// what the snapshot of the next-step stage holds (design-flow "处理一条输入"):
// with Whole, every open item, every report and the dispatcher queue of the
// project, and every ended task with a question or the user's words not yet
// delivered to its architect; otherwise the listed units, tasks, reports and
// target branches, and the dispatcher queue with Dispatcher. Sessions, Runs
// and Actions are the records the registration stage reads about the input
// (Names); they are empty in a scope the engine decides again. Sessions are
// read, not decided again: the snapshot holds each listed session that has a
// run, such as the session an action result is routed to, even when its
// owner is not held.
type Scope struct {
	Whole      bool
	Units      []ids.ItemID
	Tasks      []ids.ItemID
	Reports    []ids.ReportID
	Dispatcher bool
	Branches   []string
	Sessions   []ids.SessionID
	Runs       []ids.RunID
	Actions    []ids.IdempotencyKey
}

// Registration is what the registration stage did with one input, from
// which the engine computes the scope to decide again (design-flow
// "处理一条输入").
type Registration struct {
	Input Input
	// Routes are the input's routes in the order they were registered, and
	// Plans the plans their rules returned, one per route at the route's
	// index: the zero Plan for a trigger route, which has no rule.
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

// Validate returns ErrInvalid, naming the field, when Input fails
// Input.Validate; when a route fails Route.Validate; when Plans and Routes
// differ in length; when the plan of a trigger route is not the zero Plan;
// or when the plan of another route fails Plan.Validate.
func (r Registration) Validate() error {
	if err := r.Input.Validate(); err != nil {
		return err
	}
	if len(r.Plans) != len(r.Routes) {
		return invalid("%d plans for %d routes", len(r.Plans), len(r.Routes))
	}
	for i, route := range r.Routes {
		if err := route.Validate(); err != nil {
			return invalid("route %d: %v", i, err)
		}
		p := r.Plans[i]
		if route.Table == TableTrigger {
			if !p.zero() {
				return invalid("plan %d of row %q at a trigger route", i, p.Row)
			}
			continue
		}
		if err := p.Validate(); err != nil {
			return invalid("plan %d: %v", i, err)
		}
	}
	return nil
}
