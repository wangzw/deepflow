package core

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Register returns the plan for route of the input in on s. The cell is
// route's table input and, for the unit, task, report and fault tables, the
// state of route's object on s: UnitState, TaskState, ReportProgress, or the
// step of the target branch's fault in ProjectView.Faults, FaultNone when it
// has none. A cell designated WhereImpossible gives a stall plan with the
// entry's row and a detail naming the input kind and the state; any other
// cell gives its rule's plan. It returns ErrInvalid for a route that fails
// Route.Validate, for a trigger route, which registers nothing, and for a
// plan that fails Plan.Validate, naming the row; ErrNoRule naming the cell
// when the cell has no entry; and the errors of the state functions.
func (r *Rules) Register(s *Snapshot, in Input, route Route) (Plan, error) {
	if err := route.Validate(); err != nil {
		return Plan{}, err
	}
	column, entry, found, err := r.cell(s, route)
	if err != nil {
		return Plan{}, err
	}
	name := string(route.Input)
	if column != "" {
		name += "/" + column
	}
	switch {
	case !found:
		return Plan{}, fmt.Errorf("%w: cell %s", ErrNoRule, name)
	case entry.Where == WhereImpossible:
		return Plan{Row: entry.Row, Verdict: VerdictStall, Stall: &StallNote{
			Detail: fmt.Sprintf("input %s cannot occur at %s", in.Kind, name),
		}}, nil
	}
	p := entry.Rule(s, in, route.Object)
	if err := p.Validate(); err != nil {
		return Plan{}, invalid("plan of row %s: %v", entry.Row, err)
	}
	return p, nil
}

// cell returns the column route's table reads from the state of route's
// object, empty for a table without columns, and the entry of the cell.
func (r *Rules) cell(s *Snapshot, route Route) (string, RuleEntry, bool, error) {
	id := route.Object.ID
	switch route.Table {
	case TableUnits:
		state, err := s.UnitState(ids.ItemID(id))
		if err != nil {
			return "", RuleEntry{}, false, err
		}
		e, ok := r.Units.Lookup(route.Input, state)
		return string(state), e, ok, nil
	case TableTasks:
		state, err := s.TaskState(ids.ItemID(id))
		if err != nil {
			return "", RuleEntry{}, false, err
		}
		e, ok := r.Tasks.Lookup(route.Input, state)
		return string(state), e, ok, nil
	case TableReports:
		progress, err := s.ReportProgress(ids.ReportID(id))
		if err != nil {
			return "", RuleEntry{}, false, err
		}
		e, ok := r.Reports.Lookup(route.Input, progress)
		return string(progress), e, ok, nil
	case TableFaults:
		step := FaultNone
		if f, ok := s.ProjectView.Faults[id]; ok {
			step = f.Step
		}
		e, ok := r.Faults.Lookup(route.Input, step)
		return string(step), e, ok, nil
	case TableDispatcher:
		e, ok := r.Dispatcher.Lookup(route.Input)
		return "", e, ok, nil
	case TableOther:
		e, ok := r.Other.Lookup(route.Input)
		return "", e, ok, nil
	}
	return "", RuleEntry{}, false, invalid("trigger route about %s %q registers nothing", route.Object.Kind, id)
}

// NextStep returns the next step of object on s (design-flow "单元的下一步",
// "任务的判定表"). For the project it is the step of the dispatcher queue's
// rule, returned whole; see projectNext. For a unit or a task it is the step
// Proposed returns; when that step has an advancing action, the precondition
// is asked about it and NextStep returns what Next.Applied returns for the
// answer. It returns false for an object of another kind, for the project
// when no rule is registered and when no row holds; ErrInvalid for a step
// that fails Next.Validate, naming the row, and for a step with an action
// when no precondition is registered; and the errors of the state functions.
func (r *Rules) NextStep(s *Snapshot, object ObjectRef) (Next, bool, error) {
	if object.Kind == ObjectProject {
		return r.projectNext(s, object)
	}
	n, found, err := r.Proposed(s, object)
	if err != nil || !found || n.Action == nil {
		return n, found, err
	}
	if r.precondition == nil {
		return Next{}, false, invalid("no precondition for action %s of row %s", n.Action.Kind, n.Row)
	}
	return n.Applied(r.precondition(s, n.Action.Object, n.Action.Kind)), true, nil
}

// Proposed returns the step of the first row of object's state, in position
// order, whose rule holds, whole: the precondition is not asked about its
// action. It returns false for an object of another kind and when no row
// holds; for the project it returns what NextStep returns, the dispatcher
// queue's step, which asks the precondition itself; ErrInvalid for a step
// that fails Next.Validate, naming the row; and the errors of the state
// functions.
func (r *Rules) Proposed(s *Snapshot, object ObjectRef) (Next, bool, error) {
	var rows []NextRowEntry
	switch object.Kind {
	case ObjectUnit:
		state, err := s.UnitState(ids.ItemID(object.ID))
		if err != nil {
			return Next{}, false, err
		}
		rows = r.UnitNext.Rows(state)
	case ObjectTask:
		state, err := s.TaskState(ids.ItemID(object.ID))
		if err != nil {
			return Next{}, false, err
		}
		rows = r.TaskNext.Rows(state)
	case ObjectProject:
		return r.projectNext(s, object)
	default:
		return Next{}, false, nil
	}
	for _, row := range rows {
		n, holds := row.Rule(s, object)
		if !holds {
			continue
		}
		if err := n.Validate(); err != nil {
			return Next{}, false, invalid("next step of row %s: %v", row.Row, err)
		}
		return n, true, nil
	}
	return Next{}, false, nil
}

// projectNext returns the step of the dispatcher queue's rule (design-flow
// "任务的判定表", the paragraph on the dispatcher queue). The rule's allowed
// asks the precondition about the project object and answers false when none
// is registered. The step is returned whole, since its rule keeps its
// validation writes whether or not the action is allowed; an action the
// precondition refuses, or one with no precondition registered, is a defect
// of the rule.
func (r *Rules) projectNext(s *Snapshot, object ObjectRef) (Next, bool, error) {
	if r.dispatcherNext == nil {
		return Next{}, false, nil
	}
	allowed := func(k ActionKind) bool { return r.precondition != nil && r.precondition(s, object, k) }
	n, holds := r.dispatcherNext(s, allowed)
	if !holds {
		return Next{}, false, nil
	}
	if err := n.Validate(); err != nil {
		return Next{}, false, invalid("next step of row %s: %v", n.Row, err)
	}
	if n.Action == nil {
		return n, true, nil
	}
	switch {
	case r.precondition == nil:
		return Next{}, false, invalid("no precondition for action %s of row %s", n.Action.Kind, n.Row)
	case !r.precondition(s, n.Action.Object, n.Action.Kind):
		return Next{}, false, invalid("precondition refuses action %s of row %s", n.Action.Kind, n.Row)
	}
	return n, true, nil
}
