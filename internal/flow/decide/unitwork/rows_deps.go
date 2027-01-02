package unitwork

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	textMet   = "依赖或等待变为满足"
	textUnmet = "依赖或等待不再满足"
)

func registerDependencies(r *core.Rules) error {
	met := row(headingGeneral, textMet)
	if err := addCells(r, inMetInput, core.WhereGeneral, met, dependencyMet, statesUnended...); err != nil {
		return err
	}
	unmet := row(headingGeneral, textUnmet)
	return addCells(r, inUnmetInput, core.WhereGeneral, unmet, noWrites(unmet), statesUnended...)
}

// LinkToTaskIssue returns the action that links the issue of a unit that
// belongs to a theme to the issue of its task, false when the unit is not in
// a theme, its task has no open issue, or issue has no reference the action's
// key can carry. Its key comes from the unit and the issue, so a repeated
// request keeps one record.
func LinkToTaskIssue(s *core.Snapshot, unit ids.ItemID, issue port.IssueRef) (core.Action, bool) {
	u := s.Units[unit]
	if u == nil || !u.Ledger.Theme || issue.Ref == "" {
		return core.Action{}, false
	}
	if t := s.Tasks[u.Ledger.Task]; t == nil || t.Ledger.Issue == nil || t.Ledger.Status.Ended() {
		return core.Action{}, false
	}
	a := core.Action{
		Kind: core.ActionLinkUnitIssue, Project: s.Project, Object: unitRef(unit),
		Key: ids.IdempotencyKey("link-unit-issue/" + string(unit) + "/" + issue.Ref), For: issue.Ref,
	}
	if a.Validate() != nil {
		return core.Action{}, false
	}
	return a, true
}

// dependencyMet registers a dependency or wait that became met: what it
// asks of the architect, the holds it releases and the start an implementing
// unit moves to. A plan-limiting dependency on another project asks for no
// cross-project change of its own: the plan the architect writes once all of
// them are met covers it.
func dependencyMet(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	plan := applied(row(headingGeneral, textMet))
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	li, isLedger := in.Payload.(core.LedgerInput)
	if !isLedger || li.Change.Detail.Constraint == nil || u == nil {
		return plan
	}
	c := *li.Change.Detail.Constraint
	state, err := s.UnitState(unit)
	if err != nil {
		return plan
	}
	isWait := c.Kind == port.ConstraintKindWait
	blocks := c.Blocks
	if isWait {
		blocks = port.BlocksStart
	}
	if dv, ok := findConstraint(u, c); ok && blocks != port.BlocksPlan && dv.CounterpartProject != u.Ledger.Project &&
		!stepPassed(u, state, blocks) && !queuedFor(s, u, flow.OriginCrossProjectChange, &c) {
		plan.Flow = append(plan.Flow, queueEntry(s, u, flow.OriginCrossProjectChange, &c))
	}
	if !isWait && blocks == port.BlocksPlan && allMet(u.Ledger.Dependencies, port.BlocksPlan) {
		if origin, ok := planOrigin(u, state); ok && !queuedFor(s, u, origin, nil) {
			plan.Flow = append(plan.Flow, queueEntry(s, u, origin, nil))
		}
	}
	if isWait && !slices.ContainsFunc(u.Ledger.Waits, notMet) {
		for _, h := range u.Ledger.Holds {
			if keptForWaits(h) {
				plan.Ledger = append(plan.Ledger, port.ReleaseHold{Hold: h.ID, By: engineBy("the waits of the unit have passed")})
			}
		}
	}
	if state == flow.UnitImplementing && (isWait || blocks == port.BlocksPlan || blocks == port.BlocksStart) {
		if item, ok := RetakeStart(s, unit); ok {
			plan.Flow = append(plan.Flow, item)
		}
	}
	return plan
}

func notMet(d port.DependencyValue) bool { return d.Value != port.ConstraintValueMet }

func findConstraint(u *core.UnitView, c port.Dependency) (port.DependencyValue, bool) {
	list := u.Ledger.Dependencies
	if c.Kind == port.ConstraintKindWait {
		list = u.Ledger.Waits
	}
	i := slices.IndexFunc(list, func(d port.DependencyValue) bool { return d.Dependency == c })
	if i < 0 {
		return port.DependencyValue{}, false
	}
	return list[i], true
}

// stepPassed reports whether the step a constraint limits is behind the unit:
// handing back the plan, registering the start, or landing.
func stepPassed(u *core.UnitView, state flow.UnitState, blocks port.Blocks) bool {
	switch blocks {
	case port.BlocksPlan:
		return state != flow.UnitAwaitingPlan
	case port.BlocksStart:
		return u.Ledger.Status == port.StatusStarted || u.Ledger.Status.Ended()
	}
	return u.Ledger.Status.Ended()
}

func allMet(deps []port.DependencyValue, blocks port.Blocks) bool {
	n := 0
	for _, d := range deps {
		if d.Dependency.Blocks != blocks {
			continue
		}
		if notMet(d) {
			return false
		}
		n++
	}
	return n > 0
}

// planOrigin says which plan the architect is asked for once the unit's
// plan-limiting dependencies are met: the first plan of a unit awaiting one,
// or the new plan a halt waits for.
func planOrigin(u *core.UnitView, state flow.UnitState) (flow.QueueOrigin, bool) {
	if state == flow.UnitAwaitingPlan {
		return flow.OriginWritePlan, true
	}
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt != nil || h.Reason != string(flow.HoldHalted) {
			continue
		}
		if a, ok := core.ParseHaltAwaiting(h.Awaiting.Change); ok && !a.Waits {
			return flow.OriginNewPlanAfterHalt, true
		}
	}
	return "", false
}

// keptForWaits reports whether h is an unreleased halt kept until the waits
// of its unit have passed.
func keptForWaits(h port.Hold) bool {
	if h.ReleasedAt != nil || h.Reason != string(flow.HoldHalted) {
		return false
	}
	a, ok := core.ParseHaltAwaiting(h.Awaiting.Change)
	return ok && a.Waits
}

func queuedFor(s *core.Snapshot, u *core.UnitView, origin flow.QueueOrigin, dep *port.Dependency) bool {
	t := s.Tasks[u.Ledger.Task]
	if t == nil {
		return false
	}
	return slices.ContainsFunc(t.Queue, func(e core.QueueEntry) bool {
		return e.Origin == origin && slices.Contains(e.Units, u.Ledger.ID) &&
			(dep == nil || e.Dependency != nil && *e.Dependency == *dep)
	})
}

func queueEntry(s *core.Snapshot, u *core.UnitView, origin flow.QueueOrigin, dep *port.Dependency) core.QueueWrite {
	return core.QueueWrite{Task: u.Ledger.Task, Entry: core.QueueEntry{
		Origin: origin, Units: []ids.ItemID{u.Ledger.ID}, Since: s.Now, Dependency: dep,
	}}
}
