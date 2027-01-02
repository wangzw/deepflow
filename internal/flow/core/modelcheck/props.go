package modelcheck

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Property is a check of the model. State checks every world the first time
// it is reached and Step every move explored; either may be nil. A failure
// is reported prefixed with Name, normally the number of the property of
// design-flow "算法保持的性质和验证" it checks.
type Property struct {
	Name  string
	State func(w *World) error
	Step  func(from *World, mv Move) error
}

type (
	registerFunc = func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error)
	nextFunc     = func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error)
)

// builtIn returns the properties every scenario checks; property 7 asks next
// what an object waits for.
func builtIn(next nextFunc) []Property {
	return []Property{
		{Name: "property 1", Step: everyCellOnce},
		{Name: "property 2", State: oneAdvancing},
		{Name: "property 3", Step: oneRun},
		{Name: "property 7", State: func(w *World) error { return busyOrWaiting(next, w) }},
		{Name: "property 13", State: endedTasks},
		{Name: "property 19", State: handedUnits},
	}
}

// everyCellOnce fails when an input met a cell that cannot occur or one
// with no rule (property 1).
func everyCellOnce(_ *World, mv Move) error {
	if mv.Step == nil {
		return nil
	}
	in := mv.Step.Input
	if len(mv.Step.Stalls) > 0 {
		r := mv.Step.Stalls[0]
		return fmt.Errorf("input %s %s met a cell that cannot occur: %s %s of %s %s", in.Kind, in.Identity, r.Table, r.Input, r.Object.Kind, r.Object.ID)
	}
	if len(mv.Step.Unregistered) > 0 {
		return fmt.Errorf("input %s %s met a cell with no rule: %w", in.Kind, in.Identity, mv.Step.Unregistered[0])
	}
	return nil
}

// validPlans makes a registered plan that fails core.Plan.Validate, two
// advancing actions about one object included, an error of the stage
// (property 2).
func validPlans(register registerFunc) registerFunc {
	return func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
		p, err := register(s, in, r)
		if err == nil {
			if verr := p.Validate(); verr != nil {
				return p, fmt.Errorf("property 2: the plan of row %s: %w", p.Row, verr)
			}
		}
		return p, err
	}
}

// advancingOnce makes a next step that records an advancing action about an
// object with another unfinished one an error of the stage (property 2);
// the world would refuse to record it.
func advancingOnce(next nextFunc) nextFunc {
	return func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		n, ok, err := next(s, o)
		if err != nil || !ok || n.Action == nil {
			return n, ok, err
		}
		slot, _, serr := (&World{Snapshot: s}).advancing(n.Action.Object)
		if serr == nil && slot != nil && *slot != nil && **slot != n.Action.Ref() {
			a := n.Action
			return n, ok, fmt.Errorf("property 2: the next step of row %s records %s %s about %s %s, which has the unfinished advancing action %s",
				n.Row, a.Kind, a.Key, a.Object.Kind, a.Object.ID, (*slot).Key)
		}
		return n, ok, nil
	}
}

// oneAdvancing fails when an object has two unfinished advancing actions
// (property 2).
func oneAdvancing(w *World) error {
	type target struct {
		project ids.ProjectID
		object  core.ObjectRef
	}
	seen := map[target]ids.IdempotencyKey{}
	for _, r := range w.Actions {
		if r.Phase == PhaseFinished || !r.Action.Kind.Props().Advancing {
			continue
		}
		k := target{r.Action.Project, r.Action.Object}
		if other, ok := seen[k]; ok {
			return fmt.Errorf("%s %s has the unfinished advancing actions %s and %s", k.object.Kind, k.object.ID, other, r.Action.Key)
		}
		seen[k] = r.Action.Key
	}
	return nil
}

// oneRun fails when a move began a session's start while the session had a
// run (property 3).
func oneRun(from *World, mv Move) error {
	if mv.Running == nil {
		return nil
	}
	s := *mv.Running
	return fmt.Errorf("%s began while the %s session of %s %s has the run %s", mv.Label, s.Role, s.Object.Kind, s.Object.ID, from.Runs[s])
}

// busyOrWaiting fails, in a world with no input left to process, when an
// open unit, task or report has no unfinished action, no run, no entry in a
// session's queue naming it, and no next step that waits: one that records
// nothing and writes nothing, for the reason its Wait gives or held back by
// the general preconditions (property 7). An input not processed yet may
// change what an object waits for, so other worlds are not checked.
func busyOrWaiting(next nextFunc, w *World) error {
	if len(w.Pending) > 0 || streaming(w) {
		return nil
	}
	busy := busyObjects(w)
	var s *core.Snapshot
	for _, o := range w.openObjects() {
		if o.Kind != core.ObjectUnit && o.Kind != core.ObjectTask && o.Kind != core.ObjectReport || busy[o] {
			continue
		}
		if s == nil {
			s = cloneOf(w.Snapshot)
		}
		n, ok, err := next(s, o)
		switch {
		case err != nil:
			return fmt.Errorf("next step of %s %s: %w", o.Kind, o.ID, err)
		case !ok:
			return fmt.Errorf("%s %s is open with no unfinished action, run or queue entry and no next step", o.Kind, o.ID)
		case !waits(n):
			return fmt.Errorf("%s %s is open with no unfinished action, run or queue entry and its next step of row %s does more than wait", o.Kind, o.ID, n.Row)
		}
	}
	return nil
}

// streaming reports whether the ledger, train or external stream holds an
// entry of the world's project.
func streaming(w *World) bool {
	p := w.Snapshot.Project
	return slices.ContainsFunc(w.Changes, func(c port.LedgerChange) bool { return c.Project == p }) ||
		slices.ContainsFunc(w.TrainEvents, func(e port.TrainEvent) bool { return e.Project == p }) ||
		slices.ContainsFunc(w.External, func(c port.ExternalChange) bool { return c.Project == p })
}

// busyObjects returns the objects with an unfinished action, a run of one of
// their sessions, or an entry naming them in an architect's queue or in the
// dispatcher queue. A mailbox entry resumes nothing, so it keeps no object
// busy.
func busyObjects(w *World) map[core.ObjectRef]bool {
	busy := map[core.ObjectRef]bool{}
	for _, r := range w.Actions {
		if r.Phase != PhaseFinished {
			busy[r.Action.Object] = true
		}
	}
	for s := range w.Runs {
		busy[s.Object] = true
	}
	units := func(list []ids.ItemID) {
		for _, id := range list {
			busy[core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}] = true
		}
	}
	for id, t := range w.Snapshot.Tasks {
		if len(t.Queue) > 0 {
			busy[core.ObjectRef{Kind: core.ObjectTask, ID: string(id)}] = true
		}
		for _, e := range t.Queue {
			units(e.Units)
		}
	}
	p := &w.Snapshot.ProjectView
	for _, e := range p.DispatcherQueue {
		for _, b := range p.Batches {
			if slices.Contains(e.Batches, b.No) {
				for _, m := range b.Members {
					units([]ids.ItemID{m.Unit})
				}
			}
		}
	}
	return busy
}

// waits reports whether n records nothing and writes nothing.
func waits(n core.Next) bool {
	return n.Action == nil && len(n.Actions)+len(n.Ledger)+len(n.Flow)+len(n.Bound)+len(n.Queue) == 0
}

// endedTasks fails when an ended task has an open unit, a run of its
// architect other than one that only answers, an entry in its architect's
// queue, or, unless cancelled, a pending item not answered (property 13).
func endedTasks(w *World) error {
	s := w.Snapshot
	for _, id := range slices.Sorted(maps.Keys(s.Tasks)) {
		t := s.Tasks[id]
		if t.Ledger.Project != s.Project || !t.Ledger.Status.Ended() {
			continue
		}
		_, running := w.Runs[Session{Role: RoleArchitect, Object: core.ObjectRef{Kind: core.ObjectTask, ID: string(id)}}]
		open := slices.ContainsFunc(t.Ledger.Units, func(u port.ItemInfo) bool { return !u.Status.Ended() })
		for _, u := range s.Units {
			open = open || u.Ledger.Task == id && !u.Ledger.Status.Ended()
		}
		switch {
		case open:
			return fmt.Errorf("task %s ended with an open unit", id)
		case (running || t.Run == flow.RunRunning || t.Run == flow.RunStopRequested) && !onlyAnswers(w, id):
			return fmt.Errorf("task %s ended while its architect runs", id)
		case len(t.Queue) > 0:
			return fmt.Errorf("task %s ended with %d entries in its architect's queue", id, len(t.Queue))
		case t.Ledger.Status != port.StatusCancelled &&
			slices.ContainsFunc(t.Ledger.Pendings, func(p port.PendingValue) bool { return !p.Answered && !p.Withdrawn }):
			return fmt.Errorf("task %s completed with a pending item not answered", id)
		}
	}
	return nil
}

// onlyAnswers reports whether the latest start of task's architect that
// began a run resumed it only to answer (design-flow "任务的判定表", row
// 已结束). Such a start is executing, or ended done or with its result
// unknown; the architect's run in progress is that start's, as each start
// that begins a run puts it in place of the one before.
func onlyAnswers(w *World, task ids.ItemID) bool {
	ref := core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	for _, r := range slices.Backward(w.Actions) {
		if r.Action.Kind != core.ActionStartArchitect || r.Action.Object != ref ||
			!r.Begun && r.Status != core.StatusDone && r.Status != core.StatusStartUnknown {
			continue
		}
		b, err := core.DecodeSessionBrief(r.Action)
		return err == nil && b.Purpose == core.PurposeArchitectReplyOnly
	}
	return false
}

// handedUnits fails when a unit with a train record lacks a ready worktree,
// an issue or a valid approval (property 19).
func handedUnits(w *World) error {
	s := w.Snapshot
	for _, id := range slices.Sorted(maps.Keys(s.Units)) {
		u := s.Units[id]
		if u.Flow.Train == nil {
			continue
		}
		var lacks []string
		if u.Flow.Worktree == nil || !u.Flow.Worktree.Ready {
			lacks = append(lacks, "a ready worktree")
		}
		if u.Ledger.Issue == nil {
			lacks = append(lacks, "an issue")
		}
		if u.Ledger.ValidApproval == nil {
			lacks = append(lacks, "a valid approval")
		}
		if len(lacks) > 0 {
			return fmt.Errorf("unit %s has a train record without %s", id, strings.Join(lacks, ", "))
		}
	}
	return nil
}
