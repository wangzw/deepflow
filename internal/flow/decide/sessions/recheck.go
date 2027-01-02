package sessions

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// Recheck reports whether the session start a is still due on s, the current
// state, before it runs (design-flow "处理一条输入"). It is false when the
// object is gone or ended; when the precondition registered in r refuses
// a.Kind with a's own unfinished record taken out of the object's Advancing;
// for a unit, task or report, when r.NextStep on that state gives no action
// or one of another kind or For; and for a project, when a starts a session
// for a collation none of whose batches holds a unit or an interface list
// any more (design-flow "计划的生效"). Any other object is judged by the
// first two checks. An error is what r.NextStep or the state functions
// return, the error of a dispatcher start's brief, or ErrInvalid for rules
// without a precondition.
func Recheck(r *core.Rules, s *core.Snapshot, a core.Action) (bool, error) {
	live, err := exists(s, a.Object)
	if err != nil || !live {
		return false, err
	}
	allows, ok := r.Precondition()
	if !ok {
		return false, fmt.Errorf("%w: no precondition registered", core.ErrInvalid)
	}
	now := withoutOwnRecord(s, a)
	if !allows(now, a.Object, a.Kind) {
		return false, nil
	}
	switch a.Object.Kind {
	case core.ObjectUnit, core.ObjectTask, core.ObjectReport:
	case core.ObjectProject:
		return collates(now, a)
	default:
		return true, nil
	}
	next, found, err := r.NextStep(now, a.Object)
	if err != nil || !found || next.Action == nil {
		return false, err
	}
	return next.Action.Kind == a.Kind && next.Action.For == a.For, nil
}

// collates reports whether the dispatcher start a has something to work on
// in s: a fault investigation and a resume do; a new collation does while
// one of its batches holds a unit or an interface list.
func collates(s *core.Snapshot, a core.Action) (bool, error) {
	b, err := core.DecodeSessionBrief(a)
	if err != nil || b.Purpose != core.PurposeDispatcherCollate || b.Session != "" {
		return err == nil, err
	}
	return slices.ContainsFunc(s.ProjectView.Batches, func(x core.Batch) bool {
		return slices.Contains(b.Batches, x.No) && (len(x.Members) > 0 || x.Interfaces > 0)
	}), nil
}

// exists reports whether o is in s and, for a unit or a task, not ended.
func exists(s *core.Snapshot, o core.ObjectRef) (bool, error) {
	var ended bool
	var err error
	switch o.Kind {
	case core.ObjectUnit:
		var state flow.UnitState
		state, err = s.UnitState(ids.ItemID(o.ID))
		ended = state == flow.UnitEnded
	case core.ObjectTask:
		var state flow.TaskState
		state, err = s.TaskState(ids.ItemID(o.ID))
		ended = state == flow.TaskEnded
	case core.ObjectReport:
		_, err = s.ReportProgress(ids.ReportID(o.ID))
	}
	if errors.Is(err, core.ErrUnknownItem) {
		return false, nil
	}
	return err == nil && !ended, err
}

// withoutOwnRecord returns s with the unfinished advancing record of a
// cleared from the object a is about when it is a's own, judged by its key;
// s itself is not changed.
func withoutOwnRecord(s *core.Snapshot, a core.Action) *core.Snapshot {
	own := func(ref *core.ActionRef) bool { return ref != nil && ref.Key == a.Key }
	cp := *s
	switch a.Object.Kind {
	case core.ObjectUnit:
		id := ids.ItemID(a.Object.ID)
		if u := s.Units[id]; u != nil && own(u.Flow.Advancing) {
			v := *u
			v.Flow.Advancing = nil
			cp.Units = maps.Clone(s.Units)
			cp.Units[id] = &v
		}
	case core.ObjectTask:
		id := ids.ItemID(a.Object.ID)
		if t := s.Tasks[id]; t != nil && own(t.Advancing) {
			v := *t
			v.Advancing = nil
			cp.Tasks = maps.Clone(s.Tasks)
			cp.Tasks[id] = &v
		}
	case core.ObjectReport:
		id := ids.ReportID(a.Object.ID)
		if r := s.Reports[id]; r != nil && own(r.Advancing) {
			v := *r
			v.Advancing = nil
			cp.Reports = maps.Clone(s.Reports)
			cp.Reports[id] = &v
		}
	case core.ObjectProject:
		if own(s.ProjectView.Advancing) {
			cp.ProjectView.Advancing = nil
		}
	}
	return &cp
}
