package core

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// HoldEffect is what one hold does (design-flow "停下来的办法", the table of
// the reasons of a unit's holds).
type HoldEffect struct {
	// StopsRun says the hold makes the runs of the item stop.
	StopsRun bool
	// HoldsTrain says the hold makes train hold the unit.
	HoldsTrain bool
	// HoldsReworkUnboard says the hold holds back the unboarding for rework
	// the unit's return causes.
	HoldsReworkUnboard bool
}

// HoldEffectOf returns the effect of a hold of reason with mark. Calling and
// user pause stop the run, and iteration-limit does only for the loop
// engineer-questions. Every reason holds train, except iteration-limit,
// awaiting-architect and awaiting-pending placed for a train report.
// Awaiting-re-review never holds back the rework unboarding, and a hold
// placed because of a re-review return does not hold back the one that
// return causes. A reason that is not valid has no effect.
func HoldEffectOf(reason flow.HoldReason, mark HoldMark) HoldEffect {
	if !reason.Valid() {
		return HoldEffect{}
	}
	e := HoldEffect{HoldsTrain: true, HoldsReworkUnboard: reason != flow.HoldAwaitingReReview && !mark.ReReview}
	switch reason {
	case flow.HoldHalted, flow.HoldUserPause:
		e.StopsRun = true
	case flow.HoldIterationLimit:
		e.StopsRun = mark.Loop == LoopEngineerQuestions
		e.HoldsTrain = mark.Report == 0
	case flow.HoldAwaitingArchitect, flow.HoldAwaitingPending:
		e.HoldsTrain = mark.Report == 0
	}
	return e
}

// UserPaused reports whether the user paused object: an unreleased hold of
// reason user-pause on the unit or the task, or, for a unit, on its task. A
// unit that has ended is not paused: its holds lose their effect when it
// ends, and its task's pause covers only the units that have not (design-flow
// "停下来的办法", "搁置和暂停的判定表"). A project paused by the user is not
// included; see Snapshot.ProjectView.
func UserPaused(s *Snapshot, object ObjectRef) bool {
	switch object.Kind {
	case ObjectUnit:
		u := s.Units[ids.ItemID(object.ID)]
		return u != nil && !u.Ledger.Status.Ended() && (userPauseOpen(u.Ledger.Holds) || taskPaused(s, u.Ledger.Task))
	case ObjectTask:
		return taskPaused(s, ids.ItemID(object.ID))
	}
	return false
}

func taskPaused(s *Snapshot, task ids.ItemID) bool {
	t := s.Tasks[task]
	return t != nil && userPauseOpen(t.Ledger.Holds)
}

func userPauseOpen(holds []port.Hold) bool {
	for _, h := range holds {
		if h.ReleasedAt == nil && h.Reason == string(flow.HoldUserPause) {
			return true
		}
	}
	return false
}

// DispatchAllows reports whether no stop of dispatch holds back an action of
// kind k about object: while any stop is in force it is false for a kind that
// starts or resumes a session, export-and-check-fix included, except about
// the object a retry dispatched (the trial of a stop) while the platform
// token is not invalid, and for prepare-worktree about a unit awaiting its
// start.
func DispatchAllows(s *Snapshot, object ObjectRef, k ActionKind) bool {
	stops := s.ProjectView.DispatchStops
	if len(stops) == 0 {
		return true
	}
	if k.Props().StartsSession {
		if slices.ContainsFunc(stops, func(d DispatchStop) bool { return d.Reason == flow.DispatchStopPlatformToken }) {
			return false
		}
		return slices.ContainsFunc(stops, func(d DispatchStop) bool { return d.Trial != nil && *d.Trial == object })
	}
	if k == ActionPrepareWorktree && object.Kind == ObjectUnit {
		state, err := s.UnitState(ids.ItemID(object.ID))
		return err != nil || state != flow.UnitAwaitingStart
	}
	return true
}

// RunShouldStop reports whether the runs about o must stop (design-flow
// "搁置和暂停的判定表", row 让运行停下). For a unit: an unreleased hold whose
// effect stops the run, a user pause of its task, a paused project or an
// ended unit. For a task: a user pause of it, a paused project or the task
// being withdrawn. For a report and the project: a paused project. It is
// false for a stop of dispatch alone and for every other object.
func RunShouldStop(s *Snapshot, o ObjectRef) bool {
	switch o.Kind {
	case ObjectProject, ObjectReport:
		return s.ProjectView.PausedSince != nil
	case ObjectUnit:
		return s.ProjectView.PausedSince != nil || unitShouldStop(s, ids.ItemID(o.ID))
	case ObjectTask:
		id := ids.ItemID(o.ID)
		if s.ProjectView.PausedSince != nil || taskPaused(s, id) {
			return true
		}
		state, err := s.TaskState(id)
		return err == nil && state == flow.TaskWithdrawing
	}
	return false
}

func unitShouldStop(s *Snapshot, id ids.ItemID) bool {
	u := s.Units[id]
	if u == nil {
		return false
	}
	if state, err := s.UnitState(id); err == nil && state == flow.UnitEnded {
		return true
	}
	if taskPaused(s, u.Ledger.Task) {
		return true
	}
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt != nil {
			continue
		}
		if HoldEffectOf(flow.HoldReason(h.Reason), u.Flow.Engine.Holds[h.ID]).StopsRun {
			return true
		}
	}
	return false
}
