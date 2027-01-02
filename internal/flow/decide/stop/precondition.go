package stop

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Blockers are the conditions that can hold back an object's advancing
// actions. A field that does not apply to the object's kind is false.
type Blockers struct {
	// Ended says the unit or the task has ended; a unit or task the snapshot
	// does not hold counts as ended.
	Ended bool
	// Held says the unit has an unreleased hold other than awaiting-re-review,
	// or the task one other than user-pause.
	Held bool
	// ReReviewOnly says the unit's only hold is awaiting-re-review: it has
	// one, and Held and TaskPaused are false.
	ReReviewOnly bool
	// CancelUnboard says the unit is being taken off the train for its
	// cancellation.
	CancelUnboard bool
	// TaskPaused says the user paused the task, or the unit's task.
	TaskPaused bool
	// ProjectPaused says the user paused the project.
	ProjectPaused bool
	// Advancing says the object has an unfinished advancing action.
	Advancing bool
	// DispatchStopped says a stop of dispatch is in force.
	DispatchStopped bool
	// Running says a run of the object's sessions has not ended, or the
	// object's run state says the engine has not processed the run's outcome:
	// the unit's engineer or review, the task's architect, the report's
	// triage session, the project's dispatcher. The snapshot holds no run
	// state for the dispatcher.
	Running bool
}

// Conditions returns the blockers of object on s.
func Conditions(s *core.Snapshot, object core.ObjectRef) Blockers {
	b := Blockers{ProjectPaused: s.ProjectView.PausedSince != nil, DispatchStopped: len(s.ProjectView.DispatchStops) > 0}
	switch object.Kind {
	case core.ObjectUnit:
		id := ids.ItemID(object.ID)
		u := s.Units[id]
		if u == nil {
			b.Ended = true
			return b
		}
		state, err := s.UnitState(id)
		holds := Holds(s, id)
		b.Ended = err != nil || state == flow.UnitEnded
		b.Held = len(holds.Except(flow.HoldAwaitingReReview)) > 0
		b.TaskPaused = core.UserPaused(s, core.ObjectRef{Kind: core.ObjectTask, ID: string(u.Ledger.Task)})
		b.ReReviewOnly = holds.Has(flow.HoldAwaitingReReview) && !b.Held && !b.TaskPaused
		b.CancelUnboard = u.Flow.Train != nil && u.Flow.Train.Unboard != core.UnboardNone &&
			u.Flow.Train.UnboardFor == port.UnboardReasonCancel
		b.Advancing = u.Flow.Advancing != nil
		b.Running = running(s, object, u.Flow.Run, port.SessionKindEngineer, port.SessionKindReviewer)
	case core.ObjectTask:
		id := ids.ItemID(object.ID)
		t := s.Tasks[id]
		if t == nil {
			b.Ended = true
			return b
		}
		state, err := s.TaskState(id)
		b.Ended = err != nil || state == flow.TaskEnded
		b.Held = len(Holds(s, id).Except(flow.HoldUserPause)) > 0
		b.TaskPaused = core.UserPaused(s, object)
		b.Advancing = t.Advancing != nil
		b.Running = running(s, object, t.Run, port.SessionKindArchitect)
	case core.ObjectReport:
		r := s.Reports[ids.ReportID(object.ID)]
		var state flow.RunState
		if r != nil {
			b.Advancing, state = r.Advancing != nil, r.Run
		}
		b.Running = running(s, object, state, port.SessionKindTriager)
	case core.ObjectProject:
		b.Advancing = s.ProjectView.Advancing != nil
		b.Running = running(s, object, flow.RunNone, port.SessionKindDispatcher)
	}
	return b
}

// running reports whether state, the run state of o, is running or
// stop-requested, or a run of a session of one of roles on o has not ended.
func running(s *core.Snapshot, o core.ObjectRef, state flow.RunState, roles ...port.SessionKind) bool {
	if state == flow.RunRunning || state == flow.RunStopRequested {
		return true
	}
	for _, r := range s.RunsOf(o) {
		if v := s.Sessions[r.Session]; v != nil && slices.Contains(roles, v.Role) {
			return true
		}
	}
	return false
}

// Precondition reports whether the general preconditions let the advancing
// action of kind k about object go ahead on s, as the preambles of
// design-flow "单元的下一步", "任务的判定表" and "跨项目的报告的判定表", the
// paragraph of the dispatcher's queue and "搁置和暂停的判定表" state them; a
// start or resume of a session whose session reached the limit of runs
// without a valid result is held back too. Of an ended task only the start
// of its architect, the reply-only resume of row 已结束, goes ahead, without
// regard to the task's pause. It is the rule set's precondition.
func Precondition(s *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
	b := Conditions(s, object)
	replyOnly := k == core.ActionStartArchitect && endedTask(s, object)
	switch {
	case b.Advancing || b.Ended && !replyOnly:
		return false
	case withdrawing(s, object):
		return true
	case !core.DispatchAllows(s, object, k):
		return false
	}
	if role, ok := startRoles[k]; ok && core.SessionAtLimit(s, object, role) {
		return false
	}
	if replyOnly {
		b.TaskPaused = false
	}
	if object.Kind != core.ObjectUnit {
		return allows(object, b)
	}
	if b.CancelUnboard || b.ProjectPaused {
		return false
	}
	id := ids.ItemID(object.ID)
	switch k {
	case core.ActionUnboardToWait:
		return true
	case core.ActionUnboardForRework:
		return replacesWait(s, id) ||
			(!b.TaskPaused && !slices.ContainsFunc(Holds(s, id), holdsRework))
	case core.ActionHandOver, core.ActionAnswerReport:
		// Awaiting-re-review holds these back too (row 交来单元、答复报告).
		return !b.TaskPaused && len(Holds(s, id)) == 0
	}
	return !b.Held && !b.TaskPaused
}

// MayAdvance reports whether the preconditions of a step without an advancing
// action hold for object on s, such as registering a task's end: those of
// Precondition for a kind with no clause of its own, without the stop of
// dispatch and the session's limit.
func MayAdvance(s *core.Snapshot, object core.ObjectRef) bool {
	b := Conditions(s, object)
	switch {
	case b.Advancing || b.Ended:
		return false
	case withdrawing(s, object):
		return true
	case object.Kind == core.ObjectUnit:
		return !b.CancelUnboard && !b.ProjectPaused && !b.Held && !b.TaskPaused
	}
	return allows(object, b)
}

// allows reports whether b lets an action about a task, a report or the
// project go ahead; an object of another kind, a unit aside, has no such
// condition.
func allows(object core.ObjectRef, b Blockers) bool {
	switch object.Kind {
	case core.ObjectTask, core.ObjectReport, core.ObjectProject:
		return !b.Running && !b.TaskPaused && !b.ProjectPaused
	}
	return true
}

func withdrawing(s *core.Snapshot, object core.ObjectRef) bool {
	return taskIn(s, object, flow.TaskWithdrawing)
}

func endedTask(s *core.Snapshot, object core.ObjectRef) bool {
	return taskIn(s, object, flow.TaskEnded)
}

// taskIn reports whether object is a task the snapshot derives to be in
// state.
func taskIn(s *core.Snapshot, object core.ObjectRef, state flow.TaskState) bool {
	if object.Kind != core.ObjectTask {
		return false
	}
	got, err := s.TaskState(ids.ItemID(object.ID))
	return err == nil && got == state
}

// holdsRework reports whether h holds back an unboarding for rework.
func holdsRework(h OpenHold) bool {
	return h.Reason != flow.HoldAwaitingReReview && h.Effect().HoldsReworkUnboard
}

// replacesWait reports whether an unboarding for rework of unit takes the
// place of an unboarding to wait: the unit waits for other items, or the
// architect or the user asked for its unboarding.
func replacesWait(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	return u != nil && u.Flow.Train != nil && (len(u.Flow.Train.UnboardBy) > 0 || WaitsOnOthers(s, unit))
}

// startRoles maps each kind that starts or resumes a session to the session's
// role.
var startRoles = func() map[core.ActionKind]port.SessionKind {
	m := make(map[core.ActionKind]port.SessionKind)
	for _, p := range core.RunPurpose("").Values() {
		m[p.StartKind()] = p.Role()
	}
	return m
}()
