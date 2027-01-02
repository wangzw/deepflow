package decidetest

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Stages returns the engine's stages over r: Routes is core.RouteInput over
// Resolver of the snapshot and the recorded actions, Register and Next are
// r's, Decided is core.DecidedSet and Recheck is recheck, nil when recheck
// is. An action about a report is re-checked by the report stand-in
// instead, while the rules have no next step for a report: it is due when
// the snapshot holds the report with a progress that is not final
// (declined, withdrawn or completed) and r's precondition allows the
// action. When r has no precondition, Stages registers StandInPrecondition
// on it first.
func Stages(r *core.Rules, recheck func(*core.Snapshot, core.Action) (bool, error)) modelcheck.Stages {
	allowed, ok := r.Precondition()
	if !ok {
		allowed = StandInPrecondition
		_ = r.SetPrecondition(allowed) // it refuses only nil and a second precondition
	}
	// The action being re-checked is the report's unfinished advancing
	// action, so the stand-in's own check of it is left out.
	reportAllowed := allowed
	if !ok {
		reportAllowed = standInIgnoringAdvancing
	}
	st := modelcheck.Stages{
		Routes: func(s *core.Snapshot, actions []modelcheck.ActionRecord, in core.Input) ([]core.Route, error) {
			return core.RouteInput(in, Resolver(s, actions))
		},
		Register: r.Register,
		Next:     r.NextStep,
		Decided:  core.DecidedSet,
	}
	if recheck != nil {
		st.Recheck = func(s *core.Snapshot, a core.Action) (bool, error) {
			if a.Object.Kind != core.ObjectReport {
				return recheck(s, a)
			}
			rep := s.Reports[ids.ReportID(a.Object.ID)]
			return rep != nil && !finished(rep.Progress) && reportAllowed(s, a.Object, a.Kind), nil
		}
	}
	return st
}

// finished reports whether a report's progress is final.
func finished(p flow.ReportProgress) bool {
	return p == flow.ReportDeclined || p == flow.ReportWithdrawn || p == flow.ReportCompleted
}

// StandInPrecondition is the precondition the model uses while the rules
// register none: an action of kind k about object goes ahead unless object
// has an unfinished advancing action; object has an unreleased hold other
// than a unit's awaiting-re-review, a unit's task included; the architect of
// a task, the triage session of a report or the dispatcher of the project
// is running; the project is paused; core.UserPaused holds;
// core.DispatchAllows refuses it; or, for a kind that starts a session,
// core.SessionAtLimit holds for the kind's role.
func StandInPrecondition(s *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
	return !advancing(s, object) && standInIgnoringAdvancing(s, object, k)
}

// advancing reports whether o has an unfinished advancing action.
func advancing(s *core.Snapshot, o core.ObjectRef) bool {
	switch o.Kind {
	case core.ObjectUnit:
		u := s.Units[ids.ItemID(o.ID)]
		return u != nil && u.Flow.Advancing != nil
	case core.ObjectTask:
		t := s.Tasks[ids.ItemID(o.ID)]
		return t != nil && t.Advancing != nil
	case core.ObjectReport:
		rep := s.Reports[ids.ReportID(o.ID)]
		return rep != nil && rep.Advancing != nil
	case core.ObjectProject:
		return s.ProjectView.Advancing != nil
	}
	return false
}

// standInIgnoringAdvancing is StandInPrecondition without its check of an
// unfinished advancing action.
func standInIgnoringAdvancing(s *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
	if s.ProjectView.PausedSince != nil || held(s, object) || running(s, object) || core.UserPaused(s, object) ||
		!core.DispatchAllows(s, object, k) {
		return false
	}
	of, starts := modelcheck.SessionOf(core.Action{Kind: k, Object: object})
	return !starts || !core.SessionAtLimit(s, object, of.Role.SessionKind())
}

// held reports whether o, a unit or a task, or a unit's task, has an
// unreleased hold; a unit's own awaiting-re-review hold does not count.
func held(s *core.Snapshot, o core.ObjectRef) bool {
	open := func(holds []port.Hold, counts func(port.Hold) bool) bool {
		return slices.ContainsFunc(holds, func(h port.Hold) bool { return h.ReleasedAt == nil && counts(h) })
	}
	all := func(port.Hold) bool { return true }
	notReReview := func(h port.Hold) bool { return h.Reason != string(flow.HoldAwaitingReReview) }
	task := func(id ids.ItemID) bool { t := s.Tasks[id]; return t != nil && open(t.Ledger.Holds, all) }
	switch o.Kind {
	case core.ObjectUnit:
		u := s.Units[ids.ItemID(o.ID)]
		return u != nil && (open(u.Ledger.Holds, notReReview) || task(u.Ledger.Task))
	case core.ObjectTask:
		return task(ids.ItemID(o.ID))
	}
	return false
}

// running reports whether the session of o, a task's architect, a report's
// triage session or the project's dispatcher, has a run that has not ended,
// or o's run state is running or asked to stop.
func running(s *core.Snapshot, o core.ObjectRef) bool {
	var state flow.RunState
	var role port.SessionKind
	switch o.Kind {
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			state = t.Run
		}
		role = port.SessionKindArchitect
	case core.ObjectReport:
		if rep := s.Reports[ids.ReportID(o.ID)]; rep != nil {
			state = rep.Run
		}
		role = port.SessionKindTriager
	case core.ObjectProject:
		role = port.SessionKindDispatcher
	default:
		return false
	}
	if state == flow.RunRunning || state == flow.RunStopRequested {
		return true
	}
	return slices.ContainsFunc(s.RunsOf(o), func(r core.RunView) bool {
		v := s.Sessions[r.Session]
		return v != nil && v.Role == role
	})
}
