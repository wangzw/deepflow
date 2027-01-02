package decidetest

import (
	"cmp"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// NextRecheck returns a stand-in for the re-check before a session start,
// used while no start handler's Recheck is wired into the model: an action
// is due while r's next step of its object, read with the object's own
// unfinished advancing action left out, records an action of its kind. The
// next step asks r's precondition, so a start the general preconditions hold
// back is not due.
func NextRecheck(r *core.Rules) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
		c := *s
		switch id := a.Object.ID; a.Object.Kind {
		case core.ObjectUnit:
			u := s.Units[ids.ItemID(id)]
			if u == nil {
				return false, nil
			}
			v := *u
			v.Flow.Advancing = nil
			c.Units = maps.Clone(s.Units)
			c.Units[ids.ItemID(id)] = &v
		case core.ObjectTask:
			t := s.Tasks[ids.ItemID(id)]
			if t == nil {
				return false, nil
			}
			v := *t
			v.Advancing = nil
			c.Tasks = maps.Clone(s.Tasks)
			c.Tasks[ids.ItemID(id)] = &v
		case core.ObjectProject:
			c.ProjectView.Advancing = nil
		}
		n, ok, err := r.NextStep(&c, a.Object)
		return ok && n.Action != nil && n.Action.Kind == a.Kind, err
	}
}

// The budget classes of the controls StopControls gives.
const (
	ClassHalt   = "halt"
	ClassHold   = "hold"
	ClassAlight = "alight"
)

// controlsEnv is the entry of World.Env holding how many controls the user
// of StopControls has given.
const controlsEnv = "decidetest.controls"

// StopControls are the user's controls that halt, hold and release items.
type StopControls struct {
	// Halt are the units the user may halt, each halt under ClassHalt.
	Halt []ids.ItemID
	// Hold are the units and tasks the user may hold, each hold under
	// ClassHold. The user releases one of them, as a normal event, while it
	// has an unreleased user-pause hold of its own.
	Hold []ids.ItemID
	// Alight are the units the user may ask off the train, each under
	// ClassAlight.
	Alight []ids.ItemID
	// When reports whether the user may give the control on the world, nil
	// for any control on any world; a scenario restricts it, to Settled
	// worlds for instance, to stay small.
	When func(w *modelcheck.World, c flow.Control) bool
}

// Source returns the source "user" of c's controls. The user gives one
// control at a time, the next once the last is processed, as a project's
// controls reach its line in the order given. A control's idempotency key
// and fact carry its number among the user's controls, so property 5
// compares worlds that had the same controls in the same order.
func (c StopControls) Source() modelcheck.Source {
	return modelcheck.Source{Name: "user", Events: func(w *modelcheck.World) []modelcheck.Event {
		if slices.ContainsFunc(w.Pending, func(in core.Input) bool {
			_, ok := in.Payload.(core.ControlInput)
			return ok
		}) {
			return nil
		}
		given, _ := strconv.Atoi(w.Env[controlsEnv])
		n := strconv.Itoa(given + 1)
		var out []modelcheck.Event
		add := func(label, class string, ctl flow.Control) {
			if c.When != nil && !c.When(w, ctl) {
				return
			}
			out = append(out, modelcheck.Event{Label: label, Class: class, Fact: n + ": " + label, Apply: func(w *modelcheck.World) ([]core.Input, error) {
				if w.Env == nil {
					w.Env = map[string]string{}
				}
				w.Env[controlsEnv] = n
				return []core.Input{coretest.Control(w.Snapshot.Project, w.Snapshot.Now, ids.IdempotencyKey("user/"+n), ctl)}, nil
			}})
		}
		for _, u := range c.Halt {
			add("halts "+string(u), ClassHalt, flow.HaltUnit{Unit: u})
		}
		for _, item := range c.Hold {
			add("holds "+string(item), ClassHold, flow.HoldItem{Item: item})
			if ownUserPause(w.Snapshot, item) {
				add("releases "+string(item), "", flow.ReleaseHold{Item: item})
			}
		}
		for _, u := range c.Alight {
			add("alights "+string(u), ClassAlight, flow.AlightUnit{Unit: u})
		}
		return out
	}}
}

// Settled reports whether w has no input or ledger change of its project
// left to process and no unfinished action.
func Settled(w *modelcheck.World) bool {
	p := w.Snapshot.Project
	return len(w.Pending) == 0 && !slices.ContainsFunc(w.Changes, func(c port.LedgerChange) bool { return c.Project == p }) &&
		!slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished })
}

// ownUserPause reports whether item, a unit or a task, has an unreleased
// user-pause hold of its own.
func ownUserPause(s *core.Snapshot, item ids.ItemID) bool {
	var holds []port.Hold
	if u := s.Units[item]; u != nil {
		holds = u.Ledger.Holds
	} else if t := s.Tasks[item]; t != nil {
		holds = t.Ledger.Holds
	}
	return slices.ContainsFunc(holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldUserPause)
	})
}

// The rows of the stand-in rules StopStandIns registers.
const (
	RowStandInUnitNext = "design-flow#decidetest|unit next step"
	RowStandInTaskNext = "design-flow#decidetest|task next step"
	RowStandInStopped  = "design-flow#decidetest|stopped"
	RowStandInResults  = "design-flow#decidetest|action results"
)

// standInStates are the unit states the stand-in next step covers, those
// before a unit is handed to train except plan pending, whose rows
// decide.Rules holds.
var standInStates = []flow.UnitState{
	flow.UnitAwaitingPlan, flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
}

// StopStandIns registers on r the stand-in rules the scenarios of the stop
// rules need in place of rows other decision units own:
//
//   - a unit's next step in the states of standInStates: implementing, the
//     unit's engineer, and in review, its reviewer, starts or resumes while
//     the unit has no unfinished advancing action and shows no run, running
//     or asked to stop; otherwise the unit waits. A reviewer whose latest
//     run stopped is not resumed: its session is ending (已经停下), so a new
//     review starts;
//   - an open task's next step, which waits;
//   - architect 已经停下 of an open task, which changes nothing;
//   - the results of the messages to stop, which change nothing.
//
// Each stand-in takes a cell only while r has no rule for it, and a state of
// a next-step table only while r has no row for that state, so it steps
// aside once the owning rules are registered. It returns the error of the
// first registration r refuses.
func StopStandIns(r *core.Rules) error {
	var err error
	for _, st := range standInStates {
		if len(r.UnitNext.Rows(st)) == 0 && err == nil {
			err = r.UnitNext.Add(st, 1, RowStandInUnitNext, unitNext)
		}
	}
	for _, st := range []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying} {
		if len(r.TaskNext.Rows(st)) == 0 && err == nil {
			err = r.TaskNext.Add(st, 1, RowStandInTaskNext, func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
				return core.Next{Object: o, Wait: "task", Row: RowStandInTaskNext}, true
			})
		}
		if _, ok := r.Tasks.Lookup("architect 已经停下", st); !ok && err == nil {
			err = r.Tasks.Add("architect 已经停下", st, core.WhereOwn, RowStandInStopped, discard(RowStandInStopped))
		}
	}
	if _, ok := r.Other.Lookup("停下的消息，中断和终止，投递"); !ok && err == nil {
		err = r.Other.Add("停下的消息，中断和终止，投递", RowStandInResults, discard(RowStandInResults))
	}
	return err
}

func discard(row string) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
}

// unitNext is the stand-in next step of a unit.
func unitNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	wait := core.Next{Object: o, Wait: "unit", Row: RowStandInUnitNext}
	u := s.Units[ids.ItemID(o.ID)]
	state, err := s.UnitState(ids.ItemID(o.ID))
	if u == nil || err != nil || u.Flow.Advancing != nil || u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested {
		return wait, true
	}
	brief := core.SessionBrief{Purpose: core.PurposeEngineerImplement}
	kind, role := core.ActionStartEngineer, port.SessionKindEngineer
	switch state {
	case flow.UnitImplementing:
	case flow.UnitInReview:
		brief = core.SessionBrief{Purpose: core.PurposeReview, Submission: u.Ledger.ValidSubmission}
		kind, role = core.ActionStartReview, port.SessionKindReviewer
	default:
		return wait, true
	}
	for _, id := range slices.Sorted(maps.Keys(s.Sessions)) {
		v := s.Sessions[id]
		if v.Role != role || v.Object != o || v.Ended {
			continue
		}
		if r := s.Runs[v.Latest]; role == port.SessionKindReviewer && r != nil && r.Outcome != nil && r.Outcome.Kind == port.OutcomeStopped {
			continue
		}
		brief.Session = id
	}
	payload, err := core.EncodeSessionBrief(brief)
	if err != nil {
		panic(fmt.Sprintf("decidetest: brief of %s: %v", kind, err))
	}
	a := core.Action{Kind: kind, Project: s.Project, Object: o, Key: s.NextAdvanceKey(kind, o), Payload: payload}
	return core.Next{Object: o, Action: &a, Row: RowStandInUnitNext}, true
}

// StopProperties returns properties 8, 9 and 10 of design-flow
// "算法保持的性质和验证" as the model shows them; next is the scenario's next
// stage and rows the design rows of the rules that stop and release items.
//
//   - Property 8: no move begins a run of a unit's engineer or review session
//     while the unit has an unreleased hold other than awaiting-re-review, or
//     it, its task or the project is paused by the user; and in every world
//     each run in progress of an object that is halted or paused by the user,
//     its task's and the project's pause included, was asked to stop or has
//     an unfinished stop-run action.
//   - Property 9: no plan of rows records an unboarding or the clean-up of a
//     branch and worktree, or writes a ledger event that voids, unboards or
//     cancels.
//   - Property 10: in every world holding a released hold, each open unit's
//     and task's next step is the same with the released holds and their
//     marks left out.
func StopProperties(next func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error), rows ...string) []modelcheck.Property {
	return []modelcheck.Property{
		{Name: "property 8", State: runsAskedToStop, Step: noStartWhileHeld},
		{Name: "property 9", Step: func(_ *modelcheck.World, mv modelcheck.Move) error { return noUndoing(mv, rows) }},
		{Name: "property 10", State: func(w *modelcheck.World) error { return releasedLeftOut(next, w) }},
	}
}

// heldBack reports whether the engine may not start or resume the sessions of
// unit o: it has an unreleased hold other than awaiting-re-review, or it,
// its task or the project is paused by the user.
func heldBack(s *core.Snapshot, o core.ObjectRef) bool {
	u := s.Units[ids.ItemID(o.ID)]
	return s.ProjectView.PausedSince != nil || core.UserPaused(s, o) || u != nil && slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason != string(flow.HoldAwaitingReReview)
	})
}

// noStartWhileHeld fails when mv began a run of a unit's engineer or review
// session while the unit was held back.
func noStartWhileHeld(from *modelcheck.World, mv modelcheck.Move) error {
	for _, of := range slices.SortedFunc(maps.Keys(mv.To.Runs), func(a, b modelcheck.Session) int {
		return cmp.Or(cmp.Compare(a.Role, b.Role), cmp.Compare(a.Object.Kind, b.Object.Kind), cmp.Compare(a.Object.ID, b.Object.ID))
	}) {
		run := mv.To.Runs[of]
		if of.Object.Kind != core.ObjectUnit || of.Role != modelcheck.RoleEngineer && of.Role != modelcheck.RoleReview ||
			from.Runs[of] == run || !heldBack(from.Snapshot, of.Object) {
			continue
		}
		return fmt.Errorf("%s began the run %s of the %s session of unit %s, which is held or paused", mv.Label, run, of.Role, of.Object.ID)
	}
	return nil
}

// mustStop reports whether the runs of object's sessions must stop because
// of a halt or a pause by the user: the project is paused, the object or a
// unit's task is paused by the user, or a unit is halted.
func mustStop(s *core.Snapshot, o core.ObjectRef) bool {
	if s.ProjectView.PausedSince != nil || core.UserPaused(s, o) {
		return true
	}
	u := s.Units[ids.ItemID(o.ID)]
	return o.Kind == core.ObjectUnit && u != nil && slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldHalted)
	})
}

// runsAskedToStop fails when a run in progress of an object whose runs must
// stop was not asked to stop and has no unfinished stop-run action.
func runsAskedToStop(w *modelcheck.World) error {
	s := w.Snapshot
	for _, id := range slices.Sorted(maps.Keys(s.Runs)) {
		r := s.Runs[id]
		v := s.Sessions[r.Session]
		if r.Ended || r.StopAsked || v == nil || !mustStop(s, v.Object) {
			continue
		}
		if !slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool {
			p, err := core.DecodeStopRun(a.Action)
			return err == nil && p.Run == id && a.Phase != modelcheck.PhaseFinished
		}) {
			return fmt.Errorf("the run %s of the %s session of %s %s runs on, not asked to stop", id, v.Role, v.Object.Kind, v.Object.ID)
		}
	}
	return nil
}

// undoingKinds are the actions and events property 9 says a hold or a pause
// does not cause.
var (
	undoingActions = []core.ActionKind{
		core.ActionUnboardForRework, core.ActionUnboardToWait, core.ActionUnboardForCancel, core.ActionCleanUpBranchAndWorktree,
	}
	undoingEvents = []port.EventKind{port.EventVoided, port.EventUnboarded, port.EventCancelled}
)

// noUndoing fails when a plan of mv of one of rows records an unboarding or a
// clean-up or writes an event that voids, unboards or cancels.
func noUndoing(mv modelcheck.Move, rows []string) error {
	if mv.Step == nil {
		return nil
	}
	for _, p := range mv.Step.Plans {
		if !slices.Contains(rows, p.Row) {
			continue
		}
		for _, a := range p.Actions {
			if slices.Contains(undoingActions, a.Kind) {
				return fmt.Errorf("the plan of row %s records %s %s", p.Row, a.Kind, a.Key)
			}
		}
		for _, lw := range p.Ledger {
			if e, ok := lw.(port.RecordEvent); ok && e.Payload != nil && slices.Contains(undoingEvents, e.Payload.Kind()) {
				return fmt.Errorf("the plan of row %s writes the event %s of %s", p.Row, e.Payload.Kind(), e.Item)
			}
		}
	}
	return nil
}

// releasedLeftOut fails when an open unit's or task's next step on w differs
// from the one on w's snapshot without its released holds and their marks.
func releasedLeftOut(next func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error), w *modelcheck.World) error {
	s := w.Snapshot
	c, found := withoutReleased(s)
	if !found {
		return nil
	}
	var objects []core.ObjectRef
	for _, id := range slices.Sorted(maps.Keys(s.Units)) {
		if u := s.Units[id]; u.Ledger.Project == s.Project && !u.Ledger.Status.Ended() {
			objects = append(objects, core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Tasks)) {
		if t := s.Tasks[id]; t.Ledger.Project == s.Project && !t.Ledger.Status.Ended() {
			objects = append(objects, core.ObjectRef{Kind: core.ObjectTask, ID: string(id)})
		}
	}
	for _, o := range objects {
		got, gotOK, err := next(s, o)
		if err != nil {
			return fmt.Errorf("next step of %s %s: %w", o.Kind, o.ID, err)
		}
		want, wantOK, err := next(c, o)
		if err != nil {
			return fmt.Errorf("next step of %s %s without the released holds: %w", o.Kind, o.ID, err)
		}
		if gotOK != wantOK || !sameNext(got, want) {
			return fmt.Errorf("the next step of %s %s is %+v (%v), without the released holds %+v (%v)", o.Kind, o.ID, got, gotOK, want, wantOK)
		}
	}
	return nil
}

// withoutReleased returns a copy of s without the released holds of its
// units and tasks and without the marks of those holds, sharing what it does
// not change, and whether s has a released hold.
func withoutReleased(s *core.Snapshot) (*core.Snapshot, bool) {
	c := *s
	released := func(h port.Hold) bool { return h.ReleasedAt != nil }
	found := false
	c.Units = maps.Clone(s.Units)
	for id, u := range s.Units {
		if !slices.ContainsFunc(u.Ledger.Holds, released) {
			continue
		}
		found = true
		v := *u
		v.Ledger.Holds = slices.DeleteFunc(slices.Clone(u.Ledger.Holds), released)
		v.Flow.Engine.Holds = maps.Clone(u.Flow.Engine.Holds)
		for _, h := range u.Ledger.Holds {
			if released(h) {
				delete(v.Flow.Engine.Holds, h.ID)
			}
		}
		c.Units[id] = &v
	}
	c.Tasks = maps.Clone(s.Tasks)
	for id, t := range s.Tasks {
		if !slices.ContainsFunc(t.Ledger.Holds, released) {
			continue
		}
		found = true
		v := *t
		v.Ledger.Holds = slices.DeleteFunc(slices.Clone(t.Ledger.Holds), released)
		c.Tasks[id] = &v
	}
	return &c, found
}

// sameNext reports whether a and b are the same step; their bound writes are
// compared by position only, as their functions cannot be compared.
func sameNext(a, b core.Next) bool {
	if len(a.Bound) != len(b.Bound) {
		return false
	}
	for i := range a.Bound {
		if a.Bound[i].After != b.Bound[i].After {
			return false
		}
	}
	a.Bound, b.Bound = nil, nil
	return reflect.DeepEqual(a, b)
}
