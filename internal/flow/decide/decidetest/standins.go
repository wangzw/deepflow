package decidetest

import (
	"maps"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// StandInRow is the row the stand-ins of StandIns name; it is no design row.
const StandInRow = "design-flow#decidetest|stand-in"

// standInWait is what the stand-in next-step rows wait for.
const standInWait core.WaitReason = "stand-in"

// The first cells of the rows of other decision units that the plan
// scenarios reach, and the name in "输入的清单" of the session actions'
// results.
const (
	inputHoldReleased   core.TableInput = "一条搁置解除"
	inputTellArchitect  core.TableInput = "用户对 architect 说的话"
	inputTellDispatcher core.TableInput = "用户的话"
	inputMatter         core.TableInput = "对交办的事的结论"
	inputSessionActions core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
)

var (
	unitStates = []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitInReview,
		flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	}
	taskStates = []flow.TaskState{flow.TaskEnded, flow.TaskWithdrawing, flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying}
)

// StandIns registers on r the stand-ins the plan scenarios need for rules
// of other decision units that r does not hold (design-flow
// "算法保持的性质和验证"). Each takes a state or a cell only while r has no
// row or rule for it, so it steps aside once the owning rules are
// registered:
//
//   - a next-step row that only waits, for every unit and task state that
//     has not ended and has no next-step row;
//   - a rule that discards the input, for a hold released (一条搁置解除) in
//     every unit state, for the user's words to an architect (用户对
//     architect 说的话) in every task state and to the dispatcher (用户的话),
//     which the replies of every valid result reach, and for an architect's
//     conclusion on its matter (对交办的事的结论);
//   - the rule of the session actions' results (启动、恢复和结束会话……): a
//     dispatcher session's start or resume that is done records its session
//     on the queue entry it took while the entry names none, and its run as
//     the project's dispatcher run unless that run's outcome was processed,
//     as the start's rule does, and any other result is discarded.
//
// It returns the error of the first registration r refuses.
func StandIns(r *core.Rules) error {
	wait := func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Wait: standInWait, Row: StandInRow}, true
	}
	discard := func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: StandInRow, Verdict: core.VerdictDiscard}
	}
	var err error
	for _, state := range unitStates {
		if _, ok := r.Units.Lookup(inputHoldReleased, state); !ok && err == nil {
			err = r.Units.Add(inputHoldReleased, state, core.WhereOwn, StandInRow, discard)
		}
		if state != flow.UnitEnded && len(r.UnitNext.Rows(state)) == 0 && err == nil {
			err = r.UnitNext.Add(state, 1, StandInRow, wait)
		}
	}
	for _, state := range taskStates {
		if _, ok := r.Tasks.Lookup(inputTellArchitect, state); !ok && err == nil {
			err = r.Tasks.Add(inputTellArchitect, state, core.WhereOwn, StandInRow, discard)
		}
		if state != flow.TaskEnded && len(r.TaskNext.Rows(state)) == 0 && err == nil {
			err = r.TaskNext.Add(state, 1, StandInRow, wait)
		}
	}
	if _, ok := r.Dispatcher.Lookup(inputTellDispatcher); !ok && err == nil {
		err = r.Dispatcher.Add(inputTellDispatcher, core.WhereOwn, StandInRow, discard)
	}
	if _, ok := r.Other.Lookup(inputMatter); !ok && err == nil {
		err = r.Other.Add(inputMatter, StandInRow, discard)
	}
	if _, ok := r.Other.Lookup(inputSessionActions); !ok && err == nil {
		err = r.Other.Add(inputSessionActions, StandInRow, sessionActionResult)
	}
	return err
}

// sessionActionResult is the stand-in rule of the session actions' results.
// A done start or resume of a dispatcher session records the session on the
// running queue entry the start carried while that entry names no session,
// and records the run as the project's dispatcher run unless the run is the
// last one whose outcome was processed: that outcome came first and the run
// is over. A start carries an entry by its number, or, for an entry formed
// by the plan that started it, by its batches. Any other result is
// discarded.
func sessionActionResult(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	discard := core.Plan{Row: StandInRow, Verdict: core.VerdictDiscard}
	p, ok := in.Payload.(core.ActionResultInput)
	if !ok || p.Action.Kind != core.ActionStartDispatcher || p.Outcome.Status != core.StatusDone {
		return discard
	}
	started, err := core.DecodeSessionStarted(p.Outcome)
	if err != nil {
		return discard
	}
	var writes []core.FlowWrite
	for _, c := range started.Carried {
		if c.Kind != core.CarriedDispatcherEntry {
			continue
		}
		for _, e := range s.ProjectView.DispatcherQueue {
			if carries(c, e) && e.Running && e.Session == "" {
				e.Session = started.Session
				writes = append(writes, core.DispatcherWrite{Entry: e})
			}
		}
	}
	if started.Run != s.ProjectView.ProcessedDispatcherRun {
		writes = append(writes, core.DispatcherRunWrite{Run: started.Run})
	}
	if len(writes) == 0 {
		return discard
	}
	return core.Plan{Row: StandInRow, Verdict: core.VerdictApply, Flow: writes}
}

// carries reports whether c names queue entry e: by e's number, or without
// a number by "batches/" and e's batch numbers joined by commas.
func carries(c core.CarriedItem, e core.DispatcherEntry) bool {
	if c.No != 0 {
		return e.No == c.No
	}
	nos := make([]string, len(e.Batches))
	for i, no := range e.Batches {
		nos[i] = strconv.FormatInt(no, 10)
	}
	return c.Ref == "batches/"+strings.Join(nos, ",")
}

// StandInRecheck is the re-check before a session starts while the rules
// have none of their own: the start is due while the next step of its
// object, read with the object's unfinished advancing action left out,
// records an action of the start's kind.
func StandInRecheck(r *core.Rules) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
		c := *s
		switch id := ids.ItemID(a.Object.ID); a.Object.Kind {
		case core.ObjectProject:
			c.ProjectView.Advancing = nil
		case core.ObjectUnit:
			if u := s.Units[id]; u != nil {
				v := *u
				v.Flow.Advancing = nil
				c.Units = maps.Clone(s.Units)
				c.Units[id] = &v
			}
		case core.ObjectTask:
			if t := s.Tasks[id]; t != nil {
				v := *t
				v.Advancing = nil
				c.Tasks = maps.Clone(s.Tasks)
				c.Tasks[id] = &v
			}
		}
		n, ok, err := r.NextStep(&c, a.Object)
		return ok && n.Action != nil && n.Action.Kind == a.Kind, err
	}
}
