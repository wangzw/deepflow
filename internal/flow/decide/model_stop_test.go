package decide_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	stopProject     ids.ProjectID = "0190a0b2-0000-7000-8000-000000000f01"
	stopUnit        ids.ItemID    = "0190a0b2-0000-7000-8000-000000000f02"
	stopTask        ids.ItemID    = "0190a0b2-0000-7000-8000-000000000f04"
	stopEngineer    ids.SessionID = "0190a0b2-0000-7000-8000-000000000f05"
	stopEngineerRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000f06"
	stopReviewer    ids.SessionID = "0190a0b2-0000-7000-8000-000000000f07"
	stopReviewerRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000f08"

	stopArchitect    ids.SessionID = "0190a0b2-0000-7000-8000-000000000f09"
	stopArchitectRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000f0a"
)

var (
	stopT0      = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	stopUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(stopUnit)}
	stopTaskRef = core.ObjectRef{Kind: core.ObjectTask, ID: string(stopTask)}
)

// The rows of the rules that halt, hold and release items.
const (
	rowHalt         = "design-flow#各状态通用的规定|叫停单元"
	rowHold         = "design-flow#各状态通用的规定|搁置条目"
	rowHoldReleased = "design-flow#各状态通用的规定|一条搁置解除"
	rowLateStop     = "design-flow#迟到或重复的输入|叫停单元、让单元下车、搁置条目、一条搁置解除"
	rowHoldTask     = "design-flow#任务的判定表|搁置条目"
	rowReleaseTask  = "design-flow#任务的判定表|解除条目"
	rowReleaseUnit  = "design-flow#停下来的办法|解除条目"
	rowTaskHold     = "design-flow#停下来的办法|一条搁置解除"
	rowAwaitingPlan = "design-flow#单元的下一步|待计划"
)

var stopRows = []string{rowHalt, rowHold, rowHoldReleased, rowLateStop, rowHoldTask, rowReleaseTask, rowReleaseUnit, rowTaskHold}

// stopRules returns the assembled rules with the stand-ins of
// decidetest.StopStandIns.
func stopRules(t testing.TB) *core.Rules {
	t.Helper()
	r, err := decide.Rules()
	if err != nil {
		t.Fatalf("Rules: %v", err)
	}
	if err := decidetest.StopStandIns(r); err != nil {
		t.Fatalf("StopStandIns: %v", err)
	}
	return r
}

// TestStopStandInsLeavePlanPendingRows checks that the stand-ins of the stop
// scenarios leave the next step of a unit whose plan is pending to the rows
// of 计划待生效 that decide.Rules registers.
func TestStopStandInsLeavePlanPendingRows(t *testing.T) {
	opts := append(stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitPlanPending}),
		coretest.WithBatch(core.Batch{No: 1, Task: stopTask, Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: stopUnit, Version: 1}}}))
	n, ok, err := stopRules(t).NextStep(coretest.NewSnapshot(stopProject, stopT0, opts...), stopUnitRef)
	if err != nil || !ok || n.Row != rowQueued {
		t.Errorf("next step %+v, %v, %v, want one of row %s", n, ok, err, rowQueued)
	}
}

// TestStopStandInsFallBackAfterRegisteredRows checks that the stand-in next
// step of an approved unit comes after the rows decide.Rules registers for
// that state: with an awaiting-re-review hold the unit takes review's row,
// and without one, when no registered row holds, the stand-in's.
func TestStopStandInsFallBackAfterRegisteredRows(t *testing.T) {
	r := stopRules(t)
	for _, c := range []struct {
		name  string
		edits []coretest.UnitEdit
		row   string
	}{
		{"awaiting re-review", []coretest.UnitEdit{coretest.HoldOf(flow.HoldAwaitingReReview, core.HoldMark{ReReview: true})}, rowNextReReview},
		{"no registered row holds", nil, decidetest.RowStandInUnitNext},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(stopProject, stopT0, stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitApproved}, c.edits...)...)
			n, ok, err := r.Proposed(s, stopUnitRef)
			if err != nil || !ok || n.Row != c.row {
				t.Errorf("proposed step %+v, %v, %v, want one of row %s", n, ok, err, c.row)
			}
		})
	}
}

// stopUnits adds units of stopTask in the given states, with the task: in
// decomposition-done and awaiting its units while one has not ended,
// verifying once all have. Edits change the first unit.
func stopUnits(units map[ids.ItemID]flow.UnitState, edits ...coretest.UnitEdit) []coretest.Option {
	var opts []coretest.Option
	ended := true
	for _, id := range slicesSorted(units) {
		e := []coretest.UnitEdit{coretest.OfTask(stopTask)}
		if id == stopUnit {
			e = append(e, edits...)
		}
		opts = append(opts, coretest.WithUnit(id, units[id], e...))
		ended = ended && units[id] == flow.UnitEnded
	}
	state := flow.TaskAwaitingUnits
	if ended {
		state = flow.TaskVerifying
	}
	opts = append(opts, coretest.WithTask(stopTask, state), func(s *core.Snapshot) {
		t := s.Tasks[stopTask]
		t.Ledger.Units = nil
		for _, id := range slicesSorted(units) {
			u := s.Units[id]
			t.Ledger.Units = append(t.Ledger.Units, port.ItemInfo{
				ID: id, Kind: port.ItemKindUnit, Project: s.Project, Task: stopTask, Status: u.Ledger.Status,
			})
		}
	})
	return opts
}

func slicesSorted(m map[ids.ItemID]flow.UnitState) []ids.ItemID {
	out := make([]ids.ItemID, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// running gives the object a session of the role with a run in progress.
func running(session ids.SessionID, run ids.RunID, role port.SessionKind, object core.ObjectRef) []coretest.Option {
	return []coretest.Option{
		coretest.WithSession(session, role, object),
		coretest.WithSessionRun(session, run, func(r *core.RunView) { r.StartedAt = stopT0 }),
		func(s *core.Snapshot) {
			s.Sessions[session].Latest = run
			switch object.Kind {
			case core.ObjectUnit:
				s.Units[ids.ItemID(object.ID)].Flow.Run = flow.RunRunning
			case core.ObjectTask:
				s.Tasks[ids.ItemID(object.ID)].Run = flow.RunRunning
			}
		},
	}
}

func stopWorld(t testing.TB, opts ...coretest.Option) *modelcheck.World {
	t.Helper()
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(stopProject, stopT0, opts...), ledgermodel.New())
	if err != nil {
		t.Fatalf("NewWorld: %v", err)
	}
	return w
}

// working reports whether the unit's session of the role runs and was not
// asked to stop, or the unit is halted or paused by the user, its task's
// pause included, so its sessions are not to run.
func working(w *modelcheck.World, unit ids.ItemID, role modelcheck.Role) bool {
	s := w.Snapshot
	of := modelcheck.Session{Role: role, Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}}
	if run, ok := w.Runs[of]; ok && !w.Agent.Runs[run].StopAsked {
		return true
	}
	u := s.Units[unit]
	return core.UserPaused(s, of.Object) || slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == string(flow.HoldHalted)
	})
}

// worker is a unit's session that is to work at a scenario's end.
type worker struct {
	unit ids.ItemID
	role modelcheck.Role
}

// engineerOf and reviewerOf are the engineer and the reviewer of a unit.
func engineerOf(unit ids.ItemID) worker { return worker{unit, modelcheck.RoleEngineer} }
func reviewerOf(unit ids.ItemID) worker { return worker{unit, modelcheck.RoleReview} }

// stopScenario is a scenario of the stop rules over r from w: the sessions'
// starts, stops and runs, the user's controls c, properties 8, 9 and 10, and
// the goal of a settled world where each of workers works, as working says.
func stopScenario(name string, r *core.Rules, w *modelcheck.World, c decidetest.StopControls, budgets map[string]int,
	ceiling int, rows []string, workers ...worker,
) modelcheck.Scenario {
	st := decidetest.Stages(r, decidetest.NextRecheck(r))
	return modelcheck.Scenario{
		Name:       name,
		World:      w,
		Rules:      r,
		Stages:     st,
		Actions:    decidetest.SessionStarts(),
		Sources:    []modelcheck.Source{decidetest.SessionRuns(nil), c.Source()},
		Budgets:    budgets,
		Ceiling:    ceiling,
		Properties: decidetest.StopProperties(st.Next, stopRows...),
		Rows:       rows,
		Goal: func(w *modelcheck.World) bool {
			return decidetest.Settled(w) && !slices.ContainsFunc(workers, func(x worker) bool { return !working(w, x.unit, x.role) })
		},
	}
}

// whenSettled lets the user give a control on a settled world only.
func whenSettled(w *modelcheck.World, _ flow.Control) bool { return decidetest.Settled(w) }

// stopCase is one state of TestModelStopUnit: how many halts and holds the
// user may give and the ceiling, at most 1.2 times the worlds measured.
type stopCase struct {
	state      flow.UnitState
	halt, hold int
	ceiling    int
}

// TestModelStopUnit runs one unit of a task in each state from awaiting a
// plan to approved, and once ended, through the user's halt, hold and
// release over the assembled rules, the user giving each control on a
// settled world. Implementing, the unit's engineer runs and the user may
// halt the unit; in review, its reviewer runs and the user may hold the unit
// and release it: the stopped run ends the reviewer's session and, after the
// release, review's next step starts a new review; in the other states
// the user may do both. An ended unit meets the halt,
// the hold and the request to leave the train, the late row. The task's
// architect runs where the task's own rows would start it: awaiting a plan,
// the unit's plan is handed to it to write, and with the unit ended, the
// task verifies. The halt of a unit that has a plan queues the request for
// a new one, which the task's row 3 hands to its architect.
func TestModelStopUnit(t *testing.T) {
	for _, c := range []stopCase{
		{flow.UnitAwaitingPlan, 1, 1, 28},
		{flow.UnitPlanPending, 1, 1, 46},
		{flow.UnitAwaitingStart, 1, 1, 46},
		{flow.UnitImplementing, 1, 0, 79},
		{flow.UnitInReview, 0, 1, 86},
		{flow.UnitApproved, 1, 1, 46},
		{flow.UnitEnded, 1, 1, 24},
	} {
		t.Run(string(c.state), func(t *testing.T) {
			opts := stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: c.state})
			var workers []worker
			switch c.state {
			case flow.UnitAwaitingPlan:
				opts = append(opts, running(stopArchitect, stopArchitectRun, port.SessionKindArchitect, stopTaskRef)...)
				opts = append(opts, func(s *core.Snapshot) {
					s.Tasks[stopTask].Queue = []core.QueueEntry{
						{No: 1, Origin: flow.OriginWritePlan, Units: []ids.ItemID{stopUnit}, Since: stopT0, Taken: stopArchitectRun},
					}
				})
			case flow.UnitEnded:
				opts = append(opts, running(stopArchitect, stopArchitectRun, port.SessionKindArchitect, stopTaskRef)...)
			case flow.UnitImplementing:
				opts = append(opts, running(stopEngineer, stopEngineerRun, port.SessionKindEngineer, stopUnitRef)...)
				workers = []worker{engineerOf(stopUnit)}
			case flow.UnitInReview:
				opts = append(opts, running(stopReviewer, stopReviewerRun, port.SessionKindReviewer, stopUnitRef)...)
				workers = []worker{reviewerOf(stopUnit)}
			}
			controls := decidetest.StopControls{Halt: []ids.ItemID{stopUnit}, Hold: []ids.ItemID{stopUnit}, When: whenSettled}
			budgets := map[string]int{decidetest.ClassHalt: c.halt, decidetest.ClassHold: c.hold}
			var rows []string
			if c.halt > 0 {
				rows = append(rows, rowHalt)
			}
			if c.hold > 0 {
				rows = append(rows, rowHold, rowHoldReleased, rowReleaseUnit)
			}
			if c.state == flow.UnitEnded {
				controls.Alight = []ids.ItemID{stopUnit}
				budgets[decidetest.ClassAlight] = 1
				rows = []string{rowLateStop}
			}
			switch {
			case c.state == flow.UnitAwaitingPlan:
				rows = append(rows, rowAwaitingPlan)
			case c.state == flow.UnitEnded:
				rows = append(rows, rowVerifying)
			case c.halt > 0:
				rows = append(rows, rowTake)
			}
			sc := stopScenario(fmt.Sprintf("stop a unit %s", c.state), stopRules(t), stopWorld(t, opts...), controls, budgets, c.ceiling, rows, workers...)
			modelcheck.Run(t, sc)
		})
	}
}

// startRecorded returns the world of stopUnit implementing, with an
// awaiting-re-review hold and no session, once the stand-in next step
// recorded the engineer's start; the start is recorded as it is, so the
// re-check is what decides whether it runs.
func startRecorded(t testing.TB) *modelcheck.World {
	t.Helper()
	w := stopWorld(t, stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitImplementing},
		coretest.HoldOf(flow.HoldAwaitingReReview, core.HoldMark{ReReview: true}))...)
	payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement})
	if err != nil {
		t.Fatalf("EncodeSessionBrief: %v", err)
	}
	a := core.Action{
		Kind: core.ActionStartEngineer, Project: stopProject, Object: stopUnitRef, Payload: payload,
		Key: w.Snapshot.NextAdvanceKey(core.ActionStartEngineer, stopUnitRef),
	}
	var out modelcheck.Applied
	if err := w.ApplyNext(core.Next{Object: stopUnitRef, Action: &a, Row: decidetest.RowStandInUnitNext}, &out); err != nil {
		t.Fatalf("ApplyNext: %v", err)
	}
	return w
}

// releaseSettled lets the user release an item on a settled world only and
// give another control at any time.
func releaseSettled(w *modelcheck.World, c flow.Control) bool {
	_, release := c.(flow.ReleaseHold)
	return !release || decidetest.Settled(w)
}

// TestModelStopDuringStart runs a unit implementing whose engineer's start
// is recorded when the user may hold it, once: the start may be executing,
// already done or not yet begun when the hold arrives. The user releases the
// unit on a settled world. The unit also has an awaiting-re-review hold,
// which holds back neither the start nor the engineer's start after the
// release.
func TestModelStopDuringStart(t *testing.T) {
	sc := stopScenario("stop during a start", stopRules(t), startRecorded(t), decidetest.StopControls{Hold: []ids.ItemID{stopUnit}, When: releaseSettled},
		map[string]int{decidetest.ClassHold: 1}, 103, []string{rowHold, rowHoldReleased, rowReleaseUnit}, engineerOf(stopUnit))
	modelcheck.Run(t, sc)
}

// TestModelTaskPause runs a task awaiting its unit, which has no architect
// session, with the unit implementing and its engineer running, through the
// user's hold of the task, once, and its release: the pause stops the
// engineer's run and the engineer starts again after the release.
func TestModelTaskPause(t *testing.T) {
	opts := stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: flow.UnitImplementing})
	opts = append(opts, running(stopEngineer, stopEngineerRun, port.SessionKindEngineer, stopUnitRef)...)
	sc := stopScenario("pause a task", stopRules(t), stopWorld(t, opts...),
		decidetest.StopControls{Hold: []ids.ItemID{stopTask}, When: whenSettled}, map[string]int{decidetest.ClassHold: 1}, 39,
		[]string{rowHoldTask, rowReleaseTask, rowTaskHold}, engineerOf(stopUnit))
	modelcheck.Run(t, sc)
}

// quiet lets the user give a control on a settled world in which no run asked
// to stop is still running.
func quiet(w *modelcheck.World, _ flow.Control) bool {
	if !decidetest.Settled(w) {
		return false
	}
	for _, run := range w.Runs {
		if w.Agent.Runs[run].StopAsked {
			return false
		}
	}
	return true
}

// orderCase is one scenario of TestModelStopOrder.
type orderCase struct {
	name    string
	state   flow.UnitState
	when    func(*modelcheck.World, flow.Control) bool
	ceiling int
}

// TestModelStopOrder checks property 5 on the orders of the user's holds and
// releases of a unit and its task, at most two holds. Implementing, with the
// engineer running, the user gives a control on a quiet world, and the
// inputs that differ in order are the run's end, the results of the actions
// and the ledger's changes; awaiting its start, with no session, the user
// gives a control at any time, one at a time, and the controls and the
// ledger's changes differ in order.
func TestModelStopOrder(t *testing.T) {
	for _, c := range []orderCase{
		{"engineer running", flow.UnitImplementing, quiet, 279},
		{"no session", flow.UnitAwaitingStart, nil, 207},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := stopUnits(map[ids.ItemID]flow.UnitState{stopUnit: c.state})
			var workers []worker
			if c.state == flow.UnitImplementing {
				opts = append(opts, running(stopEngineer, stopEngineerRun, port.SessionKindEngineer, stopUnitRef)...)
				workers = []worker{engineerOf(stopUnit)}
			}
			sc := stopScenario("orders of holds and releases, "+c.name, stopRules(t), stopWorld(t, opts...),
				decidetest.StopControls{Hold: []ids.ItemID{stopUnit, stopTask}, When: c.when}, map[string]int{decidetest.ClassHold: 2},
				c.ceiling, []string{rowHold, rowHoldReleased, rowReleaseUnit, rowHoldTask, rowReleaseTask, rowTaskHold}, workers...)
			sc.Order = &modelcheck.Order{}
			modelcheck.Run(t, sc)
		})
	}
}
