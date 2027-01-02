package decide_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	mProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000009500"
	mTask    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000095a0"
	mUnitA   ids.ItemID    = "0190a0b2-0000-7000-8000-0000000095a1"
	mUnitB   ids.ItemID    = "0190a0b2-0000-7000-8000-0000000095a2"
	mTarget                = "main"

	mEngineer    ids.SessionID = "0190a0b2-0000-7000-8000-0000000095d1"
	mEngineerRun ids.RunID     = "0190a0b2-0000-7000-8000-0000000095d2"
)

var mT0 = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// The rows of the unit's start, worktree and submission check the scenarios
// name, written like core.Plan.Row.
const (
	uwRowNext          = "design-flow#单元的下一步|"
	uwRowConditions    = uwRowNext + "开工的条件不齐"
	uwRowPrepareBefore = uwRowNext + "条件齐备，需要 worktree，没有备好或要重新建立"
	uwRowStart         = uwRowNext + "条件齐备，worktree 已备好或不需要"
	uwRowPrepareInRun  = uwRowNext + "需要 worktree 而没有"
	uwRowNewPlan       = uwRowNext + "新计划还没有交给 engineer"
	uwRowCheck         = uwRowNext + "engineer 交回了可以送审或报告，或 architect 驳回了退回的全部问题，还没有核对"
	uwRowHandOver      = uwRowNext + "有要交给 engineer 的事"
	uwRowLook          = uwRowNext + "有下次查看的时刻，还没有到"
	uwRowReadyBefore   = "design-flow#待开工|worktree 备好"
	uwRowReadyInRun    = "design-flow#实施中|worktree 备好"
	uwRowNeedWorktree  = "design-flow#实施中|需要 worktree"
	uwRowReturned      = "design-flow#实施中|可以送审或报告"
	uwRowChecked       = "design-flow#实施中|送审核对的结果"
	uwRowMet           = "design-flow#各状态通用的规定|依赖或等待变为满足"
	uwRowUnmet         = "design-flow#各状态通用的规定|依赖或等待不再满足"
)

// unitworkStandIn returns the row of a stand-in rule, written like core.Plan.Row.
func unitworkStandIn(name string) string { return "design-flow#stand-in|" + name }

// unitworkReplies is the first cell of the row the replies a valid result
// carries reach; unitworkPlanLimits the task's cell of a plan-limiting
// dependency of one of its units that became met.
const (
	unitworkReplies    core.TableInput = "用户的话和对它的答复"
	unitworkPlanLimits core.TableInput = "名下单元限制写计划的依赖满足"
)

// unitWorkRules returns decide.Rules() with stand-ins for the cells and
// states the scenarios reach that no registered rule holds: the replies a
// valid result carries change nothing on a unit implementing, a plan-limiting
// dependency met changes nothing on a task waiting for its units, and such a
// task waits. Each is added only while r has no rule there.
func unitWorkRules(t *testing.T) *core.Rules {
	t.Helper()
	r, err := decide.Rules()
	unitworkMust(t, err)
	apply := func(row string) core.RegisterRule {
		return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
			return core.Plan{Row: row, Verdict: core.VerdictApply}
		}
	}
	if _, ok := r.Units.Lookup(unitworkReplies, flow.UnitImplementing); !ok {
		reply := unitworkStandIn("replies")
		unitworkMust(t, r.Units.Add(unitworkReplies, flow.UnitImplementing, core.WhereOwn, reply, apply(reply)))
	}
	if _, ok := r.Tasks.Lookup(unitworkPlanLimits, flow.TaskAwaitingUnits); !ok {
		limits := unitworkStandIn("plan limits")
		unitworkMust(t, r.Tasks.Add(unitworkPlanLimits, flow.TaskAwaitingUnits, core.WhereOwn, limits, apply(limits)))
	}
	if len(r.TaskNext.Rows(flow.TaskAwaitingUnits)) == 0 {
		unitworkMust(t, r.TaskNext.Add(flow.TaskAwaitingUnits, 1, unitworkStandIn("task"), func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
			return core.Next{Object: o, Wait: "units", Row: unitworkStandIn("task")}, true
		}))
	}
	return r
}

// unitworkStages returns the engine's stages over r, the re-check before a
// session start being sessions.Recheck.
func unitworkStages(r *core.Rules) modelcheck.Stages {
	return decidetest.Stages(r, func(s *core.Snapshot, a core.Action) (bool, error) { return sessions.Recheck(r, s, a) })
}

func unitworkMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// unitworkTask adds the task with the target branch, holding the units of
// the snapshot with their ledger status; it goes after the units' options.
func unitworkTask() coretest.Option {
	return func(s *core.Snapshot) {
		coretest.WithTask(mTask, flow.TaskAwaitingUnits, func(tv *core.TaskView) {
			tv.Ledger.TargetBranch = mTarget
			tv.Ledger.Units = nil
			for _, id := range slices.Sorted(maps.Keys(s.Units)) {
				u := s.Units[id]
				tv.Ledger.Units = append(tv.Ledger.Units, port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: mProject, Task: mTask, Status: u.Ledger.Status})
			}
		})(s)
	}
}

// plan sets the needs of the unit's current plan.
func plan(needsWorktree, changesCode bool) coretest.UnitEdit {
	return func(u *core.UnitView) {
		for i := range u.Ledger.Versions {
			u.Ledger.Versions[i].NeedsWorktree, u.Ledger.Versions[i].ChangesCode = needsWorktree, changesCode
		}
	}
}

func places(n int) coretest.Option {
	return coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Engineers = n })
}

// unitworkEngineer gives the unit an engineer session handed plan version v
// and a run of it in progress.
func unitworkEngineer(unit ids.ItemID, session ids.SessionID, run ids.RunID, v int) []coretest.Option {
	return []coretest.Option{
		coretest.WithSession(session, port.SessionKindEngineer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)},
			func(s *core.SessionView) { s.PlanVersion = v }),
		coretest.WithSessionRun(session, run),
	}
}

// noneUnfinished reports whether every recorded action has finished.
func noneUnfinished(w *modelcheck.World) bool {
	return !slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished })
}

// inState reports whether every unit of the world's project is in one of
// states and no recorded action is unfinished.
func inState(states ...flow.UnitState) func(*modelcheck.World) bool {
	return func(w *modelcheck.World) bool {
		if !noneUnfinished(w) {
			return false
		}
		for id, u := range w.Snapshot.Units {
			if u.Ledger.Project != w.Snapshot.Project {
				continue
			}
			st, err := w.Snapshot.UnitState(id)
			if err != nil || !slices.Contains(states, st) {
				return false
			}
		}
		return true
	}
}

// unitIn reports whether unit is in state and no recorded action is
// unfinished.
func unitIn(unit ids.ItemID, state flow.UnitState) func(*modelcheck.World) bool {
	return func(w *modelcheck.World) bool {
		st, err := w.Snapshot.UnitState(unit)
		return err == nil && st == state && noneUnfinished(w)
	}
}

// returns gives an engineer's return: commits for a unit whose current plan
// changes code, a report otherwise.
func returns(w *modelcheck.World, unit ids.ItemID) []kinds.Result {
	u := w.Snapshot.Units[unit]
	for _, v := range u.Ledger.Versions {
		if v.Version == u.Ledger.Current && v.ChangesCode {
			return []kinds.Result{decidetest.Submit()}
		}
	}
	return []kinds.Result{decidetest.Report()}
}

// unitworkSettled returns the world of snap with the next step of each of its
// units and tasks applied, worked out on one snapshot and applied in order as
// the engine's pass over a project does.
func unitworkSettled(t *testing.T, st modelcheck.Stages, snap *core.Snapshot) *modelcheck.World {
	t.Helper()
	w, err := modelcheck.NewWorld(snap, ledgermodel.New())
	unitworkMust(t, err)
	s := w.Clone().Snapshot
	var objs []core.ObjectRef
	for _, id := range slices.Sorted(maps.Keys(s.Units)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)})
	}
	for _, id := range slices.Sorted(maps.Keys(s.Tasks)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectTask, ID: string(id)})
	}
	for _, o := range objs {
		n, ok, err := st.Next(s, o)
		unitworkMust(t, err)
		if ok {
			var out modelcheck.Applied
			unitworkMust(t, w.ApplyNext(n, &out))
		}
	}
	return w
}

// heldAtLimit reports whether every unit of the world's project has an
// unreleased hold and an entry in its task's queue, and no recorded action is
// unfinished.
func heldAtLimit(w *modelcheck.World) bool {
	if !noneUnfinished(w) {
		return false
	}
	for _, u := range w.Snapshot.Units {
		tv := w.Snapshot.Tasks[u.Ledger.Task]
		if !slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool { return h.ReleasedAt == nil }) || tv == nil || len(tv.Queue) == 0 {
			return false
		}
	}
	return true
}

// asksWorktree gives a report unit's engineer without a worktree a request
// for one or a report, and commits once the worktree is asked for.
func asksWorktree(w *modelcheck.World, unit ids.ItemID) []kinds.Result {
	u := w.Snapshot.Units[unit]
	if u.Flow.Worktree == nil {
		return []kinds.Result{decidetest.NeedWorktree(kinds.WorktreeModeCode), decidetest.Report()}
	}
	return []kinds.Result{decidetest.Submit()}
}

// unitworkCase is a scenario of the unit's start, worktree and submission
// check and the states it reaches, as measured; its ceiling is 1.2 times
// that.
type unitworkCase struct {
	name   string
	states int
	build  func(t *testing.T) modelcheck.Scenario
}

// unitworkSpec builds a scenario over unitWorkRules from snap, settled first:
// the engineers' valid results are what results gives for their units.
// Some explored world must meet each of reach, or the test fails once the
// scenario has run.
type unitworkSpec struct {
	snap    *core.Snapshot
	results func(*modelcheck.World, ids.ItemID) []kinds.Result
	sources []modelcheck.Source
	budgets map[string]int
	goal    func(*modelcheck.World) bool
	rows    []string
	reach   []unitworkReach
}

// unitworkReach is a world a scenario must reach, described by name.
type unitworkReach struct {
	name string
	in   func(*modelcheck.World) bool
}

func (sp unitworkSpec) build(name string) func(t *testing.T) modelcheck.Scenario {
	return func(t *testing.T) modelcheck.Scenario {
		r := unitWorkRules(t)
		st := unitworkStages(r)
		sc := modelcheck.Scenario{
			Name:    name,
			World:   unitworkSettled(t, st, sp.snap),
			Rules:   r,
			Stages:  st,
			Actions: decidetest.UnitWork(),
			Sources: append([]modelcheck.Source{decidetest.SessionRuns(decidetest.EngineerResults(sp.results))}, sp.sources...),
			Budgets: sp.budgets,
			Goal:    sp.goal,
			Rows:    sp.rows,
		}
		for _, rc := range sp.reach {
			seen := false
			sc.Properties = append(sc.Properties, modelcheck.Property{Name: "reaches " + rc.name, State: func(w *modelcheck.World) error {
				seen = seen || rc.in(w)
				return nil
			}})
			t.Cleanup(func() {
				if !seen {
					t.Errorf("%s: no explored world where %s", name, rc.name)
				}
			})
		}
		return sc
	}
}

// runUnitwork runs each case with the agreement check on or off and checks
// the states it reaches against the count measured.
func runUnitwork(t *testing.T, cases []unitworkCase, agreement bool) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sc := c.build(t)
			sc.Ceiling, sc.NoAgreement = c.states*6/5, !agreement
			if st := modelcheck.Run(t, sc); st.States != c.states {
				t.Errorf("%s: %d states, want the %d measured", c.name, st.States, c.states)
			}
		})
	}
}

// unitworkGate returns the single-unit scenarios of the unit's start,
// worktree and submission check. Without the agreement check they take
// about 0.8 seconds together with -race (measured alone).
func unitworkGate(t *testing.T) []unitworkCase {
	t.Helper()
	unitB := core.ObjectRef{Kind: core.ObjectUnit, ID: string(mUnitB)}
	limit := coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.SubmissionCheckFailures = 2 })
	newPlanNeedsWorktree := func(u *core.UnitView) {
		u.Ledger.Current = 2
		u.Ledger.Versions = []port.PlanVersion{
			{Version: 1, State: port.PlanVersionStateInvalidated},
			{Version: 2, State: port.PlanVersionStateCurrent, NeedsWorktree: true, ChangesCode: true},
		}
		u.Flow.Engine.HandedPlanVersion = 1
	}
	return []unitworkCase{
		{"check failing to the limit", 117, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, places(1), limit,
				coretest.WithUnit(mUnitB, flow.UnitAwaitingStart, coretest.OfTask(mTask), plan(true, true)), unitworkTask()),
			results: returns,
			budgets: map[string]int{decidetest.ClassCheckFailed: 2},
			goal:    func(w *modelcheck.World) bool { return inState(flow.UnitInReview)(w) || heldAtLimit(w) },
			rows:    []string{uwRowReadyBefore, uwRowStart, uwRowReturned, uwRowCheck, uwRowChecked},
		}.build("check failing to the limit")},
		{"worktree asked for mid-implementation", 53, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, places(1),
				coretest.WithUnit(mUnitB, flow.UnitImplementing, coretest.OfTask(mTask), plan(false, false), coretest.WithRun(flow.RunRunning)),
				coretest.WithSession(mEngineer, port.SessionKindEngineer, unitB, func(v *core.SessionView) { v.PlanVersion = 1 }),
				coretest.WithSessionRun(mEngineer, mEngineerRun), unitworkTask()),
			results: asksWorktree,
			goal:    inState(flow.UnitInReview),
			rows:    []string{uwRowNeedWorktree, uwRowPrepareInRun, uwRowReadyInRun, uwRowReturned, uwRowCheck, uwRowChecked},
		}.build("worktree asked for mid-implementation")},
		{"a new plan needs a worktree", 49, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, append(unitworkEngineer(mUnitB, mEngineer, mEngineerRun, 1), places(1),
				coretest.WithUnit(mUnitB, flow.UnitImplementing, coretest.OfTask(mTask), newPlanNeedsWorktree, coretest.WithRun(flow.RunRunning)),
				unitworkTask())...),
			results: returns,
			goal:    inState(flow.UnitInReview),
			rows:    []string{uwRowPrepareInRun, uwRowReadyInRun, uwRowNewPlan, uwRowReturned, uwRowCheck, uwRowChecked},
		}.build("a new plan needs a worktree")},
		{"engine check failing", 70, engineCheckFailing},
	}
}

// engineCheckFailing is the engine's own check after the architect rejects
// every issue of the review's return, from the start of the review
// scenarios' engine check with the unit's worktree started at the base of
// its submission: the check passes and approves the submission, or fails
// once and is handed to the engineer, whose commits are checked and go to
// review.
func engineCheckFailing(t *testing.T) modelcheck.Scenario {
	sp := engineCheckSpec(t, "engine check failing", true, 0)
	sp.world.Snapshot.Units[unit].Flow.Worktree = &core.WorktreeRecord{
		Needed: true, ChangesCode: true, Ready: true, StartCommit: base, Path: "worktree", Branch: "unit/work",
	}
	architect := sp.results
	sp.results = func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
		if s.Role == modelcheck.RoleEngineer && state == flow.UnitImplementing {
			return []kinds.Result{decidetest.Submit()}
		}
		return architect(w, s, state)
	}
	sp.budgets = map[string]int{decidetest.ClassCheckFailed: 1}
	sp.rows = []string{uwRowCheck, uwRowChecked, uwRowHandOver, uwRowReturned}
	sc, _ := scenario(t, sp)
	sc.Actions[core.ActionCheckSubmission] = decidetest.UnitWork()[core.ActionCheckSubmission]
	return sc
}

// TestModelUnitWork runs the single-unit scenarios of the unit's start,
// worktree and submission check without the agreement check, which the
// deep tier runs on them.
func TestModelUnitWork(t *testing.T) {
	runUnitwork(t, unitworkGate(t), false)
}

// TestModelUnitWorkCatchesPlantedDefect runs the check failing to the limit
// with a defect planted in its registration: the row 实施中|可以送审或报告
// judges a return on the spot by the plan version its session shows, also
// while the start that began the run is unfinished. It requires property 7
// to fail with a shortest trace of plantedSteps steps: a valid return is
// dropped, the engineer is not resumed and the unit stays implementing.
func TestModelUnitWorkCatchesPlantedDefect(t *testing.T) {
	const plantedSteps = 10
	c := unitworkGate(t)[0]
	sc := c.build(t)
	register := sc.Stages.Register
	sc.Stages.Register = func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
		p, err := register(s, in, r)
		run, isRun := in.Payload.(core.RunInput)
		u := s.Units[ids.ItemID(r.Object.ID)]
		if err != nil || p.Row != uwRowReturned || !isRun || u == nil {
			return p, err
		}
		if v := s.Sessions[run.Session]; v == nil || v.PlanVersion != u.Ledger.Current {
			p.Flow = slices.DeleteFunc(slices.Clone(p.Flow), func(f core.FlowWrite) bool {
				_, ok := f.(core.EngineRecordWrite)
				return ok
			})
		}
		return p, nil
	}
	sc.Ceiling, sc.NoAgreement, sc.Rows = c.states*6/5, true, nil
	f := &failures{TB: t}
	modelcheck.Run(f, sc)
	trace := fmt.Sprintf("shortest trace, %d steps:", plantedSteps)
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], "property 7") || !strings.Contains(f.errs[0], trace) {
		t.Fatalf("reported %q, want one failure of property 7 with %q", f.errs, trace)
	}
	t.Log(f.errs[0])
}
