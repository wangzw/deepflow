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
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	planProject       ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
	planTask          ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	unitA             ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e03"
	unitB             ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e04"
	unitC             ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e05"
	plansArchitect    ids.SessionID = "0190a0b2-0000-7000-8000-000000000e06"
	plansArchitectRun ids.RunID     = "0190a0b2-0000-7000-8000-000000000e07"
	returnedRun       ids.RunID     = "0190a0b2-0000-7000-8000-000000000e08"
	returnedLater     ids.RunID     = "0190a0b2-0000-7000-8000-000000000e09"
)

var (
	planT0     = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	projectRef = core.ObjectRef{Kind: core.ObjectProject}
)

// The rows the plan scenarios must name.
const (
	rowSubmitted = "design-flow#各状态通用的规定|交回新计划"
	rowWithdrawn = "design-flow#各状态通用的规定|收回计划"
	rowTaskPlans = "design-flow#任务的判定表|新增、修改或撤销单元，交回计划"
	rowCollated  = "design-flow#任务的判定表|对照计划的结论"
	rowStopped   = "design-flow#任务的判定表|已经停下"
	rowDuring    = "design-flow#任务的判定表|对照期间批里的单元撤销、计划收回，或写明按原计划继续"
	rowQueue     = "design-flow#任务的判定表|每个项目有一个调度的队列"
	rowQueued    = "design-flow#单元的下一步|所在的一批还没有对照"
	rowFailed    = "design-flow#单元的下一步|所在的一批没有通过"
)

// planFixture is the world a plan scenario starts from: the task, waiting for
// its units, with a current interface list, and its units, each with a
// pending first plan version, in the batches, numbered from 1, the first
// returned by returnedRun and the second by returnedLater. Collating batches
// wait in one collation entry each, numbered like the batch. With
// architectRunning the task's architect has a run in progress.
type planFixture struct {
	units            []ids.ItemID
	batches          [][]ids.ItemID
	collating        bool
	architectRunning bool
}

func (f planFixture) snapshot() *core.Snapshot {
	versions := func(at time.Time, file string) []port.PlanVersion {
		return []port.PlanVersion{{
			Version: 1, CopyPath: ".workflow/versions/" + file, Digest: file, NeedsWorktree: true, ChangesCode: true,
			State: port.PlanVersionStatePending, RegisteredAt: at,
		}}
	}
	opts := []coretest.Option{coretest.WithTask(planTask, flow.TaskAwaitingUnits, func(t *core.TaskView) {
		t.Ledger.Units = nil
		for _, u := range f.units {
			t.Ledger.Units = append(t.Ledger.Units, port.ItemInfo{ID: u, Kind: port.ItemKindUnit, Project: planProject, Task: planTask, Status: port.StatusRegistered})
		}
		t.Ledger.Versions = []port.PlanVersion{{Version: 1, CopyPath: ".workflow/versions/list", Digest: "list", State: port.PlanVersionStateCurrent}}
		t.Ledger.Current = 1
		if f.architectRunning {
			t.Run = flow.RunRunning
		}
	})}
	for i, u := range f.units {
		at := planT0.Add(time.Duration(i-len(f.units)) * time.Minute)
		opts = append(opts, coretest.WithUnit(u, flow.UnitPlanPending, coretest.OfTask(planTask), func(v *core.UnitView) {
			v.Ledger.Versions = versions(at, string(u))
		}))
	}
	stage := flow.BatchValidating
	if f.collating {
		stage = flow.BatchCollating
	}
	for i, members := range f.batches {
		b := core.Batch{No: int64(i + 1), Task: planTask, Stage: stage, Since: planT0.Add(-time.Minute), Run: []ids.RunID{returnedRun, returnedLater}[i]}
		for _, u := range members {
			b.Members = append(b.Members, flow.BatchUnit{Unit: u, Version: 1})
			b.Notes = append(b.Notes, core.MemberNote{Unit: u})
		}
		opts = append(opts, coretest.WithBatch(b))
		if f.collating {
			opts = append(opts, coretest.WithDispatcherEntry(core.DispatcherEntry{
				No: b.No, Kind: flow.DispatcherCollation, Since: b.Since, Batches: []int64{b.No},
			}))
		}
	}
	if f.architectRunning {
		opts = append(opts,
			coretest.WithSession(plansArchitect, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(planTask)}),
			coretest.WithSessionRun(plansArchitect, plansArchitectRun))
	}
	opts = append(opts, coretest.WithProjectView(func(p *core.ProjectView) {
		p.Policy.Loops.ActionRetries, p.Policy.Loops.InvalidResults = 3, 3
	}))
	return coretest.NewSnapshot(planProject, planT0, opts...)
}

// planStages returns the rules of decide.Rules with the stand-ins and the
// stages over them: the preparation of the plan scenarios and the stand-in
// re-check.
func planStages(t *testing.T) (*core.Rules, modelcheck.Stages) {
	t.Helper()
	r, err := decide.Rules()
	if err != nil {
		t.Fatal(err)
	}
	if err := decidetest.StandIns(r); err != nil {
		t.Fatal(err)
	}
	st := decidetest.Stages(r, decidetest.NextRecheck(r))
	st.Prepare = decidetest.Prepare(r)
	return r, st
}

// world returns the fixture's world with the project's next step applied, as
// the processing that formed the batches, or the latest one that decided the
// queue, applied it.
func (f planFixture) world(t *testing.T, st modelcheck.Stages) *modelcheck.World {
	t.Helper()
	w, err := modelcheck.NewWorld(f.snapshot(), ledgermodel.New())
	if err != nil {
		t.Fatal(err)
	}
	n, ok, err := st.Next(w.Snapshot, projectRef)
	if err != nil || !ok {
		t.Fatalf("the project's next step: %v, %v", ok, err)
	}
	var out modelcheck.Applied
	if err := w.ApplyNext(n, &out); err != nil {
		t.Fatal(err)
	}
	return w
}

func architectResult(edit func(*kinds.ArchitectResult)) *kinds.ArchitectResult {
	a := &kinds.ArchitectResult{
		Envelope:   kinds.Envelope{Kind: kinds.KindArchitectResult},
		Conclusion: kinds.Conclusion{Matter: "plans", Outcome: kinds.OutcomeChangePlan},
	}
	edit(a)
	return a
}

// planScenario is one plan scenario with its tier's ceiling and what its
// search measures, as design-flow "算法保持的性质和验证" states it: the
// states of a complete search, or the depth at which a search truncated at
// its ceiling stops.
type planScenario struct {
	name     string
	fixture  planFixture
	results  []*kinds.ArchitectResult
	verdicts decidetest.Verdicts
	budgets  map[string]int
	rows     []string
	ceiling  int
	states   int
	depth    int
}

// newPlanA is the architect's result returning a new plan for unitA.
var newPlanA = architectResult(func(a *kinds.ArchitectResult) {
	a.Plans = []kinds.PlanFile{{Unit: unitA, Path: "plans/a.md", Worktree: true, Code: true}}
})

// The plan scenarios here: a batch of two units goes to a dispatcher session
// and back, with the architect returning a new plan meanwhile, which the
// deep tier runs and the planted defects start from; and two units that
// wait on each other, which the gate runs. The ceilings are 1.2 times the
// states measured.
var (
	roundTrip = planScenario{
		name:     "a batch and the dispatcher session",
		fixture:  planFixture{units: []ids.ItemID{unitA, unitB}, batches: [][]ids.ItemID{{unitA, unitB}}, collating: true, architectRunning: true},
		results:  []*kinds.ArchitectResult{newPlanA},
		verdicts: decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart, kinds.PlanConclusionConflict}},
		rows:     []string{rowSubmitted, rowTaskPlans, rowCollated, rowQueue, rowQueued, rowFailed},
		ceiling:  7_128,
		states:   5_940,
	}
	mutualWaits = planScenario{
		name:     "two units that wait on each other",
		fixture:  planFixture{units: []ids.ItemID{unitA, unitB}, batches: [][]ids.ItemID{{unitA, unitB}}, collating: true},
		verdicts: decidetest.Verdicts{Conclusions: []kinds.PlanConclusion{kinds.PlanConclusionStart, kinds.PlanConclusionWait}},
		rows:     []string{rowCollated, rowQueue, rowFailed},
		ceiling:  120,
		states:   100,
	}
)

func (p planScenario) scenario(t *testing.T) modelcheck.Scenario {
	t.Helper()
	r, st := planStages(t)
	return modelcheck.Scenario{
		Name:       p.name,
		World:      p.fixture.world(t, st),
		Rules:      r,
		Stages:     st,
		Actions:    decidetest.SessionStarts(),
		Sources:    []modelcheck.Source{decidetest.PlanRuns(p.results, p.verdicts)},
		Budgets:    maps.Clone(p.budgets),
		Ceiling:    p.ceiling,
		Properties: []modelcheck.Property{decidetest.Property25()},
		Goal:       decidetest.PlansSettled,
		Rows:       p.rows,
	}
}

// runPlans runs each plan scenario through the rules of decide.Rules,
// requires its search to reach the states the scenario measured, and logs
// its states and wall time.
func runPlans(t *testing.T, scenarios ...planScenario) {
	t.Helper()
	for _, p := range scenarios {
		t.Run(p.name, func(t *testing.T) {
			start := time.Now()
			st := modelcheck.Run(t, p.scenario(t))
			t.Logf("%s: %d states in %s", p.name, st.States, time.Since(start))
			if st.States != p.states {
				t.Errorf("%s: %d states, want the %d measured", p.name, st.States, p.states)
			}
		})
	}
}

// TestModelPlansQuick runs the plan scenario of the gate, two units that
// wait on each other, through the rules of decide.Rules (design-flow
// "计划的生效", "算法保持的性质和验证").
func TestModelPlansQuick(t *testing.T) {
	runPlans(t, mutualWaits)
}

// plansFailures is a testing.TB that keeps the errors reported to it.
type plansFailures struct {
	testing.TB
	errs []string
}

func (f *plansFailures) Errorf(format string, args ...any) {
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
}

// TestModelPlansCatchPlantedDefects runs the round trip with a defect planted
// in its stages for property 25 and requires the run to report it within
// plantedStates states: the next step starts a waiting collation while
// another runs; and the conclusion of a collation leaves its entry running,
// so the session is resumed after its end was recorded.
func TestModelPlansCatchPlantedDefects(t *testing.T) {
	const plantedStates = 30
	for _, tc := range []struct {
		name  string
		plant func(*modelcheck.Stages)
		want  string
	}{
		{"second collation", func(st *modelcheck.Stages) {
			next := st.Next
			st.Next = func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
				if o.Kind != core.ObjectProject || s.ProjectView.Advancing != nil {
					return next(s, o)
				}
				c := *s
				c.ProjectView.DispatcherRun = ""
				c.ProjectView.DispatcherQueue = slices.DeleteFunc(slices.Clone(s.ProjectView.DispatcherQueue), func(e core.DispatcherEntry) bool { return e.Running })
				c.Sessions = maps.Clone(s.Sessions)
				maps.DeleteFunc(c.Sessions, func(_ ids.SessionID, v *core.SessionView) bool { return v.Role == port.SessionKindDispatcher })
				return next(&c, o)
			}
		}, "property 25: the dispatcher queue has the entries"},
		{"conclusion handled twice", func(st *modelcheck.Stages) {
			register := st.Register
			st.Register = func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
				p, err := register(s, in, r)
				if err == nil && p.Row == rowCollated {
					p.Flow = slices.DeleteFunc(slices.Clone(p.Flow), func(f core.FlowWrite) bool {
						d, ok := f.(core.DispatcherWrite)
						return ok && d.Settled
					})
				}
				return p, err
			}
		}, "after its end was recorded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := roundTrip.scenario(t)
			tc.plant(&sc.Stages)
			sc.Rows = nil
			f := &plansFailures{TB: t}
			st := modelcheck.Run(f, sc)
			if len(f.errs) != 1 || !strings.Contains(f.errs[0], tc.want) {
				t.Fatalf("reported %q, want one failure with %q", f.errs, tc.want)
			}
			if st.States >= plantedStates {
				t.Errorf("found after %d states, want fewer than %d", st.States, plantedStates)
			}
			t.Log(f.errs[0])
		})
	}
}
