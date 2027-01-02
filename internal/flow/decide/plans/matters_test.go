package plans

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	taskrules "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// withQueue puts entries into the task's architect queue.
func withQueue(entries ...core.QueueEntry) coretest.Option {
	return func(s *core.Snapshot) { s.Tasks[task].Queue = entries }
}

// concludeOn returns the plan of the architect's conclusion c on entry, which
// the run took, through the rules of this package and of the task: the
// task's dispatcher on the cell of 对交办的事的结论 of the state of the
// entry's first unit. The result keeps the plans of keep.
func concludeOn(t *testing.T, s *core.Snapshot, entry core.QueueEntry, c kinds.Conclusion, keep ...ids.ItemID) (core.Plan, core.Input) {
	t.Helper()
	r := &core.Rules{}
	if err := Register(r); err != nil {
		t.Fatal(err)
	}
	if err := taskrules.Register(r); err != nil {
		t.Fatal(err)
	}
	c.Matter = taskrules.MatterID(entry)
	in := coretest.Run(project, now, run, architect, "", &kinds.ArchitectResult{
		Envelope: kinds.Envelope{Kind: kinds.KindArchitectResult}, Conclusion: c, KeepPlans: keep,
	})
	state, err := s.UnitState(entry.Units[0])
	if err != nil {
		t.Fatal(err)
	}
	e, ok := r.Units.Lookup("对交办的事的结论", state)
	if !ok {
		t.Fatalf("no rule for the conclusion in %s", state)
	}
	p := e.Rule(s, in, unitRef(entry.Units[0]))
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	return p, in
}

// TestRegisterMatters checks that Register adds the matters of plans that do
// not take effect, each with the row that holds it in design-flow "交给
// architect 的事和它的结论" and the outcomes the row lists.
func TestRegisterMatters(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatal(err)
	}
	_, section, _ := strings.Cut(string(data), "\n### 交给 architect 的事和它的结论\n")
	section, _, _ = strings.Cut(section, "\n### ")
	r := &core.Rules{}
	if err := Register(r); err != nil {
		t.Fatal(err)
	}
	for _, m := range []struct {
		origin   flow.QueueOrigin
		cell     string
		outcomes []kinds.Outcome
	}{
		{
			flow.OriginPlanCheckFailed, "校验不通过，缺依赖，对照的材料不够，依赖因成环没有登记",
			[]kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeWithdrawPlan, kinds.OutcomeCancel, kinds.OutcomeKeepPlan},
		},
		{
			flow.OriginDefinitionConflict, "定义冲突",
			[]kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeOtherChanged, kinds.OutcomeWithdrawPlan, kinds.OutcomeKeepPlan},
		},
		{
			flow.OriginEndedWithOpenPlan, "单元已经结束，而它还有没生效、没对照完或没重审完的新计划，或还要返工",
			[]kinds.Outcome{kinds.OutcomeAddUnits, kinds.OutcomeNotNeeded},
		},
	} {
		e, ok := r.Matters.Lookup(m.origin)
		if !ok || e.Row != "design-flow#交给 architect 的事和它的结论|"+m.cell || !slices.Equal(e.Outcomes, m.outcomes) {
			t.Errorf("%s: entry %+v, %v, want row %q with %v", m.origin, e, ok, m.cell, m.outcomes)
		}
		if !strings.Contains(section, "\n| "+m.cell+" |") {
			t.Errorf("%s: %q is not a row of the design", m.origin, m.cell)
		}
	}
}

// TestMatterConcluded checks the conclusions on entries of origin
// plan-check-failed and definition-conflict: the dispatcher takes the entry
// out and gives ConcludeMatter's writes, so a unit the result keeps on its
// plan has its halt released; a conclusion on an ended unit's open plan
// changes nothing.
func TestMatterConcluded(t *testing.T) {
	current := versions(version(1, port.PlanVersionStateCurrent, hour(1)))
	halted := held("h-halt", flow.HoldHalted, core.HaltAwaiting{AfterPlan: 1}.Change(), hour(2), "")
	for _, tc := range []struct {
		origin  flow.QueueOrigin
		outcome kinds.Outcome
		row     string
	}{
		{flow.OriginPlanCheckFailed, kinds.OutcomeKeepPlan, "校验不通过，缺依赖，对照的材料不够，依赖因成环没有登记"},
		{flow.OriginDefinitionConflict, kinds.OutcomeKeepPlan, "定义冲突"},
	} {
		t.Run(string(tc.origin), func(t *testing.T) {
			entry := core.QueueEntry{No: 9, Origin: tc.origin, Units: []ids.ItemID{unitA}, Since: hour(3), Taken: run}
			s := architectWorld(coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), current, halted), withQueue(entry))
			p, in := concludeOn(t, s, entry, kinds.Conclusion{Outcome: tc.outcome}, unitA)
			if p.Row != "design-flow#交给 architect 的事和它的结论|"+tc.row || p.Verdict != core.VerdictApply {
				t.Fatalf("plan is %s of %q (%+v)", p.Verdict, p.Row, p.Stall)
			}
			if !slices.Contains(p.Ledger, release("h-halt", reasonContinue)) {
				t.Errorf("ledger writes %+v, want the halt released", p.Ledger)
			}
			ledger, flows, _ := ConcludeMatter(s, in, entry)
			for _, w := range ledger {
				if !slices.Contains(p.Ledger, w) {
					t.Errorf("ledger writes %+v lack %+v", p.Ledger, w)
				}
			}
			if len(flows) > len(p.Flow) {
				t.Errorf("flow writes %+v lack ConcludeMatter's %+v", p.Flow, flows)
			}
		})
	}

	r := &core.Rules{}
	if err := Register(r); err != nil {
		t.Fatal(err)
	}
	e, _ := r.Matters.Lookup(flow.OriginEndedWithOpenPlan)
	if e.Rule == nil {
		t.Fatal("ended-with-open-plan has no rule")
	}
	entry := core.QueueEntry{No: 9, Origin: flow.OriginEndedWithOpenPlan, Units: []ids.ItemID{unitA}, Since: hour(3), Taken: run}
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(task), current), withQueue(entry))
	if p := e.Rule(s, anyInput(), task, entry, kinds.Conclusion{Outcome: kinds.OutcomeNotNeeded}); len(p.Ledger)+len(p.Flow)+len(p.Bound)+len(p.Actions) != 0 {
		t.Errorf("not_needed on an ended unit's open plan writes %+v", p)
	}
}
