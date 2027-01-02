package plans

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000e3")
	newUnit   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d8")
)

// architectWorld is a snapshot whose task has an architect session, with the options added.
func architectWorld(opts ...coretest.Option) *core.Snapshot {
	base := []coretest.Option{
		coretest.WithSession(architect, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}),
		coretest.WithSessionRun(architect, run),
		coretest.WithTask(task, flow.TaskAwaitingUnits, coretest.TaskOfProject(project)),
	}
	return coretest.NewSnapshot(project, now, append(base, opts...)...)
}

// returned is the input of the architect's result a, with the checks and copies prepared.
func returned(a *kinds.ArchitectResult, p *core.Prepared) core.Input {
	a.Kind = kinds.KindArchitectResult
	a.Conclusion = kinds.Conclusion{Matter: "m", Outcome: kinds.OutcomeChangePlan}
	in := coretest.Run(project, now, run, architect, "", a)
	in.Prepared = p
	return in
}

func copyOf(path, digest string) core.PlanCopy {
	return core.PlanCopy{Path: path, Found: true, Digest: digest, CopyPath: ".workflow/versions/" + digest + "/" + path}
}

func planFile(unit ids.ItemID, path string) kinds.PlanFile {
	return kinds.PlanFile{Unit: unit, Path: kinds.Path(path), Worktree: true, Code: true, Credentials: []string{"tok"}}
}

// batchOf builds the batch the submission of the units writes, for comparison.
func batchOf(no int64, stage flow.BatchStage, members []flow.BatchUnit, notes []core.MemberNote, reasons ...string) core.Batch {
	return core.Batch{No: no, Task: task, Stage: stage, Members: members, Since: now, Run: run, Notes: notes, Reasons: reasons}
}

func withNo(b core.Batch, no int64) core.Batch { b.No = no; return b }

func submitUnit(t *testing.T, s *core.Snapshot, in core.Input, unit ids.ItemID, state flow.UnitState) core.Plan {
	t.Helper()
	if got, err := s.UnitState(unit); err != nil || got != state {
		t.Fatalf("unit %s is in state %v (%v), want %s", unit, got, err, state)
	}
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	p, err := r.Register(s, in, core.Route{Table: core.TableUnits, Input: inputSubmitted, Object: unitRef(unit)})
	if err != nil {
		t.Fatalf("cell %s of %s: %v", inputSubmitted, unit, err)
	}
	return p
}

// boundBatch runs the only bound write of p with the given results and returns its batch write.
func boundBatch(t *testing.T, p core.Plan, results ...port.WriteResult) core.BatchWrite {
	t.Helper()
	if len(p.Bound) != 1 || p.Bound[0].Flow == nil {
		t.Fatalf("bound writes %+v, want one flow write", p.Bound)
	}
	w, err := p.Bound[0].Flow(results)
	if err != nil {
		t.Fatalf("bound write: %v", err)
	}
	b, ok := w.(core.BatchWrite)
	if !ok {
		t.Fatalf("bound write is %T, want a batch write", w)
	}
	return b
}

// TestSubmitPlanRegistersVersionInBatch checks that a returned plan registers a version of its copy and adds the unit to the batch of the result's run, and that a second route joins that batch.
func TestSubmitPlanRegistersVersionInBatch(t *testing.T) {
	checks := []core.ConstraintCheck{{Key: core.CheckResult, Depths: map[string]int{string(unitA): 2, string(unitB): 1}}}
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md"), planFile(unitB, "plans/b.md")}}
	in := returned(a, &core.Prepared{
		Copies: []core.PlanCopy{copyOf("plans/a.md", "aa"), copyOf("plans/b.md", "bb")}, Checks: checks,
	})
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(task)), coretest.WithUnit(unitB, flow.UnitAwaitingPlan, coretest.OfTask(task)))
	p := submitUnit(t, s, in, unitA, flow.UnitAwaitingPlan)
	wantLedger := []port.LedgerWrite{port.RegisterPlanVersion{
		Item: unitA, CopyPath: ".workflow/versions/aa/plans/a.md", Digest: "aa", NeedsWorktree: true, ChangesCode: true,
		Credentials: []string{"tok"}, By: engine(reasonSubmitted),
	}}
	if p.Verdict != core.VerdictApply || p.Row != rowGeneral+"交回新计划" || !reflect.DeepEqual(p.Ledger, wantLedger) || len(p.Flow) != 0 || len(p.Bound) != 1 || p.Bound[0].After != 0 {
		t.Fatalf("plan %+v, want one version registered and one bound write after it", p)
	}
	got := boundBatch(t, p, port.WriteResult{Version: 1})
	want := batchOf(0, flow.BatchValidating, []flow.BatchUnit{member(unitA, 1)}, []core.MemberNote{{Unit: unitA, Depth: 2}})
	if !reflect.DeepEqual(got.Batch, want) {
		t.Errorf("first batch\n got  %+v\n want %+v", got.Batch, want)
	}
	s = architectWorld(coretest.WithUnit(unitB, flow.UnitAwaitingPlan, coretest.OfTask(task)), coretest.WithBatch(withNo(want, 4)))
	got = boundBatch(t, submitUnit(t, s, in, unitB, flow.UnitAwaitingPlan), port.WriteResult{Version: 3})
	want = batchOf(4, flow.BatchValidating, []flow.BatchUnit{member(unitA, 1), member(unitB, 3)},
		[]core.MemberNote{{Unit: unitA, Depth: 2}, {Unit: unitB, Depth: 1}})
	if !reflect.DeepEqual(got.Batch, want) {
		t.Errorf("second route's batch\n got  %+v\n want %+v", got.Batch, want)
	}
}

// TestSubmitPlanMissingFile checks that a plan file without a copy registers no version, puts its path in the batch's reasons and queues a plan-check-failed entry naming the unit, which the batch cannot name.
func TestSubmitPlanMissingFile(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{{Path: "plans/a.md"}}})
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(task)))
	p := submitUnit(t, s, in, unitA, flow.UnitAwaitingPlan)
	if len(p.Ledger) != 0 || len(p.Bound) != 0 || len(p.Flow) != 2 {
		t.Fatalf("plan %+v, want only the batch and the entry naming the unit", p)
	}
	b := p.Flow[0].(core.BatchWrite).Batch
	if b.No != 0 || b.Stage != flow.BatchValidating || len(b.Members) != 0 || len(b.Reasons) != 1 || !strings.Contains(b.Reasons[0], "plans/a.md") {
		t.Errorf("batch %+v, want a new validating batch with the missing path as its reason", b)
	}
	if !reflect.DeepEqual(p.Flow[1], planCheckFailed(task, unitA)) {
		t.Errorf("flow write %+v, want the plan-check-failed entry naming %s", p.Flow[1], unitA)
	}
}

// TestSubmitPlanGateFailure checks that a cycle or a missing counterpart found by the result's check goes into the batch's reasons once.
func TestSubmitPlanGateFailure(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md"), planFile(unitB, "plans/b.md")}}
	in := returned(a, &core.Prepared{
		Copies: []core.PlanCopy{copyOf("plans/a.md", "aa"), copyOf("plans/b.md", "bb")},
		Checks: []core.ConstraintCheck{{Key: core.CheckResult, Cycle: true, CycleItems: []ids.ItemID{unitC}}},
	})
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(task)), coretest.WithUnit(unitB, flow.UnitAwaitingPlan, coretest.OfTask(task)))
	first := boundBatch(t, submitUnit(t, s, in, unitA, flow.UnitAwaitingPlan), port.WriteResult{Version: 1}).Batch
	if len(first.Reasons) != 1 || !strings.Contains(first.Reasons[0], "cycle") {
		t.Fatalf("reasons %q, want one about the cycle", first.Reasons)
	}
	s = architectWorld(coretest.WithUnit(unitB, flow.UnitAwaitingPlan, coretest.OfTask(task)), coretest.WithBatch(withNo(first, 2)))
	second := boundBatch(t, submitUnit(t, s, in, unitB, flow.UnitAwaitingPlan), port.WriteResult{Version: 1}).Batch
	if !reflect.DeepEqual(second.Reasons, first.Reasons) {
		t.Errorf("second route's reasons %q, want the first's %q", second.Reasons, first.Reasons)
	}
	in = returned(a, &core.Prepared{
		Copies: []core.PlanCopy{copyOf("plans/a.md", "aa")},
		Checks: []core.ConstraintCheck{{Key: core.CheckResult, Missing: []ids.ItemID{unitD}}},
	})
	s = architectWorld(coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(task)))
	if b := boundBatch(t, submitUnit(t, s, in, unitA, flow.UnitAwaitingPlan), port.WriteResult{Version: 1}).Batch; len(b.Reasons) != 1 || !strings.Contains(b.Reasons[0], string(unitD)) {
		t.Errorf("reasons %q, want one naming the missing counterpart", b.Reasons)
	}
}

// TestSubmitPlanMovesUnitOutOfOldBatch checks that a unit in another batch leaves it when a new version of it is returned.
func TestSubmitPlanMovesUnitOutOfOldBatch(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{copyOf("plans/a.md", "aa")}})
	old := core.Batch{
		No: 1, Task: task, Stage: flow.BatchCollating, Run: ids.RunID("0190a0b2-0000-7000-8000-0000000000e9"),
		Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}, Since: hour(1),
		Failed: []ids.ItemID{unitA}, Notes: []core.MemberNote{note(unitA, kinds.PlanConclusionConflict, unitB)},
	}
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task)), coretest.WithBatch(old))
	p := submitUnit(t, s, in, unitA, flow.UnitPlanPending)
	wantOld := old
	wantOld.Members, wantOld.Failed, wantOld.Notes = []flow.BatchUnit{member(unitB, 1)}, []ids.ItemID{}, []core.MemberNote{}
	if len(p.Flow) != 1 || !reflect.DeepEqual(p.Flow[0], core.BatchWrite{Batch: wantOld}) {
		t.Errorf("flow writes %+v, want the old batch without the unit", p.Flow)
	}
	if b := boundBatch(t, p, port.WriteResult{Version: 2}).Batch; b.No != 0 || !reflect.DeepEqual(b.Members, []flow.BatchUnit{member(unitA, 2)}) {
		t.Errorf("new batch %+v, want the unit's new version alone", b)
	}
}

// TestSubmitPlanOtherTaskNotAdopted checks that a plan for a unit of another task registers nothing and goes back to the architect's queue.
func TestSubmitPlanOtherTaskNotAdopted(t *testing.T) {
	a := &kinds.ArchitectResult{Plans: []kinds.PlanFile{planFile(unitA, "plans/a.md")}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{copyOf("plans/a.md", "aa")}})
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(otherTask)))
	p := submitUnit(t, s, in, unitA, flow.UnitImplementing)
	want := []core.FlowWrite{core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitA}, Since: now}}}
	if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Bound)+len(p.Actions) != 0 || !reflect.DeepEqual(p.Flow, want) {
		t.Errorf("plan %+v, want only the queue entry", p)
	}
}

// TestSubmitAffectedUnitReusesCopy checks that a unit the interface list names as affected gets a version of its latest version's copy, flags and credentials.
func TestSubmitAffectedUnitReusesCopy(t *testing.T) {
	a := &kinds.ArchitectResult{InterfaceList: &kinds.InterfaceList{Path: "if.md", Affected: []ids.ItemID{unitA}}}
	in := returned(a, &core.Prepared{Copies: []core.PlanCopy{copyOf("if.md", "ff")}})
	latest := port.PlanVersion{
		Version: 2, State: port.PlanVersionStateCurrent, CopyPath: ".workflow/versions/xx/a.md", Digest: "xx",
		NeedsWorktree: true, Credentials: []string{"tok"}, RegisteredAt: hour(1),
	}
	s := architectWorld(coretest.WithUnit(unitA, flow.UnitAwaitingStart, coretest.OfTask(task), versions(version(1, port.PlanVersionStateInvalidated, hour(0)), latest)))
	p := submitUnit(t, s, in, unitA, flow.UnitAwaitingStart)
	want := []port.LedgerWrite{port.RegisterPlanVersion{
		Item: unitA, CopyPath: latest.CopyPath, Digest: "xx", NeedsWorktree: true, Credentials: []string{"tok"}, By: engine(reasonSubmitted),
	}}
	if !reflect.DeepEqual(p.Ledger, want) {
		t.Errorf("ledger writes %+v, want %+v", p.Ledger, want)
	}
	if b := boundBatch(t, p, port.WriteResult{Version: 3}).Batch; !reflect.DeepEqual(b.Members, []flow.BatchUnit{member(unitA, 3)}) {
		t.Errorf("members %+v, want the new version", b.Members)
	}
}

// TestNewVersionFailedDepthOnlyNote checks that a member whose note holds only its depth fails as a validation failure.
func TestNewVersionFailedDepthOnlyNote(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitPlanPending, versions(version(1, port.PlanVersionStatePending, hour(1)))),
		coretest.WithBatch(core.Batch{
			No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)},
			Notes: []core.MemberNote{{Unit: unitA, Depth: 3}}, Reasons: []string{"too deep"},
		}),
	)
	p := decide(t, s, inputFailed, unitA)
	got, ok := p.Ledger[0].(port.RecordEvent)
	if !ok {
		t.Fatalf("ledger writes %+v, want a plan-failed event", p.Ledger)
	}
	if f := got.Payload.(port.PlanFailed); f.Failure != port.PlanFailureValidation || f.Reason != "too deep" {
		t.Errorf("failure %+v, want a validation failure with the batch's reason", f)
	}
}

// TestSubmitRowsCovered checks that Register registers the rows of 交回新计划 and of the task's 新增、修改或撤销单元，交回计划 whole, with no coverage problem.
func TestSubmitRowsCovered(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	report := tablecheck.Coverage(tables, &r, nil)
	for _, p := range report.Problems {
		t.Errorf("coverage: %+v", p)
	}
	for _, w := range []struct{ table, row string }{{"各状态通用的规定", "交回新计划"}, {"任务的判定表", "新增、修改或撤销单元，交回计划"}} {
		for _, p := range report.Pending {
			if p.Table == w.table && p.Row == w.row {
				t.Errorf("row %s|%s is pending", w.table, w.row)
			}
		}
	}
	if _, ok := r.Proposals(); !ok {
		t.Error("no proposal function registered")
	}
}
