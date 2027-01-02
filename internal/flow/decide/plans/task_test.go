package plans

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func taskCell(t *testing.T, s *core.Snapshot, in core.Input) core.Plan {
	t.Helper()
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	state, err := s.TaskState(task)
	if err != nil {
		t.Fatalf("task state: %v", err)
	}
	p, err := r.Register(s, in, core.Route{Table: core.TableTasks, Input: inputTaskPlans, Object: core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}})
	if err != nil {
		t.Fatalf("cell %s of the task in %s: %v", inputTaskPlans, state, err)
	}
	return p
}

// newUnitResult is a result that adds one unit with a work item and a dependency, and its plan.
func newUnitResult() *kinds.ArchitectResult {
	return &kinds.ArchitectResult{
		AddUnits: []kinds.NewUnit{{
			Ref: "u1", Title: "new unit", Theme: true, Priority: "high",
			Dependencies: []kinds.Dependency{{On: unitA, Until: "landed", Blocks: "start", Reason: "needs a"}},
			WorkItems:    []kinds.NewWorkItem{{Number: "1", Title: "first", Dependencies: []kinds.Dependency{{OnRef: "u0", Until: "completed", Blocks: "plan", Reason: "r"}}}},
		}},
		Plans: []kinds.PlanFile{{UnitRef: "u1", Path: "plans/u1.md", Worktree: true}},
	}
}

// TestTaskRowRegistersUnitsAndPlans checks that the task row creates the new units with their work items and dependencies and registers their plans in the run's batch.
func TestTaskRowRegistersUnitsAndPlans(t *testing.T) {
	in := returned(newUnitResult(), &core.Prepared{Copies: []core.PlanCopy{copyOf("plans/u1.md", "11")}})
	p := taskCell(t, architectWorld(), in)
	want := port.CreateItems{
		Project:   project,
		Units:     []port.NewUnit{{Ref: "u1", Task: port.ItemRef{ID: task}, Title: "new unit", Theme: true, Priority: "high"}},
		WorkItems: []port.NewWorkItem{{Ref: "u1/1", Unit: port.ItemRef{Ref: "u1"}, Number: "1", Title: "first"}},
		Dependencies: []port.NewDependency{
			{Waiting: port.ItemRef{Ref: "u1"}, On: port.ItemRef{ID: unitA}, Until: "landed", Blocks: "start", Reason: "needs a"},
			{Waiting: port.ItemRef{Ref: "u1/1"}, On: port.ItemRef{Ref: "u0"}, Until: "completed", Blocks: "plan", Reason: "r"},
		},
		By: engine(reasonTask),
	}
	if p.Verdict != core.VerdictApply || p.Row != rowTask || len(p.Ledger) != 1 || !reflect.DeepEqual(p.Ledger[0], port.LedgerWrite(want)) {
		t.Fatalf("plan %+v\n want the units created: %+v", p, want)
	}
	if len(p.Bound) != 2 {
		t.Fatalf("bound writes %d, want the version and the batch", len(p.Bound))
	}
	v, err := p.Bound[0].Ledger([]port.WriteResult{{Items: map[string]ids.ItemID{"u1": newUnit}}})
	if err != nil || !reflect.DeepEqual(v, port.LedgerWrite(port.RegisterPlanVersion{
		Item: newUnit, CopyPath: ".workflow/versions/11/plans/u1.md", Digest: "11", NeedsWorktree: true, By: engine(reasonSubmitted),
	})) {
		t.Errorf("version %+v (%v)", v, err)
	}
}

// TestTaskRowGateFailure checks that a cycle found by the result's check keeps the new units and their dependencies from being registered and goes into the batch's reasons.
func TestTaskRowGateFailure(t *testing.T) {
	in := returned(newUnitResult(), &core.Prepared{
		Copies: []core.PlanCopy{copyOf("plans/u1.md", "11")},
		Checks: []core.ConstraintCheck{{Key: core.CheckResult, Cycle: true, CycleRefs: []string{"u1"}}},
	})
	p := taskCell(t, architectWorld(), in)
	if len(p.Ledger)+len(p.Bound) != 0 || len(p.Flow) != 1 {
		t.Fatalf("plan %+v, want only the batch with the reason", p)
	}
	if b := p.Flow[0].(core.BatchWrite).Batch; len(b.Reasons) != 1 || !strings.Contains(b.Reasons[0], "cycle") {
		t.Errorf("reasons %q, want one about the cycle", b.Reasons)
	}
}

// TestTaskRowDiscards checks that the result of a task being withdrawn or ended registers nothing.
func TestTaskRowDiscards(t *testing.T) {
	for _, state := range []flow.TaskState{flow.TaskWithdrawing, flow.TaskEnded} {
		s := coretest.NewSnapshot(project, now, coretest.WithTask(task, state, coretest.TaskOfProject(project)))
		in := returned(newUnitResult(), &core.Prepared{Copies: []core.PlanCopy{copyOf("plans/u1.md", "11")}})
		if p := taskCell(t, s, in); p.Verdict != core.VerdictDiscard {
			t.Errorf("task %s: verdict %s, want discard", state, p.Verdict)
		}
	}
}

// TestNewUnitPlansBound checks that the plans of new units register versions of their copies and go into the batch with the versions the ledger gave.
func TestNewUnitPlansBound(t *testing.T) {
	a := &kinds.ArchitectResult{
		AddUnits: []kinds.NewUnit{{Ref: "u1"}, {Ref: "u2"}},
		Plans: []kinds.PlanFile{
			{UnitRef: "u1", Path: "plans/u1.md"}, {UnitRef: "u2", Path: "plans/u2.md"}, {UnitRef: "u3", Path: "plans/u3.md"},
		},
	}
	in := returned(a, &core.Prepared{
		Copies: []core.PlanCopy{copyOf("plans/u1.md", "11"), copyOf("plans/u2.md", "22"), {Path: "plans/u3.md"}},
		Checks: []core.ConstraintCheck{{Key: core.CheckResult, Depths: map[string]int{"u1": 1, "u2": 3}}},
	})
	bound := NewUnitPlans(architectWorld(), in, 2)
	if len(bound) != 3 {
		t.Fatalf("bound writes %d, want two versions and the batch", len(bound))
	}
	results := []port.WriteResult{{}, {}, {Items: map[string]ids.ItemID{"u1": newUnit, "u2": unitE}}}
	for i, b := range bound {
		if b.After != 2 {
			t.Errorf("bound write %d after %d, want 2", i, b.After)
		}
	}
	for i, want := range []ids.ItemID{newUnit, unitE} {
		w, err := bound[i].Ledger(results)
		if got, ok := w.(port.RegisterPlanVersion); err != nil || !ok || got.Item != want {
			t.Errorf("version %d: %+v (%v), want one of %s", i, w, err, want)
		}
		results = append(results, port.WriteResult{Version: i + 1})
	}
	w, err := bound[2].Flow(results)
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	b := w.(core.BatchWrite).Batch
	if !reflect.DeepEqual(b.Members, []flow.BatchUnit{member(newUnit, 1), member(unitE, 2)}) ||
		!reflect.DeepEqual(b.Notes, []core.MemberNote{{Unit: newUnit, Depth: 1}, {Unit: unitE, Depth: 3}}) ||
		len(b.Reasons) != 1 || !strings.Contains(b.Reasons[0], "plans/u3.md") {
		t.Errorf("batch %+v, want both units with depths and the missing file as reason", b)
	}
}

// TestInterfaceListWrites checks the interface list's version and its place in the batch when no unit, some units or no statement says who is affected.
func TestInterfaceListWrites(t *testing.T) {
	for _, c := range []struct {
		name string
		list kinds.InterfaceList
		want string
	}{
		{name: "none affected", list: kinds.InterfaceList{Path: "if.md", NoneAffected: true}},
		{name: "affected", list: kinds.InterfaceList{Path: "if.md", Affected: []ids.ItemID{unitA}}},
		{name: "not stated", list: kinds.InterfaceList{Path: "if.md"}, want: "affects"},
	} {
		t.Run(c.name, func(t *testing.T) {
			list := c.list
			in := returned(&kinds.ArchitectResult{InterfaceList: &list}, &core.Prepared{Copies: []core.PlanCopy{copyOf("if.md", "ff")}})
			ledger, bound := InterfaceList(architectWorld(), in)
			wantLedger := []port.LedgerWrite{port.RegisterPlanVersion{
				Item: task, CopyPath: ".workflow/versions/ff/if.md", Digest: "ff", By: engine(reasonSubmitted),
			}}
			if !reflect.DeepEqual(ledger, wantLedger) || len(bound) != 1 || bound[0].After != 0 {
				t.Fatalf("writes %+v and %d bound, want the version and one bound write", ledger, len(bound))
			}
			w, err := bound[0].Flow([]port.WriteResult{{Version: 4}})
			if err != nil {
				t.Fatalf("batch: %v", err)
			}
			b := w.(core.BatchWrite).Batch
			if b.Interfaces != 4 || len(b.Members) != 0 || (c.want == "") != (len(b.Reasons) == 0) || (c.want != "" && !strings.Contains(b.Reasons[0], c.want)) {
				t.Errorf("batch %+v, want the interface list's version 4 and reasons about %q", b, c.want)
			}
		})
	}
}
