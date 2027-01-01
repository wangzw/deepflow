package core_test

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const faultBranch = "release"

// evalSnapshot holds unit A implementing, unit B in review, the task
// decomposing, the report triaging and a fault under investigation on
// faultBranch; seamBranch has no fault.
func evalSnapshot() *core.Snapshot {
	return coretest.NewSnapshot(testProject, inputAt,
		coretest.WithUnit(planUnitA, flow.UnitImplementing),
		coretest.WithUnit(planUnitB, flow.UnitInReview),
		coretest.WithTask(seamTask, flow.TaskDecomposing),
		coretest.WithReport(seamReport, flow.ReportTriaging),
		coretest.WithProjectView(func(v *core.ProjectView) {
			v.Faults = map[string]core.FaultRecord{faultBranch: {Step: core.FaultInvestigating}}
		}),
	)
}

func evalInput() core.Input {
	return coretest.Timer(core.InputTimerRevisit, testProject, inputAt, "revisit", unitObject)
}

func mustAdd(t *testing.T, errs ...error) {
	t.Helper()
	for _, err := range errs {
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
}

// TestRegisterByTable checks that Register looks a route's cell up by the
// column its table reads from the object's state, or by the input alone for
// the dispatcher and other tables, and hands the rule the input and the
// object; that it refuses a trigger route, a malformed route and a plan that
// fails validation.
func TestRegisterByTable(t *testing.T) {
	const (
		unitRow       = "design-flow#实施中|送审核对的结果"
		reviewRow     = "design-flow#评审中|送审核对的结果"
		taskRow       = "design-flow#任务的判定表|登记任务"
		reportRow     = "design-flow#跨项目的报告的判定表|受理"
		faultRow      = "design-flow#目标分支故障|目标分支恢复"
		noFaultRow    = "design-flow#目标分支故障|目标分支故障"
		dispatcherRow = "design-flow#任务的判定表|对照计划的结论"
		otherRow      = "design-flow#登记项目|登记项目"
	)
	in := evalInput()
	var given []core.ObjectRef
	rule := func(row string) core.RegisterRule {
		return func(_ *core.Snapshot, got core.Input, object core.ObjectRef) core.Plan {
			if got.Identity != in.Identity {
				t.Errorf("rule of %s given input %q, want %q", row, got.Identity, in.Identity)
			}
			given = append(given, object)
			return core.Plan{Row: row, Verdict: core.VerdictApply}
		}
	}
	var rules core.Rules
	mustAdd(t,
		rules.Units.Add("送审核对的结果", flow.UnitImplementing, core.WhereOwn, unitRow, rule(unitRow)),
		rules.Units.Add("送审核对的结果", flow.UnitInReview, core.WhereOwn, reviewRow, rule(reviewRow)),
		rules.Tasks.Add("登记任务", flow.TaskDecomposing, core.WhereOwn, taskRow, rule(taskRow)),
		rules.Reports.Add("受理", flow.ReportTriaging, core.WhereOwn, reportRow, rule(reportRow)),
		rules.Faults.Add("目标分支恢复", core.FaultInvestigating, core.WhereOwn, faultRow, rule(faultRow)),
		rules.Faults.Add("目标分支故障", core.FaultNone, core.WhereOwn, noFaultRow, rule(noFaultRow)),
		rules.Dispatcher.Add("对照计划的结论", core.WhereOwn, dispatcherRow, rule(dispatcherRow)),
		rules.Other.Add("登记项目", otherRow, rule(otherRow)),
	)
	s := evalSnapshot()
	cases := []struct {
		name  string
		route core.Route
		row   string
	}{
		{"unit by its state", core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: unitObject}, unitRow},
		{"task by its state", core.Route{Table: core.TableTasks, Input: "登记任务", Object: taskObject}, taskRow},
		{"report by its progress", core.Route{Table: core.TableReports, Input: "受理", Object: reportObject}, reportRow},
		{"target branch by its fault's step", core.Route{
			Table: core.TableFaults, Input: "目标分支恢复", Object: core.ObjectRef{Kind: core.ObjectTargetBranch, ID: faultBranch},
		}, faultRow},
		{"target branch without a fault", core.Route{Table: core.TableFaults, Input: "目标分支故障", Object: branchObject}, noFaultRow},
		{"dispatcher queue by the input", core.Route{Table: core.TableDispatcher, Input: "对照计划的结论", Object: projectObject}, dispatcherRow},
		{"other input by its name", core.Route{Table: core.TableOther, Input: "登记项目", Object: projectObject}, otherRow},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			given = nil
			p, err := rules.Register(s, in, c.route)
			if err != nil {
				t.Fatalf("Register: %v", err)
			}
			if p.Row != c.row {
				t.Errorf("plan of row %q, want %q", p.Row, c.row)
			}
			if !slices.Equal(given, []core.ObjectRef{c.route.Object}) {
				t.Errorf("rule given objects %v, want the route's %v", given, c.route.Object)
			}
		})
	}

	t.Run("trigger route refused", func(t *testing.T) {
		_, err := rules.Register(s, in, core.Route{Table: core.TableTrigger, Object: unitObject})
		wantErr(t, err, core.ErrInvalid, "trigger route")
	})
	t.Run("malformed route refused", func(t *testing.T) {
		_, err := rules.Register(s, in, core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: taskObject})
		wantErr(t, err, core.ErrInvalid, "task object on the unit table")
	})
	t.Run("invalid plan refused", func(t *testing.T) {
		const badRow = "design-flow#待开工|叫停单元"
		var bad core.Rules
		mustAdd(t, bad.Units.Add("叫停单元", flow.UnitImplementing, core.WhereOwn, badRow,
			func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
				return core.Plan{Row: badRow, Verdict: core.VerdictDiscard, Flow: []core.FlowWrite{core.PolicyWrite{}}}
			}))
		_, err := bad.Register(s, in, core.Route{Table: core.TableUnits, Input: "叫停单元", Object: unitObject})
		wantErr(t, err, core.ErrInvalid, "discard plan with a write")
		if err != nil && !strings.Contains(err.Error(), badRow) {
			t.Errorf("error %q does not name the row %s", err, badRow)
		}
	})
}

// TestRegisterImpossibleCellStalls checks that a cell designated
// WhereImpossible gives a valid stall plan with the entry's row and a detail
// naming the input kind and the state, without calling any rule.
func TestRegisterImpossibleCellStalls(t *testing.T) {
	const impossibleRow = "design-flow#不会出现的输入|送审核对的结果"
	var rules core.Rules
	mustAdd(t, rules.Units.Add("送审核对的结果", flow.UnitInReview, core.WhereImpossible, impossibleRow, nil))
	in := evalInput()
	route := core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitB}}
	p, err := rules.Register(evalSnapshot(), in, route)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if p.Verdict != core.VerdictStall || p.Row != impossibleRow || p.Stall == nil {
		t.Fatalf("plan %+v, want a stall of row %s", p, impossibleRow)
	}
	if err := p.Validate(); err != nil {
		t.Errorf("stall plan: %v", err)
	}
	for _, want := range []string{string(in.Kind), string(flow.UnitInReview)} {
		if !strings.Contains(p.Stall.Detail, want) {
			t.Errorf("detail %q does not name %s", p.Stall.Detail, want)
		}
	}
}

// TestRegisterMissingCell checks that a cell without an entry is ErrNoRule
// naming the cell, whichever table it is in, and that an object the
// snapshot does not hold gives the state function's error.
func TestRegisterMissingCell(t *testing.T) {
	const reviewRow = "design-flow#评审中|送审核对的结果"
	var rules core.Rules
	mustAdd(t, rules.Units.Add("送审核对的结果", flow.UnitInReview, core.WhereOwn, reviewRow, planOf(reviewRow)))
	s, in := evalSnapshot(), evalInput()
	cases := []struct {
		name  string
		route core.Route
		cell  string
	}{
		{"unit in another state", core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: unitObject}, "送审核对的结果/implementing"},
		{"task", core.Route{Table: core.TableTasks, Input: "登记任务", Object: taskObject}, "登记任务/decomposing"},
		{"dispatcher queue", core.Route{Table: core.TableDispatcher, Input: "对照计划的结论", Object: projectObject}, "对照计划的结论"},
		{"other input", core.Route{Table: core.TableOther, Input: "登记项目", Object: projectObject}, "登记项目"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := rules.Register(s, in, c.route)
			if !errors.Is(err, core.ErrNoRule) {
				t.Fatalf("Register: err %v, want ErrNoRule", err)
			}
			if !strings.Contains(err.Error(), c.cell) {
				t.Errorf("error %q does not name the cell %s", err, c.cell)
			}
		})
	}

	_, err := rules.Register(s, in, core.Route{
		Table: core.TableUnits, Input: "送审核对的结果", Object: core.ObjectRef{Kind: core.ObjectUnit, ID: "0190a0b2-0000-7000-8000-0000000000ff"},
	})
	wantErr(t, err, core.ErrUnknownItem, "unit not in the snapshot")
}

// TestNextStepFirstMatchingRow checks that NextStep evaluates the rows of
// the object's state in position order and returns the step of the first
// that holds, false when none holds, and refuses a step that fails
// validation.
func TestNextStepFirstMatchingRow(t *testing.T) {
	row := func(r string) string { return "design-flow#单元的下一步|" + r }
	taskRow := func(r string) string { return "design-flow#任务的判定表|" + r }
	var asked []string
	step := func(r string, holds bool) core.NextRule {
		return func(_ *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
			asked = append(asked, r)
			return core.Next{Object: object, Row: r, Wait: "waits"}, holds
		}
	}
	var rules core.Rules
	mustAdd(t,
		rules.UnitNext.Add(flow.UnitImplementing, 3, row("实施中/三"), step(row("实施中/三"), true)),
		rules.UnitNext.Add(flow.UnitImplementing, 1, row("实施中/一"), step(row("实施中/一"), false)),
		rules.UnitNext.Add(flow.UnitImplementing, 2, row("实施中/二"), step(row("实施中/二"), true)),
		rules.UnitNext.Add(flow.UnitInReview, 1, row("评审中/一"), step(row("评审中/一"), false)),
		rules.TaskNext.Add(flow.TaskDecomposing, 1, taskRow("拆解中/一"), step(taskRow("拆解中/一"), false)),
		rules.TaskNext.Add(flow.TaskDecomposing, 2, taskRow("拆解中/二"), step(taskRow("拆解中/二"), true)),
	)
	s := evalSnapshot()
	cases := []struct {
		name   string
		object core.ObjectRef
		row    string
		asked  []string
	}{
		{"unit", unitObject, row("实施中/二"), []string{row("实施中/一"), row("实施中/二")}},
		{"task", taskObject, taskRow("拆解中/二"), []string{taskRow("拆解中/一"), taskRow("拆解中/二")}},
		{"no row holds", core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitB}, "", []string{row("评审中/一")}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			asked = nil
			n, ok, err := rules.NextStep(s, c.object)
			switch {
			case err != nil:
				t.Fatalf("NextStep: %v", err)
			case ok != (c.row != ""):
				t.Fatalf("NextStep = %+v, %v; want a step: %v", n, ok, c.row != "")
			case n.Row != c.row:
				t.Errorf("step of row %q, want %q", n.Row, c.row)
			}
			if !slices.Equal(asked, c.asked) {
				t.Errorf("rows evaluated %q, want %q", asked, c.asked)
			}
		})
	}

	t.Run("invalid step refused", func(t *testing.T) {
		const badRow = "design-flow#单元的下一步|实施中/坏"
		var bad core.Rules
		mustAdd(t, bad.UnitNext.Add(flow.UnitImplementing, 1, badRow, func(*core.Snapshot, core.ObjectRef) (core.Next, bool) {
			return core.Next{Object: unitObject, Row: badRow, Start: &core.BranchStart{}}, true
		}))
		_, _, err := bad.NextStep(s, unitObject)
		wantErr(t, err, core.ErrInvalid, "start without an action")
		if err != nil && !strings.Contains(err.Error(), badRow) {
			t.Errorf("error %q does not name the row %s", err, badRow)
		}
	})
	t.Run("unknown unit", func(t *testing.T) {
		_, _, err := rules.NextStep(s, core.ObjectRef{Kind: core.ObjectUnit, ID: "0190a0b2-0000-7000-8000-0000000000ff"})
		wantErr(t, err, core.ErrUnknownItem, "unit not in the snapshot")
	})
}

// TestNextStepPrecondition checks that the precondition is asked about a
// step's advancing action, with the action's own object, and that a refusal
// keeps only the step's queue writes, that a step with an action needs a
// registered precondition, and that objects other than units and tasks have
// no next step.
func TestNextStepPrecondition(t *testing.T) {
	const stepRow = "design-flow#单元的下一步|待开工/条件齐备"
	start := objectAction(core.ActionStartEngineer, unitObject)
	n := core.Next{
		Object: unitObject, Row: stepRow, Action: &start,
		Actions: []core.Action{objectAction(core.ActionCloseUnitIssue, unitObject)},
		Ledger:  []port.LedgerWrite{port.RecordEvent{Item: planUnitA, Payload: port.Started{}}},
		Queue:   []core.QueueWrite{{Task: seamTask}},
	}
	newRules := func(t *testing.T, p core.Precondition) *core.Rules {
		t.Helper()
		var rules core.Rules
		mustAdd(t, rules.UnitNext.Add(flow.UnitImplementing, 1, stepRow, func(*core.Snapshot, core.ObjectRef) (core.Next, bool) {
			return n, true
		}))
		if p != nil {
			mustAdd(t, rules.SetPrecondition(p))
		}
		return &rules
	}
	s := evalSnapshot()
	for _, allow := range []bool{false, true} {
		var asked []core.ActionKind
		rules := newRules(t, func(got *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
			if got != s || object != unitObject {
				t.Errorf("precondition asked about %v on another snapshot: %v", object, got != s)
			}
			asked = append(asked, k)
			return allow
		})
		got, ok, err := rules.NextStep(s, unitObject)
		if err != nil || !ok {
			t.Fatalf("NextStep with the precondition answering %v: %v, %v", allow, ok, err)
		}
		if !slices.Equal(asked, []core.ActionKind{core.ActionStartEngineer}) {
			t.Errorf("precondition asked about %q, want the step's action once", asked)
		}
		if want := n.Applied(allow); !reflect.DeepEqual(got, want) {
			t.Errorf("precondition answering %v: step %+v, want %+v", allow, got, want)
		}
	}

	t.Run("action about another object", func(t *testing.T) {
		const taskRow = "design-flow#任务的判定表|拆解中/调度的队列里有等着的事"
		dispatch := objectAction(core.ActionStartDispatcher, projectObject)
		var rules core.Rules
		var asked []core.ObjectRef
		mustAdd(t,
			rules.TaskNext.Add(flow.TaskDecomposing, 1, taskRow, func(*core.Snapshot, core.ObjectRef) (core.Next, bool) {
				return core.Next{Object: taskObject, Row: taskRow, Action: &dispatch}, true
			}),
			rules.SetPrecondition(func(_ *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
				if k != core.ActionStartDispatcher {
					t.Errorf("precondition asked about action %s, want %s", k, core.ActionStartDispatcher)
				}
				asked = append(asked, object)
				return true
			}),
		)
		if _, ok, err := rules.NextStep(s, taskObject); err != nil || !ok {
			t.Fatalf("NextStep of the task: %v, %v", ok, err)
		}
		if !slices.Equal(asked, []core.ObjectRef{projectObject}) {
			t.Errorf("precondition asked about %v, want the action's object %v", asked, projectObject)
		}
	})

	_, _, err := newRules(t, nil).NextStep(s, unitObject)
	wantErr(t, err, core.ErrInvalid, "step with an action and no precondition")

	for _, object := range []core.ObjectRef{reportObject, projectObject} {
		got, ok, err := newRules(t, nil).NextStep(s, object)
		if err != nil || ok {
			t.Errorf("NextStep of a %s = %+v, %v, %v; want no step", object.Kind, got, ok, err)
		}
	}
}

// TestProposedBeforePrecondition checks that Proposed returns the step of the
// first row that holds whole, without asking the precondition, for a step
// the precondition refuses, and that NextStep applies Applied(false) to that
// step; a step without an action, or for the project, is the same in both.
func TestProposedBeforePrecondition(t *testing.T) {
	const stepRow = "design-flow#单元的下一步|待开工/条件齐备"
	start := objectAction(core.ActionStartEngineer, unitObject)
	n := core.Next{
		Object: unitObject, Row: stepRow, Action: &start,
		Ledger: []port.LedgerWrite{port.RecordEvent{Item: planUnitA, Payload: port.Started{}}},
		Queue:  []core.QueueWrite{{Task: seamTask}},
	}
	asked := 0
	var rules core.Rules
	mustAdd(t,
		rules.UnitNext.Add(flow.UnitImplementing, 1, stepRow, func(*core.Snapshot, core.ObjectRef) (core.Next, bool) { return n, true }),
		rules.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { asked++; return false }),
	)
	s := evalSnapshot()
	got, ok, err := rules.Proposed(s, unitObject)
	if err != nil || !ok {
		t.Fatalf("Proposed: %v, %v", ok, err)
	}
	if !reflect.DeepEqual(got, n) {
		t.Errorf("Proposed = %+v, want the step whole, %+v", got, n)
	}
	if asked != 0 {
		t.Errorf("Proposed asked the precondition %d times", asked)
	}
	next, ok, err := rules.NextStep(s, unitObject)
	if err != nil || !ok {
		t.Fatalf("NextStep: %v, %v", ok, err)
	}
	if want := got.Applied(false); !reflect.DeepEqual(next, want) {
		t.Errorf("NextStep = %+v, want Proposed applied with a refusal, %+v", next, want)
	}

	var bare core.Rules
	mustAdd(t, bare.UnitNext.Add(flow.UnitImplementing, 1, stepRow, func(*core.Snapshot, core.ObjectRef) (core.Next, bool) { return n, true }))
	if got, ok, err := bare.Proposed(s, unitObject); err != nil || !ok || got.Action == nil {
		t.Errorf("Proposed with no precondition registered = %+v, %v, %v; want the step", got, ok, err)
	}
	if got, ok, err := rules.Proposed(s, reportObject); err != nil || ok {
		t.Errorf("Proposed of a report = %+v, %v, %v; want no step", got, ok, err)
	}
}

// TestNextStepDispatcherQueue checks the project's next step: the rule's step
// is returned whole, the rule's allowed answers as the precondition about
// the project object, and a step whose action has no precondition or is
// refused, or that fails validation, is a defect naming the row.
func TestNextStepDispatcherQueue(t *testing.T) {
	const queueRow = "design-flow#任务的判定表|调度的队列有等着的事"
	s := evalSnapshot()
	start := objectAction(core.ActionStartDispatcher, projectObject)
	stepOf := func(action *core.Action) core.Next {
		return core.Next{
			Object: projectObject, Row: queueRow, Action: action,
			Queue: []core.QueueWrite{{Task: seamTask}},
			Flow:  []core.FlowWrite{core.DispatcherWrite{}},
		}
	}
	newRules := func(t *testing.T, rule core.ProjectNextRule, p core.Precondition) *core.Rules {
		t.Helper()
		var rules core.Rules
		if rule != nil {
			mustAdd(t, rules.SetDispatcherNext(rule))
		}
		if p != nil {
			mustAdd(t, rules.SetPrecondition(p))
		}
		return &rules
	}

	t.Run("no rule", func(t *testing.T) {
		n, ok, err := newRules(t, nil, nil).NextStep(s, projectObject)
		if err != nil || ok {
			t.Errorf("NextStep = %+v, %v, %v; want no step", n, ok, err)
		}
	})
	t.Run("rule does not hold", func(t *testing.T) {
		rule := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) { return core.Next{}, false }
		if n, ok, err := newRules(t, rule, nil).NextStep(s, projectObject); err != nil || ok {
			t.Errorf("NextStep = %+v, %v, %v; want no step", n, ok, err)
		}
	})
	t.Run("step whole, allowed asks the precondition about the project", func(t *testing.T) {
		for _, allow := range []bool{true, false} {
			var asked []core.ObjectRef
			var answers []bool
			rule := func(got *core.Snapshot, allowed func(core.ActionKind) bool) (core.Next, bool) {
				if got != s {
					t.Error("rule called on another snapshot")
				}
				answers = append(answers, allowed(core.ActionStartDispatcher))
				return stepOf(nil), true
			}
			rules := newRules(t, rule, func(_ *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
				asked = append(asked, object)
				if k != core.ActionStartDispatcher {
					t.Errorf("precondition asked about %s", k)
				}
				return allow
			})
			n, ok, err := rules.NextStep(s, projectObject)
			if err != nil || !ok {
				t.Fatalf("NextStep: %v, %v", ok, err)
			}
			if !reflect.DeepEqual(n, stepOf(nil)) {
				t.Errorf("step %+v, want the rule's step whole", n)
			}
			if !slices.Equal(answers, []bool{allow}) || !slices.Equal(asked, []core.ObjectRef{projectObject}) {
				t.Errorf("allowed answered %v after asking about %v, want [%v] about the project", answers, asked, allow)
			}
		}
	})
	t.Run("allowed is false without a precondition", func(t *testing.T) {
		answer := true
		rule := func(_ *core.Snapshot, allowed func(core.ActionKind) bool) (core.Next, bool) {
			answer = allowed(core.ActionStartDispatcher)
			return stepOf(nil), true
		}
		if _, ok, err := newRules(t, rule, nil).NextStep(s, projectObject); err != nil || !ok {
			t.Fatalf("NextStep: %v, %v", ok, err)
		}
		if answer {
			t.Error("allowed answered true with no precondition")
		}
	})
	t.Run("action kept whole when allowed", func(t *testing.T) {
		rule := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) { return stepOf(&start), true }
		n, ok, err := newRules(t, rule, func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }).NextStep(s, projectObject)
		if err != nil || !ok || !reflect.DeepEqual(n, stepOf(&start)) {
			t.Errorf("NextStep = %+v, %v, %v; want the step whole", n, ok, err)
		}
	})
	t.Run("action with no precondition", func(t *testing.T) {
		rule := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) { return stepOf(&start), true }
		_, _, err := newRules(t, rule, nil).NextStep(s, projectObject)
		wantErr(t, err, core.ErrInvalid, "action with no precondition")
		if err != nil && !strings.Contains(err.Error(), queueRow) {
			t.Errorf("error %q does not name the row", err)
		}
	})
	t.Run("action refused", func(t *testing.T) {
		rule := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) { return stepOf(&start), true }
		_, _, err := newRules(t, rule, func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return false }).NextStep(s, projectObject)
		wantErr(t, err, core.ErrInvalid, "action the precondition refuses")
		if err != nil && !strings.Contains(err.Error(), queueRow) {
			t.Errorf("error %q does not name the row", err)
		}
	})
	t.Run("invalid step", func(t *testing.T) {
		rule := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) {
			return core.Next{Object: projectObject, Row: queueRow, Start: &core.BranchStart{}}, true
		}
		_, _, err := newRules(t, rule, nil).NextStep(s, projectObject)
		wantErr(t, err, core.ErrInvalid, "invalid step")
		if err != nil && !strings.Contains(err.Error(), queueRow) {
			t.Errorf("error %q does not name the row", err)
		}
	})
}
