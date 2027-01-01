package core_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	seamTask   = "0190a0b2-0000-7000-8000-000000000031"
	seamReport = "0190a0b2-0000-7000-8000-000000000032"
	seamBranch = "main"
	seamRow    = "design-flow#单元的下一步|实施中/有要交给 engineer 的事"
)

var (
	unitObject    = core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}
	taskObject    = core.ObjectRef{Kind: core.ObjectTask, ID: seamTask}
	reportObject  = core.ObjectRef{Kind: core.ObjectReport, ID: seamReport}
	branchObject  = core.ObjectRef{Kind: core.ObjectTargetBranch, ID: seamBranch}
	projectObject = core.ObjectRef{Kind: core.ObjectProject}
)

func objectAction(k core.ActionKind, object core.ObjectRef) core.Action {
	return core.Action{
		Kind: k, Project: testProject, Object: object,
		Key: ids.IdempotencyKey("seam-test:" + string(k) + ":" + object.ID),
	}
}

func boundLedger([]port.WriteResult) (port.LedgerWrite, error) { return port.PlaceHold{}, nil }

func boundFlow(results []port.WriteResult) (core.FlowWrite, error) {
	return core.EngineRecordWrite{Unit: planUnitA, Record: core.EngineRecord{
		Holds: map[port.HoldID]core.HoldMark{results[len(results)-1].Hold: {ReReview: true}},
	}}, nil
}

// TestRouteValidate checks the texts of Table and which routes Validate
// accepts, refusing each malformed one with ErrInvalid.
func TestRouteValidate(t *testing.T) {
	t.Run("table texts", func(t *testing.T) {
		tables := core.Table("").Values()
		checkTexts(t, tables, core.ParseTable)
		if declared := declaredConstants(t, "route.go", "Table"); !slices.Equal(declared, texts(tables)) {
			t.Errorf("Table values %q, declared %q", tables, declared)
		}
		if core.Table("").Valid() {
			t.Error("the zero Table is valid")
		}
	})

	cases := []struct {
		name string
		r    core.Route
		ok   bool
	}{
		{"unit", core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: unitObject}, true},
		{"task", core.Route{Table: core.TableTasks, Input: "登记任务", Object: taskObject}, true},
		{"report", core.Route{Table: core.TableReports, Input: "受理", Object: reportObject}, true},
		{"fault", core.Route{Table: core.TableFaults, Input: "目标分支恢复", Object: branchObject}, true},
		{"dispatcher", core.Route{Table: core.TableDispatcher, Input: "对照计划的结论", Object: projectObject}, true},
		{"other", core.Route{Table: core.TableOther, Input: "登记项目", Object: projectObject}, true},
		{"trigger", core.Route{Table: core.TableTrigger, Object: unitObject}, true},
		{"second item of a result", core.Route{Table: core.TableUnits, Input: "叫停单元", Object: unitObject, Item: 2}, true},
		{"zero table", core.Route{Input: "登记项目", Object: projectObject}, false},
		{"unknown table", core.Route{Table: "ledger", Input: "登记项目", Object: projectObject}, false},
		{"trigger with a row", core.Route{Table: core.TableTrigger, Input: "送审核对的结果", Object: unitObject}, false},
		{"row missing", core.Route{Table: core.TableUnits, Object: unitObject}, false},
		{"row with spaces", core.Route{Table: core.TableOther, Input: " 登记项目", Object: projectObject}, false},
		{"row with a bar", core.Route{Table: core.TableOther, Input: "登记|项目", Object: projectObject}, false},
		{"object without its id", core.Route{Table: core.TableUnits, Input: "叫停单元", Object: core.ObjectRef{Kind: core.ObjectUnit}}, false},
		{"task for the unit table", core.Route{Table: core.TableUnits, Input: "叫停单元", Object: taskObject}, false},
		{"unit for the task table", core.Route{Table: core.TableTasks, Input: "登记任务", Object: unitObject}, false},
		{"unit for the report table", core.Route{Table: core.TableReports, Input: "受理", Object: unitObject}, false},
		{"project for the fault table", core.Route{Table: core.TableFaults, Input: "目标分支恢复", Object: projectObject}, false},
		{"negative item", core.Route{Table: core.TableUnits, Input: "叫停单元", Object: unitObject, Item: -1}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.r.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("Validate: %v", err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestRegistrationValidate checks that a registration holds one plan per
// route at the route's index, the zero Plan for a trigger route, and that
// Validate refuses a plan skipped, put at a trigger route or missing at
// another route, a malformed route and a malformed input.
func TestRegistrationValidate(t *testing.T) {
	unit := core.Route{Table: core.TableUnits, Input: "送审核对的结果", Object: unitObject}
	trigger := core.Route{Table: core.TableTrigger, Object: taskObject}
	plan := core.Plan{Row: planRow, Verdict: core.VerdictApply}
	cases := []struct {
		name string
		r    core.Registration
		ok   bool
	}{
		{"a plan per route, zero for the trigger", core.Registration{
			Input: evalInput(), Routes: []core.Route{unit, trigger}, Plans: []core.Plan{plan, {}},
		}, true},
		{"trigger first", core.Registration{
			Input: evalInput(), Routes: []core.Route{trigger, unit}, Plans: []core.Plan{{}, plan},
		}, true},
		{"no route", core.Registration{Input: evalInput()}, true},
		{"trigger route skipped", core.Registration{
			Input: evalInput(), Routes: []core.Route{trigger, unit}, Plans: []core.Plan{plan},
		}, false},
		{"plan at the trigger route", core.Registration{
			Input: evalInput(), Routes: []core.Route{unit, trigger}, Plans: []core.Plan{plan, plan},
		}, false},
		{"zero plan at a table's route", core.Registration{
			Input: evalInput(), Routes: []core.Route{unit, trigger}, Plans: []core.Plan{{}, {}},
		}, false},
		{"plan that fails validation", core.Registration{
			Input: evalInput(), Routes: []core.Route{unit}, Plans: []core.Plan{{Row: planRow}},
		}, false},
		{"malformed route", core.Registration{
			Input: evalInput(), Routes: []core.Route{{Table: core.TableUnits, Object: unitObject}}, Plans: []core.Plan{plan},
		}, false},
		{"malformed input", core.Registration{Routes: []core.Route{unit}, Plans: []core.Plan{plan}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.r.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("Validate: %v", err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestOtherRules checks that the registry of the inputs outside the decision
// tables keeps one rule per input name, in Rules.Other, and refuses a second
// or malformed one.
func TestOtherRules(t *testing.T) {
	const (
		register    = core.TableInput("登记项目")
		grant       = core.TableInput("授予授权")
		registerRow = "design-flow#登记项目|登记项目"
		grantRow    = "design-flow#授权和对外动作|授予授权"
	)
	var rules core.Rules
	for _, err := range []error{
		rules.Other.Add(register, registerRow, planOf(registerRow)),
		rules.Other.Add(grant, grantRow, planOf(grantRow)),
	} {
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	got, ok := rules.Other.Lookup(register)
	checkEntry(t, got, ok, core.WhereOwn, registerRow)
	got, ok = rules.Other.Lookup(grant)
	checkEntry(t, got, ok, core.WhereOwn, grantRow)
	if _, ok := rules.Other.Lookup("收回授权"); ok {
		t.Error("an input without a rule has an entry")
	}
	if cells := rules.Other.Cells(); !slices.Equal(cells, []core.TableInput{register, grant}) {
		t.Errorf("Cells %q, want the inputs in the order added", cells)
	}

	wantErr(t, rules.Other.Add(register, registerRow, planOf(registerRow)), core.ErrDuplicate, "second rule")
	for name, err := range map[string]error{
		"empty name":           rules.Other.Add("", registerRow, planOf(registerRow)),
		"name with spaces":     rules.Other.Add("收回授权 ", grantRow, planOf(grantRow)),
		"name with a bar":      rules.Other.Add("收回|授权", grantRow, planOf(grantRow)),
		"row of another shape": rules.Other.Add("收回授权", "授权和对外动作", planOf(grantRow)),
		"nil rule":             rules.Other.Add("收回授权", grantRow, nil),
	} {
		wantErr(t, err, core.ErrInvalid, name)
	}
	if n := len(rules.Other.Cells()); n != 2 {
		t.Errorf("%d cells after the refused additions, want 2", n)
	}
}

// TestBoundWritesValidate checks that Plan.Validate and Next.Validate accept
// bound writes after their ledger writes, listed in the order of After, each
// with exactly one function, and refuse any other bound writes, and any bound
// write of a discard or stall plan.
func TestBoundWritesValidate(t *testing.T) {
	ledger := []port.LedgerWrite{port.RaisePending{}, port.PlaceHold{}}
	cases := []struct {
		name  string
		bound []core.BoundWrite
		ok    bool
	}{
		{"ledger write bound to the first", []core.BoundWrite{{After: 0, Ledger: boundLedger}}, true},
		{"flow write bound to the last", []core.BoundWrite{{After: 1, Flow: boundFlow}}, true},
		{"two bound writes after one ledger write", []core.BoundWrite{{After: 0, Ledger: boundLedger}, {After: 0, Flow: boundFlow}}, true},
		{"bound writes in the order of After", []core.BoundWrite{{After: 0, Ledger: boundLedger}, {After: 1, Flow: boundFlow}}, true},
		{"bound writes against the order of After", []core.BoundWrite{{After: 1, Ledger: boundLedger}, {After: 0, Flow: boundFlow}}, false},
		{"both functions", []core.BoundWrite{{After: 0, Ledger: boundLedger, Flow: boundFlow}}, false},
		{"no function", []core.BoundWrite{{After: 0}}, false},
		{"before the first", []core.BoundWrite{{After: -1, Flow: boundFlow}}, false},
		{"after the last", []core.BoundWrite{{After: 2, Flow: boundFlow}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			check := func(what string, err error) {
				t.Helper()
				switch {
				case c.ok && err != nil:
					t.Errorf("%s: %v", what, err)
				case !c.ok && !errors.Is(err, core.ErrInvalid):
					t.Errorf("%s: err %v, want ErrInvalid", what, err)
				}
			}
			check("Plan.Validate", core.Plan{Row: planRow, Verdict: core.VerdictApply, Ledger: ledger, Bound: c.bound}.Validate())
			check("Next.Validate", core.Next{Object: unitObject, Row: seamRow, Ledger: ledger, Bound: c.bound}.Validate())
		})
	}

	bound := []core.BoundWrite{{After: 0, Flow: boundFlow}}
	wantErr(t, core.Plan{Row: planRow, Verdict: core.VerdictApply, Bound: bound}.Validate(), core.ErrInvalid, "plan without ledger writes")
	wantErr(t, core.Next{Object: unitObject, Row: seamRow, Bound: bound}.Validate(), core.ErrInvalid, "step without ledger writes")
	wantErr(t, core.Plan{Row: planRow, Verdict: core.VerdictDiscard, Bound: bound}.Validate(), core.ErrInvalid, "discard plan")
	wantErr(t, core.Plan{
		Row: planRow, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: "cannot occur"}, Bound: bound,
	}.Validate(), core.ErrInvalid, "stall plan")
}

// TestBoundWritesChain checks that a bound write builds on the result of an
// earlier bound write: a plan raises a pending item, places a hold awaiting
// it, and marks the hold under the new hold's id.
func TestBoundWritesChain(t *testing.T) {
	const (
		row     = "design-flow#各状态通用的规定|凭证取不到而没有启动"
		pending = ids.PendingID("0190a0b2-0000-7000-8000-000000000041")
		hold    = port.HoldID("0190a0b2-0000-7000-8000-000000000042")
		report  = int64(12)
	)
	raise := port.RaisePending{
		Subject: port.PendingSubject{Project: testProject, Item: planUnitA},
		Kind:    port.PendingKindBlocker, Stops: port.PendingStopsItem,
		Question: "the credential deploy-key cannot be read",
	}
	placeHold := func(results []port.WriteResult) (port.LedgerWrite, error) {
		return port.PlaceHold{Item: planUnitA, Reason: "awaiting-pending", Awaiting: port.HoldAwaiting{Pending: results[0].Pending}}, nil
	}
	markHold := func(results []port.WriteResult) (core.FlowWrite, error) {
		return core.EngineRecordWrite{Unit: planUnitA, Record: core.EngineRecord{
			Holds: map[port.HoldID]core.HoldMark{results[1].Hold: {Report: report}},
		}}, nil
	}
	p := core.Plan{
		Row: row, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{raise},
		Bound: []core.BoundWrite{{After: 0, Ledger: placeHold}, {After: 0, Flow: markHold}},
	}
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	results := []port.WriteResult{{Applied: true, Pending: pending}}
	w, err := p.Bound[0].Ledger(results)
	if err != nil {
		t.Fatalf("bound hold: %v", err)
	}
	if h, ok := w.(port.PlaceHold); !ok || h.Awaiting.Pending != pending {
		t.Fatalf("bound hold %#v, want a hold awaiting pending item %s", w, pending)
	}
	results = append(results, port.WriteResult{Applied: true, Hold: hold})
	f, err := p.Bound[1].Flow(results)
	if err != nil {
		t.Fatalf("bound mark: %v", err)
	}
	want := core.EngineRecordWrite{Unit: planUnitA, Record: core.EngineRecord{
		Holds: map[port.HoldID]core.HoldMark{hold: {Report: report}},
	}}
	if !reflect.DeepEqual(f, want) {
		t.Fatalf("bound mark %#v, want %#v", f, want)
	}
}

// TestNextValidate checks which steps Next.Validate accepts and that it
// refuses each malformed one with ErrInvalid.
func TestNextValidate(t *testing.T) {
	start := objectAction(core.ActionStartEngineer, unitObject)
	closeIssue := objectAction(core.ActionCloseTaskIssue, taskObject)
	endSession := objectAction(core.ActionEndSession, core.ObjectRef{Kind: core.ObjectSession, ID: testSession})
	with := func(change func(*core.Next)) core.Next {
		n := core.Next{Object: unitObject, Row: seamRow}
		change(&n)
		return n
	}
	changed := func(a core.Action, change func(*core.Action)) *core.Action {
		change(&a)
		return &a
	}
	cases := []struct {
		name string
		n    core.Next
		ok   bool
	}{
		{"a wait", with(func(n *core.Next) { n.Wait = "held" }), true},
		{"an advancing action with its start and writes", with(func(n *core.Next) {
			n.Action, n.Start = &start, &core.BranchStart{}
			n.Ledger = []port.LedgerWrite{port.RecordEvent{Item: planUnitA, Payload: port.Started{}}}
			n.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: planUnitA}}
			n.Queue = []core.QueueWrite{{Task: seamTask}}
		}), true},
		{"a task's end with its clean-up", core.Next{
			Object: taskObject, Row: "design-flow#任务的判定表|验收中/满足不需要验收就结束的条件",
			Ledger:  []port.LedgerWrite{port.RecordEvent{Item: seamTask, Payload: port.Completed{}}},
			Actions: []core.Action{closeIssue, endSession},
		}, true},
		{"row missing", with(func(n *core.Next) { n.Row = "" }), false},
		{"row of another document", with(func(n *core.Next) { n.Row = "design-ledger#写入|事件" }), false},
		{"action without a key", with(func(n *core.Next) {
			n.Action = changed(start, func(a *core.Action) { a.Key = "" })
		}), false},
		{"non-advancing action as the step's action", with(func(n *core.Next) { n.Action = &closeIssue }), false},
		{"advancing action raised with the step", with(func(n *core.Next) { n.Actions = []core.Action{start} }), false},
		{"malformed action raised with the step", with(func(n *core.Next) {
			n.Actions = []core.Action{*changed(closeIssue, func(a *core.Action) { a.Kind = "close-everything" })}
		}), false},
		{"start without an action", with(func(n *core.Next) { n.Start = &core.BranchStart{} }), false},
		{"nil ledger write", with(func(n *core.Next) { n.Ledger = []port.LedgerWrite{nil} }), false},
		{"nil flow write", with(func(n *core.Next) { n.Flow = []core.FlowWrite{nil} }), false},
		{"timer without payload", with(func(n *core.Next) {
			n.Flow = []core.FlowWrite{core.TimerWrite{Key: "revisit", Kind: core.InputTimerRevisit, Object: unitObject, At: inputAt}}
		}), true},
		{"timer payload not JSON", with(func(n *core.Next) {
			n.Flow = []core.FlowWrite{core.TimerWrite{Key: "revisit", Kind: core.InputTimerRevisit, Object: unitObject, At: inputAt, Payload: json.RawMessage(`{`)}}
		}), false},
		{"stall write naming a session", with(func(n *core.Next) {
			n.Flow = []core.FlowWrite{core.StallWrite{Kind: flow.StallNoValidResult, Object: unitObject, Session: testSession}}
		}), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.n.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("Validate: %v", err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestNextAppliedDropsCleanup checks that a step whose action the
// precondition refuses keeps only its queue writes, dropping the actions
// raised with it and its bound writes, and that a step without an action
// keeps them.
func TestNextAppliedDropsCleanup(t *testing.T) {
	start := objectAction(core.ActionStartEngineer, unitObject)
	cleanUp := []core.Action{objectAction(core.ActionCloseUnitIssue, unitObject)}
	queue := []core.QueueWrite{{Task: seamTask, Entry: core.QueueEntry{No: 1, Origin: flow.OriginNewPlanAfterHalt}}}
	n := core.Next{
		Object: unitObject, Row: seamRow, Action: &start, Actions: cleanUp, Start: &core.BranchStart{},
		Ledger: []port.LedgerWrite{port.PlaceHold{}}, Flow: []core.FlowWrite{core.PolicyWrite{}},
		Bound: []core.BoundWrite{{After: 0, Flow: boundFlow}}, Queue: queue,
	}

	held := n.Applied(false)
	if held.Actions != nil || held.Bound != nil || held.Action != nil || held.Start != nil || held.Ledger != nil || held.Flow != nil {
		t.Errorf("Applied(false) = %+v, want no action, clean-up, start or write", held)
	}
	if held.Object != n.Object || held.Row != n.Row || !reflect.DeepEqual(held.Queue, queue) {
		t.Errorf("Applied(false) = %+v, want the object, row and queue writes kept", held)
	}
	if whole := n.Applied(true); !reflect.DeepEqual(whole.Actions, cleanUp) || len(whole.Bound) != 1 {
		t.Errorf("Applied(true) = %+v, want the clean-up and the bound write kept", whole)
	}

	end := core.Next{Object: taskObject, Row: seamRow, Actions: cleanUp}
	if got := end.Applied(false); !reflect.DeepEqual(got.Actions, cleanUp) {
		t.Errorf("Applied(false) of a step without an action = %+v, want its clean-up kept", got)
	}
}
