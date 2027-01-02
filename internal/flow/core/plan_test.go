package core_test

import (
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	planUnitA = "0190a0b2-0000-7000-8000-000000000021"
	planUnitB = "0190a0b2-0000-7000-8000-000000000022"
	planRow   = "design-flow#实施中|送审核对的结果"
)

func unitAction(k core.ActionKind, unit string) core.Action {
	return core.Action{
		Kind:    k,
		Project: testProject,
		Object:  core.ObjectRef{Kind: core.ObjectUnit, ID: unit},
		Key:     ids.IdempotencyKey("plan-test:" + string(k) + ":" + unit),
	}
}

// TestPlanValidate checks which plans Validate accepts and that it refuses
// each malformed one with ErrInvalid.
func TestPlanValidate(t *testing.T) {
	t.Run("verdict texts", func(t *testing.T) {
		verdicts := core.Verdict("").Values()
		checkTexts(t, verdicts, core.ParseVerdict)
		if declared := declaredConstants(t, "plan.go", "Verdict"); !slices.Equal(declared, texts(verdicts)) {
			t.Errorf("Verdict values %q, declared %q", verdicts, declared)
		}
		if core.Verdict("").Valid() {
			t.Error("the zero Verdict is valid")
		}
	})

	apply := func(actions ...core.Action) core.Plan {
		return core.Plan{Row: planRow, Verdict: core.VerdictApply, Actions: actions}
	}
	with := func(p core.Plan, change func(*core.Plan)) core.Plan {
		change(&p)
		return p
	}
	start := unitAction(core.ActionStartEngineer, planUnitA)
	changed := func(change func(*core.Action)) core.Action {
		a := start
		change(&a)
		return a
	}
	note := &core.StallNote{Detail: "a review verdict before any submission"}
	spec := flow.SubmitRequirement{Project: testProject, Statement: "a page for the report"}
	cases := []struct {
		name string
		p    core.Plan
		ok   bool
	}{
		{"apply with writes and actions", with(apply(start), func(p *core.Plan) {
			p.Ledger = []port.LedgerWrite{port.RecordEvent{}}
			p.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: planUnitA}}
		}), true},
		{"empty apply", apply(), true},
		{"apply finishing an action, carrying a timer payload and ending records", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{
				core.ActionWrite{Action: start.Ref()},
				core.ActionWrite{Action: start.Ref(), Restart: true},
				core.TimerWrite{Key: "deferred", Kind: core.InputTimerDeferredInputRetry, At: inputAt, Payload: json.RawMessage(`{"attempts":2}`)},
				core.EngineRecordWrite{Unit: planUnitA, Ended: true},
				core.TaskRecordWrite{Task: planUnitB, Ended: true},
			}
		}), true},
		{"apply with a bound write", with(apply(), func(p *core.Plan) {
			p.Ledger = []port.LedgerWrite{port.PlaceHold{}}
			p.Bound = []core.BoundWrite{{After: 0, Flow: boundFlow}}
		}), true},
		{"discard with a bound write", with(apply(), func(p *core.Plan) {
			p.Verdict = core.VerdictDiscard
			p.Bound = []core.BoundWrite{{After: 0, Flow: boundFlow}}
		}), false},
		{"one advancing action per unit on two units", apply(start, unitAction(core.ActionStartReview, planUnitB)), true},
		{"advancing and non-advancing actions on one unit", apply(start, unitAction(core.ActionComputeChangeSize, planUnitA)), true},
		{"two advancing actions on one unit", apply(start, unitAction(core.ActionPrepareWorktree, planUnitA)), false},
		{"action of an unknown kind", apply(changed(func(a *core.Action) { a.Kind = "start-everything" })), false},
		{"action without a key", apply(changed(func(a *core.Action) { a.Key = "" })), false},
		{"action about an object of another kind", apply(changed(func(a *core.Action) {
			a.Object = core.ObjectRef{Kind: core.ObjectTask, ID: planUnitA}
		})), false},
		{"nil flow write", with(apply(), func(p *core.Plan) { p.Flow = []core.FlowWrite{nil} }), false},
		{"timer payload not JSON", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.TimerWrite{Key: "deferred", Kind: core.InputTimerDeferredInputRetry, At: inputAt, Payload: json.RawMessage(`{"attempts":`)}}
		}), false},
		{"registering a requirement with its control", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RequirementWrite{
				Requirement: "requirement-a", Spec: &spec, Words: "add a page",
				Control: "conversation-a:submit", Conversation: "conversation-a",
			}}
		}), true},
		{"registering a requirement without its control", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RequirementWrite{Requirement: "requirement-a", Spec: &spec, Words: "add a page"}}
		}), false},
		{"withdrawing a requirement", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RequirementWrite{Requirement: "requirement-a", Withdrawn: true}}
		}), true},
		{"recording the dispatcher run and its outcome processed", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.DispatcherRunWrite{Run: testRun, Processed: true}, core.DispatcherRunWrite{Run: testRun}}
		}), true},
		{"dispatcher run write without its run", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.DispatcherRunWrite{Processed: true}}
		}), false},
		{"run writes of a unit's review, a task's architect and a report's triage", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{
				core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}, Role: port.SessionKindReviewer, Run: testRun},
				core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectTask, ID: planUnitB}, Role: port.SessionKindArchitect, Run: testRun, Processed: true},
				core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-a"}, Role: port.SessionKindTriager, Run: testRun},
			}
		}), true},
		{"run write naming no run", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}, Role: port.SessionKindEngineer, Processed: true}}
		}), false},
		{"run write of a role the object's sessions do not have", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectTask, ID: planUnitB}, Role: port.SessionKindEngineer, Run: testRun}}
		}), false},
		{"run write of the dispatcher", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectProject}, Role: port.SessionKindDispatcher, Run: testRun}}
		}), false},
		{"nil ledger write", with(apply(), func(p *core.Plan) { p.Ledger = []port.LedgerWrite{nil} }), false},
		{"stall write about an assistant session", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.StallWrite{Kind: flow.StallNoValidResult, Object: core.ObjectRef{Kind: core.ObjectSession, ID: testSession}, Run: testRun}}
		}), true},
		{"stall write naming a session", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.StallWrite{Kind: flow.StallNoValidResult, Object: core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}, Run: testRun, Session: testSession}}
		}), false},
		{"dispatch stop with its trial", with(apply(), func(p *core.Plan) {
			trial, at := core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}, inputAt
			p.Flow = []core.FlowWrite{core.DispatchStopWrite{Stop: core.DispatchStop{
				Reason: flow.DispatchStopLoginExpired, Trial: &trial, TrialAt: &at,
			}}}
		}), true},
		{"dispatch stop with a trial and no time", with(apply(), func(p *core.Plan) {
			trial := core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}
			p.Flow = []core.FlowWrite{core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopLoginExpired, Trial: &trial}}}
		}), false},
		{"dispatch stop with a trial time and no trial", with(apply(), func(p *core.Plan) {
			at := inputAt
			p.Flow = []core.FlowWrite{core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopLoginExpired, TrialAt: &at}}}
		}), false},
		{"withheld credentials of a plan version", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: planUnitA, Record: core.EngineRecord{
				Withheld: core.WithheldCredentials{Version: 2, Names: []string{"registry"}},
			}}}
		}), true},
		{"withheld credential names without a version", with(apply(), func(p *core.Plan) {
			p.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: planUnitA, Record: core.EngineRecord{
				Withheld: core.WithheldCredentials{Names: []string{"registry"}},
			}}}
		}), false},
		{"bare discard", core.Plan{Row: planRow, Verdict: core.VerdictDiscard}, true},
		{"discard with a flow write", with(apply(), func(p *core.Plan) {
			p.Verdict, p.Flow = core.VerdictDiscard, []core.FlowWrite{core.PolicyWrite{}}
		}), false},
		{"discard with a ledger write", with(apply(), func(p *core.Plan) {
			p.Verdict, p.Ledger = core.VerdictDiscard, []port.LedgerWrite{port.PlaceHold{}}
		}), false},
		{"discard with an action", with(apply(start), func(p *core.Plan) { p.Verdict = core.VerdictDiscard }), false},
		{"stall with its note", core.Plan{Row: planRow, Verdict: core.VerdictStall, Stall: note}, true},
		{"stall without a note", core.Plan{Row: planRow, Verdict: core.VerdictStall}, false},
		{"stall with an action", with(apply(start), func(p *core.Plan) { p.Verdict, p.Stall = core.VerdictStall, note }), false},
		{"note on an apply plan", with(apply(), func(p *core.Plan) { p.Stall = note }), false},
		{"zero verdict", with(apply(), func(p *core.Plan) { p.Verdict = "" }), false},
		{"unknown verdict", with(apply(), func(p *core.Plan) { p.Verdict = "defer" }), false},
		{"missing row", with(apply(), func(p *core.Plan) { p.Row = "" }), false},
		{"row without its table row", with(apply(), func(p *core.Plan) { p.Row = "design-flow#实施中" }), false},
		{"row without a heading", with(apply(), func(p *core.Plan) { p.Row = "design-flow#|送审核对的结果" }), false},
		{"row with an empty table row", with(apply(), func(p *core.Plan) { p.Row = "design-flow#实施中|" }), false},
		{"row of another document", with(apply(), func(p *core.Plan) { p.Row = "design-ledger#写入|事件" }), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.p.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("Validate: %v", err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestNextCells checks, for each listed step of design-flow "单元的下一步"
// and "任务的判定表", that a Next expresses it and that the line applies its
// writes: with the action when the precondition lets the action go ahead,
// the queue writes alone when it does not, and a step without an action
// whole.
func TestNextCells(t *testing.T) {
	unit := core.ObjectRef{Kind: core.ObjectUnit, ID: planUnitA}
	task := core.ObjectRef{Kind: core.ObjectTask, ID: planUnitB}
	row := func(r string) string { return "design-flow#单元的下一步|" + r }
	taskRow := func(r string) string { return "design-flow#任务的判定表|" + r }
	start := unitAction(core.ActionStartEngineer, planUnitA)
	newPlan := core.QueueEntry{No: 3, Origin: flow.OriginNewPlanAfterHalt, Units: []ids.ItemID{planUnitA}, Since: inputAt}
	cases := []struct {
		name string
		next core.Next
		// held is what the line applies when the precondition refuses the
		// action.
		held core.Next
	}{
		{
			name: "plan pending, batch not collated: queue it for the dispatcher",
			next: core.Next{Object: unit, Row: row("计划待生效/所在的一批还没有对照"), Flow: []core.FlowWrite{core.DispatcherWrite{
				Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{4}, Since: inputAt},
			}}},
		},
		{
			name: "plan pending, no collation needed: the version becomes current",
			next: core.Next{Object: unit, Row: row("计划待生效/所在的一批还没有对照"), Ledger: []port.LedgerWrite{
				port.RecordEvent{Item: planUnitA, Payload: port.PlanActivated{Version: 2}},
			}},
		},
		{
			name: "awaiting start, conditions met: register the start and start the engineer",
			next: core.Next{Object: unit, Row: row("待开工/条件齐备，worktree 已备好或不需要"), Action: &start, Ledger: []port.LedgerWrite{
				port.RecordEvent{Item: planUnitA, Payload: port.Started{}},
			}},
			held: core.Next{Object: unit, Row: row("待开工/条件齐备，worktree 已备好或不需要")},
		},
		{
			name: "withdrawing, no open unit: register the task's cancellation",
			next: core.Next{Object: task, Row: taskRow("撤回中/名下没有没结束的单元"), Ledger: []port.LedgerWrite{
				port.RecordEvent{Item: planUnitB, Payload: port.Cancelled{}},
			}},
		},
		{
			name: "verifying, may end: register the task's end",
			next: core.Next{Object: task, Row: taskRow("验收中/满足不需要验收就结束的条件"), Ledger: []port.LedgerWrite{
				port.RecordEvent{Item: planUnitB, Payload: port.Completed{}},
			}},
		},
		{
			name: "halted for a new plan: queue writing it beside the row's action",
			next: core.Next{Object: unit, Row: row("实施中/有要交给 engineer 的事"), Action: &start, Queue: []core.QueueWrite{
				{Task: planUnitB, Entry: newPlan},
			}},
			held: core.Next{Object: unit, Row: row("实施中/有要交给 engineer 的事"), Queue: []core.QueueWrite{
				{Task: planUnitB, Entry: newPlan},
			}},
		},
		{
			name: "halt no longer waiting: withdraw writing the new plan beside the row's action",
			next: core.Next{Object: unit, Row: row("实施中/有要交给 engineer 的事"), Action: &start, Queue: []core.QueueWrite{
				{Task: planUnitB, Entry: newPlan, Removed: true},
			}},
			held: core.Next{Object: unit, Row: row("实施中/有要交给 engineer 的事"), Queue: []core.QueueWrite{
				{Task: planUnitB, Entry: newPlan, Removed: true},
			}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.next.Applied(true); !reflect.DeepEqual(got, c.next) {
				t.Errorf("Applied(true) = %+v, want the whole step %+v", got, c.next)
			}
			held := c.held
			if c.next.Action == nil {
				held = c.next
			}
			if got := c.next.Applied(false); !reflect.DeepEqual(got, held) {
				t.Errorf("Applied(false) = %+v, want %+v", got, held)
			}
		})
	}
}

// flowRecords lists the records of the table in design-flow "核心数据结构":
// the row, the record within it, and the FlowWrite type that changes it. A
// row that no FlowWrite changes names what writes it instead.
var flowRecords = []struct {
	row, record string
	write       core.FlowWrite
	elsewhere   string
}{
	{"需求", "需求", core.RequirementWrite{}, ""},
	{"授权", "授权", core.GrantWrite{}, ""},
	{"项目的指示", "项目的指示", core.InstructionWrite{}, ""},
	{"跨项目的报告", "跨项目的报告", core.ReportWrite{}, ""},
	{"策略参数", "策略参数", core.PolicyWrite{}, ""},
	{"处理位置", "", nil, "the line moves it with the input it handled"},
	{"引擎自己的输入", "", nil, "the input's source records it; a plan writes timers and releases answers through 定时表 and 投递状态"},
	{"控制的结果", "控制的结果", core.ControlResultWrite{}, ""},
	{"动作记录", "", nil, "Plan.Actions, Next.Action and Next.Actions record new actions"},
	{"动作记录", "动作记录", core.ActionWrite{}, ""},
	{"条目上的运行", "条目上的运行", core.RunWrite{}, ""},
	{"定时表", "定时表", core.TimerWrite{}, ""},
	{"会话的队列和信箱", "architect 排着的事", core.QueueWrite{}, ""},
	{"会话的队列和信箱", "architect 只需知悉的事", core.MailboxWrite{}, ""},
	{"会话的队列和信箱", "要交给 engineer 和判断会话的事", core.EngineerItemWrite{}, ""},
	{"计划的批", "计划的批", core.BatchWrite{}, ""},
	{"调度的队列", "调度的队列", core.DispatcherWrite{}, ""},
	{"调度的队列", "结局还没有处理的那次运行", core.DispatcherRunWrite{}, ""},
	{"合并列车的报告", "合并列车的报告", core.TrainRecordWrite{}, ""},
	{"单元的 worktree", "单元的 worktree", core.WorktreeWrite{}, ""},
	{"单元的引擎记录", "单元的引擎记录", core.EngineRecordWrite{}, ""},
	{"任务的引擎记录", "任务的引擎记录", core.TaskRecordWrite{}, ""},
	{"目标分支故障", "目标分支故障", core.FaultWrite{}, ""},
	{"投递状态", "投递状态", core.DeliveryWrite{}, ""},
	{"停滞记录", "停滞记录", core.StallWrite{}, ""},
	{"项目的暂停", "项目的暂停", core.PauseWrite{}, ""},
	{"停止派发", "停止派发", core.DispatchStopWrite{}, ""},
}

// coreDataRows returns the first cells of the table under "## 核心数据结构".
func coreDataRows(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read the design: %v", err)
	}
	lines := strings.Split(string(data), "\n")
	i := slices.Index(lines, "## 核心数据结构")
	if i < 0 {
		t.Fatal(`heading "## 核心数据结构" not found`)
	}
	for i < len(lines) && !strings.HasPrefix(lines[i], "|") {
		i++
	}
	var rows []string
	for n := 0; i < len(lines) && strings.HasPrefix(lines[i], "|"); i, n = i+1, n+1 {
		if n >= 2 {
			rows = append(rows, strings.TrimSpace(strings.Split(strings.Trim(lines[i], "|"), "|")[0]))
		}
	}
	return rows
}

// flowWriteTypes returns the names of the types plan.go declares a flowWrite
// method on.
func flowWriteTypes(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "plan.go", nil, 0)
	if err != nil {
		t.Fatalf("parse plan.go: %v", err)
	}
	var names []string
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "flowWrite" || fn.Recv == nil {
			continue
		}
		if id, ok := fn.Recv.List[0].Type.(*ast.Ident); ok {
			names = append(names, id.Name)
		}
	}
	return names
}

// TestFlowWriteCoversRecords checks that the records listed in flowRecords
// are the rows of design-flow "核心数据结构", each row once, and that the
// FlowWrite types of the list are the types plan.go declares, one per record.
func TestFlowWriteCoversRecords(t *testing.T) {
	var listed []string
	for _, r := range flowRecords {
		if len(listed) == 0 || listed[len(listed)-1] != r.row {
			listed = append(listed, r.row)
		}
		if (r.write == nil) == (r.elsewhere == "") {
			t.Errorf("row %s, record %q: give either a FlowWrite type or what writes it", r.row, r.record)
		}
	}
	if rows := coreDataRows(t); !slices.Equal(listed, rows) {
		t.Errorf("rows listed %q, rows of the design %q", listed, rows)
	}

	var written []string
	for _, r := range flowRecords {
		if r.write == nil {
			continue
		}
		name := reflect.TypeOf(r.write).Name()
		if slices.Contains(written, name) {
			t.Errorf("%s writes two records", name)
		}
		written = append(written, name)
	}
	declared := flowWriteTypes(t)
	slices.Sort(written)
	slices.Sort(declared)
	if !slices.Equal(written, declared) {
		t.Errorf("FlowWrite types of the records %q, declared %q", written, declared)
	}
}

// TestFlowWritesCarryControl checks that the writes of a grant, a project
// instruction and the policy parameters carry the control that caused them,
// which the store keeps with the record.
func TestFlowWritesCarryControl(t *testing.T) {
	for _, w := range []core.FlowWrite{core.GrantWrite{}, core.InstructionWrite{}, core.PolicyWrite{}} {
		typ := reflect.TypeOf(w)
		if f, ok := typ.FieldByName("Control"); !ok || f.Type != reflect.TypeFor[ids.IdempotencyKey]() {
			t.Errorf("%s has no field Control of type ids.IdempotencyKey", typ.Name())
		}
	}
}
