package core_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	decA     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d1")
	decB     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d2")
	decC     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d3")
	decD     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d4")
	decE     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d5")
	decFar   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d6")
	decG     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d7")
	decH     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d8")
	decNew   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d9")
	decWork  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000da")
	decTask  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000db")
	decTask2 = ids.ItemID("0190a0b2-0000-7000-8000-0000000000dc")
	decX     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000dd")
	decR1    = ids.ReportID("0190a0b2-0000-7000-8000-0000000000e1")
	decR2    = ids.ReportID("0190a0b2-0000-7000-8000-0000000000e2")
	decFarP  = ids.ProjectID("0190a0b2-0000-7000-8000-0000000000e3")
)

var decInput = coretest.Timer(core.InputTimerRevisit, testProject, stateNow, "revisit",
	core.ObjectRef{Kind: core.ObjectUnit, ID: string(decA)})

func unitRef(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

func taskRef(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectTask, ID: string(id)}
}

func withWork(work ids.ItemID) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.OpenWorkItems = []ids.ItemID{work} }
}

func checkItems(t *testing.T, d core.Decided, want ...ids.ItemID) {
	t.Helper()
	if !slices.Equal(d.Items, slices.Sorted(slices.Values(want))) {
		t.Errorf("Items = %v, want %v", d.Items, slices.Sorted(slices.Values(want)))
	}
	if !d.Need.Empty() {
		t.Errorf("Need = %+v on complete relations", d.Need)
	}
}

// TestDecidedObjectAndChanged checks that the objects of the input and what
// registration changed, in the ledger or in flow's records, are re-decided.
func TestDecidedObjectAndChanged(t *testing.T) {
	opts := []coretest.Option{
		coretest.WithUnit(decA, flow.UnitImplementing, withWork(decWork)),
		coretest.WithUnit(decB, flow.UnitImplementing),
		coretest.WithUnit(decG, flow.UnitImplementing),
	}
	pre := coretest.NewSnapshot(testProject, stateNow, opts...)
	post := coretest.NewSnapshot(testProject, stateNow, append(opts, coretest.WithUnit(decNew, flow.UnitAwaitingPlan))...)
	objects := []core.ObjectRef{
		unitRef(decWork),
		{Kind: core.ObjectReport, ID: string(decR1)},
		{Kind: core.ObjectSession, ID: "session-1"},
		{Kind: core.ObjectTargetBranch, ID: "main"},
		{Kind: core.ObjectService},
	}
	reg := core.Registered{
		Changed: []ids.ItemID{decNew},
		Flow: []core.FlowWrite{
			core.EngineerItemWrite{Unit: decB},
			core.ReportWrite{Record: core.ReportView{ID: decR2}},
			core.GrantWrite{},
			core.ControlResultWrite{},
			core.InstructionWrite{},
			core.DeliveryWrite{},
		},
		Actions: []core.ActionRef{{Kind: core.ActionStartDispatcher, Object: core.ObjectRef{Kind: core.ObjectProject}}},
	}
	d := core.DecidedSet(pre, decInput, objects, reg, core.RelationsOf(post))
	checkItems(t, d, decA, decB, decNew)
	if !slices.Equal(d.Reports, []ids.ReportID{decR1, decR2}) || !d.Dispatcher || d.Whole {
		t.Errorf("Reports = %v, Dispatcher = %v, Whole = %v; want [R1 R2], true, false", d.Reports, d.Dispatcher, d.Whole)
	}

	t.Run("changed work item", func(t *testing.T) {
		d := core.DecidedSet(pre, decInput, nil, core.Registered{Changed: []ids.ItemID{decWork}}, core.RelationsOf(pre))
		checkItems(t, d, decA)
	})

	state := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitImplementing), coretest.WithUnit(decB, flow.UnitPlanPending),
		coretest.WithTask(decTask, flow.TaskDecomposing))
	for _, c := range []struct {
		write      core.FlowWrite
		items      []ids.ItemID
		reports    []ids.ReportID
		dispatcher bool
	}{
		{write: core.QueueWrite{Task: decTask}, items: []ids.ItemID{decTask}},
		{write: core.MailboxWrite{Task: decTask}, items: []ids.ItemID{decTask}},
		{write: core.TaskRecordWrite{Task: decTask}, items: []ids.ItemID{decTask}},
		{write: core.EngineerItemWrite{Unit: decA}, items: []ids.ItemID{decA}},
		{write: core.WorktreeWrite{Unit: decA}, items: []ids.ItemID{decA}},
		{write: core.EngineRecordWrite{Unit: decA}, items: []ids.ItemID{decA}},
		{write: core.TrainRecordWrite{Unit: decA}, items: []ids.ItemID{decA}},
		{write: core.TimerWrite{Object: unitRef(decA)}, items: []ids.ItemID{decA}},
		{write: core.StallWrite{Object: unitRef(decA), Affected: []core.ObjectRef{taskRef(decTask)}}, items: []ids.ItemID{decA, decTask}},
		{write: core.ReportWrite{Record: core.ReportView{ID: decR1}}, reports: []ids.ReportID{decR1}},
		{write: core.DispatcherWrite{}, dispatcher: true},
		{write: core.DispatcherRunWrite{Run: testRun}, dispatcher: true},
		{write: core.RunWrite{Object: unitRef(decA), Role: port.SessionKindEngineer, Run: "run-a"}, items: []ids.ItemID{decA}},
		{write: core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: string(decR1)}, Role: port.SessionKindTriager, Run: "run-r"}, reports: []ids.ReportID{decR1}},
		{
			write:      core.BatchWrite{Batch: core.Batch{Task: decTask, Members: []flow.BatchUnit{{Unit: decA}, {Unit: decB}}, Failed: []ids.ItemID{decA}}},
			items:      []ids.ItemID{decA, decB, decTask},
			dispatcher: true,
		},
		{write: core.GrantWrite{}},
		{write: core.ControlResultWrite{}},
		{write: core.InstructionWrite{}},
		{write: core.DeliveryWrite{}},
	} {
		t.Run(reflect.TypeOf(c.write).Name(), func(t *testing.T) {
			d := core.DecidedSet(state, decInput, nil, core.Registered{Flow: []core.FlowWrite{c.write}}, core.RelationsOf(state))
			checkItems(t, d, c.items...)
			if !slices.Equal(d.Reports, c.reports) || d.Dispatcher != c.dispatcher {
				t.Errorf("Reports = %v, Dispatcher = %v; want %v, %v", d.Reports, d.Dispatcher, c.reports, c.dispatcher)
			}
		})
	}
}

// TestDecidedWaitersTaskHolds checks class 3: the items waiting on the seeds
// or their work items, the seeds' tasks and their waiters, and the items whose
// holds name a seed, without items of other projects.
func TestDecidedWaitersTaskHolds(t *testing.T) {
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitImplementing, coretest.OfTask(decTask), withWork(decWork)),
		coretest.WithUnit(decC, flow.UnitAwaitingStart, coretest.WaitsOn(decWork)),
		coretest.WithUnit(decD, flow.UnitAwaitingStart, coretest.WaitsOn(decTask)),
		coretest.WithUnit(decE, flow.UnitImplementing, coretest.HoldNaming(decA, false)),
		coretest.WithUnit(decG, flow.UnitImplementing, coretest.HoldNaming(decA, true)),
		coretest.WithUnit(decFar, flow.UnitAwaitingStart, coretest.OfProject(decFarP), coretest.DependsOn(decA)),
		coretest.WithUnit(decH, flow.UnitImplementing, coretest.OfTask(decTask)),
		coretest.WithTask(decTask, flow.TaskAwaitingUnits),
	)
	d := core.DecidedSet(s, decInput, []core.ObjectRef{unitRef(decA)}, core.Registered{}, core.RelationsOf(s))
	checkItems(t, d, decA, decC, decD, decE, decTask)

	t.Run("waiter is a work item", func(t *testing.T) {
		var rel core.Relations
		rel.AddInfo([]ids.ItemID{decA, decWork}, []port.ItemInfo{
			{ID: decA, Kind: port.ItemKindUnit, Project: testProject, Unit: decA},
			{ID: decWork, Kind: port.ItemKindWorkItem, Project: testProject, Parent: decB, Unit: decB},
		})
		rel.AddWaiters([]ids.ItemID{decA}, map[ids.ItemID][]ids.ItemID{decA: {decWork}})
		rel.AddHoldsNaming([]ids.ItemID{decA}, nil)
		d := core.DecidedSet(s, decInput, []core.ObjectRef{unitRef(decA)}, core.Registered{}, rel)
		checkItems(t, d, decA, decB)
	})
}

// TestDecidedHoldNamingWorkItem checks class 3 for a seed that is a work item:
// an item whose hold names the work item itself is re-decided, over the
// complete relations and after reading what Need lists.
func TestDecidedHoldNamingWorkItem(t *testing.T) {
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitImplementing, withWork(decWork)),
		coretest.WithUnit(decE, flow.UnitImplementing, coretest.HoldNaming(decWork, false)),
		coretest.WithUnit(decG, flow.UnitImplementing),
	)
	c := wideCase{s: s, in: decInput, objects: []core.ObjectRef{unitRef(decWork)}, want: []ids.ItemID{decA, decE}}
	checkItems(t, c.decide(), c.want...)
	checkItems(t, settle(t, c), c.want...)
}

// TestDecidedTaskOpenUnits checks class 4: a task registration changed brings
// its open units of the project, and those units bring no relations of their
// own.
func TestDecidedTaskOpenUnits(t *testing.T) {
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitAwaitingStart, coretest.OfTask(decTask)),
		coretest.WithUnit(decB, flow.UnitImplementing, coretest.OfTask(decTask)),
		coretest.WithUnit(decC, flow.UnitEnded, coretest.OfTask(decTask)),
		coretest.WithUnit(decFar, flow.UnitImplementing, coretest.OfTask(decTask), coretest.OfProject(decFarP)),
		coretest.WithUnit(decD, flow.UnitAwaitingStart, coretest.WaitsOn(decA)),
		coretest.WithUnit(decX, flow.UnitImplementing, coretest.OfTask(decTask2)),
		coretest.WithTask(decTask, flow.TaskAwaitingUnits),
		coretest.WithTask(decTask2, flow.TaskAwaitingUnits),
	)
	reg := core.Registered{Flow: []core.FlowWrite{core.TaskRecordWrite{Task: decTask, ArchitectReturned: true}}}
	d := core.DecidedSet(s, decInput, nil, reg, core.RelationsOf(s))
	checkItems(t, d, decA, decB, decTask)

	t.Run("open items not read", func(t *testing.T) {
		var rel core.Relations
		rel.AddInfo([]ids.ItemID{decTask}, []port.ItemInfo{{ID: decTask, Kind: port.ItemKindTask, Project: testProject, Task: decTask}})
		rel.AddWaiters([]ids.ItemID{decTask}, nil)
		rel.AddHoldsNaming([]ids.ItemID{decTask}, nil)
		d := core.DecidedSet(s, decInput, nil, reg, rel)
		if want := (core.Need{Open: true}); !reflect.DeepEqual(d.Need, want) {
			t.Fatalf("Need = %+v, want %+v", d.Need, want)
		}
		rel.AddOpen(core.RelationsOf(s).Open)
		checkItems(t, core.DecidedSet(s, decInput, nil, reg, rel), decA, decB, decTask)
	})
}

// answer adds to rel what full holds for the keys n lists, as the caller
// reads them through the ledger port.
func answer(full core.Relations, n core.Need, rel *core.Relations) {
	var infos []port.ItemInfo
	for _, id := range n.Info {
		if info, ok := full.Info[id]; ok {
			infos = append(infos, info)
		}
	}
	pick := func(m map[ids.ItemID][]ids.ItemID, keys []ids.ItemID) map[ids.ItemID][]ids.ItemID {
		out := map[ids.ItemID][]ids.ItemID{}
		for _, k := range keys {
			if v, ok := m[k]; ok {
				out[k] = v
			}
		}
		return out
	}
	rel.AddInfo(n.Info, infos)
	rel.AddWaiters(n.Waiters, pick(full.Waiters, n.Waiters))
	rel.AddHoldsNaming(n.HoldsNaming, pick(full.HoldsNaming, n.HoldsNaming))
	if n.Open {
		rel.AddOpen(full.Open)
	}
}

// TestDecidedNeedRounds checks that starting from no relations, reading what
// Need lists and calling again completes the set in three rounds, that it
// then equals the set over the complete relations, and that the order in
// which relations are added does not change it.
func TestDecidedNeedRounds(t *testing.T) {
	opts := []coretest.Option{
		coretest.WithUnit(decA, flow.UnitImplementing, coretest.OfTask(decTask), withWork(decWork)),
		coretest.WithUnit(decC, flow.UnitAwaitingStart, coretest.WaitsOn(decWork)),
		coretest.WithUnit(decD, flow.UnitAwaitingStart, coretest.WaitsOn(decTask)),
		coretest.WithUnit(decE, flow.UnitImplementing, coretest.HoldNaming(decA, false)),
		coretest.WithUnit(decFar, flow.UnitAwaitingStart, coretest.OfProject(decFarP), coretest.DependsOn(decA)),
		coretest.WithUnit(decH, flow.UnitImplementing, coretest.OfTask(decTask)),
		coretest.WithUnit(decX, flow.UnitImplementing, coretest.OfTask(decTask2)),
		coretest.WithTask(decTask, flow.TaskAwaitingUnits),
		coretest.WithTask(decTask2, flow.TaskAwaitingUnits),
	}
	pre := coretest.NewSnapshot(testProject, stateNow, opts...)
	full := core.RelationsOf(coretest.NewSnapshot(testProject, stateNow, append(opts, coretest.WithUnit(decNew, flow.UnitAwaitingPlan))...))
	objects := []core.ObjectRef{unitRef(decWork)}
	reg := core.Registered{Changed: []ids.ItemID{decNew}, Flow: []core.FlowWrite{core.TaskRecordWrite{Task: decTask2}}}
	sorted := func(items ...ids.ItemID) []ids.ItemID { return slices.Sorted(slices.Values(items)) }
	wantNeed := []core.Need{
		{Info: sorted(decWork, decNew, decTask2)},
		{Waiters: sorted(decA, decNew, decTask2, decTask), HoldsNaming: sorted(decA, decNew, decTask2, decWork), Open: true},
		{Info: sorted(decC, decD, decE, decFar)},
	}

	var rel core.Relations
	var d core.Decided
	for round := 0; round <= len(wantNeed); round++ {
		d = core.DecidedSet(pre, decInput, objects, reg, rel)
		if round == len(wantNeed) {
			break
		}
		if !reflect.DeepEqual(d.Need, wantNeed[round]) {
			t.Fatalf("round %d: Need = %+v, want %+v", round+1, d.Need, wantNeed[round])
		}
		answer(full, d.Need, &rel)
	}
	want := sorted(decA, decC, decD, decE, decNew, decTask, decTask2, decX)
	checkItems(t, d, want...)
	if whole := core.DecidedSet(pre, decInput, objects, reg, full); !reflect.DeepEqual(d, whole) {
		t.Errorf("after the rounds %+v, over the complete relations %+v", d, whole)
	}

	var upfront core.Relations
	keys := slices.Sorted(maps.Keys(full.Info))
	upfront.AddOpen(full.Open)
	answer(full, core.Need{HoldsNaming: keys}, &upfront)
	answer(full, core.Need{Waiters: keys}, &upfront)
	answer(full, core.Need{Info: keys}, &upfront)
	if got := core.DecidedSet(pre, decInput, objects, reg, upfront); !reflect.DeepEqual(got, d) {
		t.Errorf("relations added up front in another order give %+v, want %+v", got, d)
	}
}

// TestTouchedCoversEveryFlowWrite checks that the touched table names every
// FlowWrite type of TestFlowWriteCoversRecords's list, each once.
func TestTouchedCoversEveryFlowWrite(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "decided.go", nil, 0)
	if err != nil {
		t.Fatalf("parse decided.go: %v", err)
	}
	var cases []string
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "touched" || fn.Recv != nil {
			continue
		}
		for _, stmt := range fn.Body.List {
			sw, ok := stmt.(*ast.TypeSwitchStmt)
			if !ok {
				continue
			}
			for _, clause := range sw.Body.List {
				for _, e := range clause.(*ast.CaseClause).List {
					if id, ok := e.(*ast.Ident); ok {
						cases = append(cases, id.Name)
					}
				}
			}
		}
	}
	var written []string
	for _, r := range flowRecords {
		if r.write != nil {
			written = append(written, reflect.TypeOf(r.write).Name())
		}
	}
	slices.Sort(cases)
	slices.Sort(written)
	if !slices.Equal(cases, written) {
		t.Errorf("touched table cases %q, FlowWrite types %q", cases, written)
	}
}

// TestWrittenOtherObjects checks the objects a next step wrote for besides its
// own (design-flow "处理一条输入"): the touched table's objects of its flow
// writes, sessions left out, and the units and tasks of the project among the
// items its ledger writes changed, a work item standing for its unit, items
// of other projects and items without an answer left out; each object once,
// in the order found, the step's own object never.
func TestWrittenOtherObjects(t *testing.T) {
	session := core.ObjectRef{Kind: core.ObjectSession, ID: "0190a0b2-0000-7000-8000-0000000000f1"}
	flows := []core.FlowWrite{
		core.TaskRecordWrite{Task: decTask},
		core.QueueWrite{Task: decTask2},
		core.EngineRecordWrite{Unit: decA},
		core.ActionWrite{Action: core.ActionRef{Kind: core.ActionEndSession, Object: session, Key: "end"}},
		core.DispatcherWrite{},
		core.MailboxWrite{Task: decTask2},
	}
	info := map[ids.ItemID]port.ItemInfo{
		decB:    {ID: decB, Kind: port.ItemKindUnit, Project: testProject},
		decWork: {ID: decWork, Kind: port.ItemKindWorkItem, Project: testProject, Unit: decC},
		decTask: {ID: decTask, Kind: port.ItemKindTask, Project: testProject},
		decFar:  {ID: decFar, Kind: port.ItemKindUnit, Project: decFarP},
	}
	changed := []ids.ItemID{decB, decWork, decFar, decX, decTask}
	got := core.Written(testProject, taskRef(decTask), flows, changed, info)
	want := []core.ObjectRef{taskRef(decTask2), unitRef(decA), {Kind: core.ObjectProject}, unitRef(decB), unitRef(decC)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Written = %+v, want %+v", got, want)
	}
	if got := core.Written(testProject, unitRef(decC), nil, []ids.ItemID{decWork}, info); len(got) != 0 {
		t.Errorf("a unit's step changing its own work item wrote for %+v, want nothing", got)
	}
}

// TestDecidedSetNamesDispatcherForBatchMember checks that a decided unit that
// is a member of a batch of the snapshot also decides the dispatcher queue,
// and one in no batch does not.
func TestDecidedSetNamesDispatcherForBatchMember(t *testing.T) {
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitAwaitingPlan),
		coretest.WithUnit(decB, flow.UnitAwaitingPlan),
		coretest.WithBatch(core.Batch{No: 1, Task: decTask, Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: decA, Version: 1}}, Since: stateNow}),
	)
	for _, c := range []struct {
		name string
		unit ids.ItemID
		want bool
	}{{"member", decA, true}, {"not in a batch", decB, false}} {
		t.Run(c.name, func(t *testing.T) {
			d := core.DecidedSet(s, decInput, []core.ObjectRef{unitRef(c.unit)}, core.Registered{}, core.RelationsOf(s))
			checkItems(t, d, c.unit)
			if d.Dispatcher != c.want {
				t.Errorf("Dispatcher = %v, want %v", d.Dispatcher, c.want)
			}
		})
	}
}

// TestDecidedSessionResultOwner checks that the result of an action on a
// session, ending it or asking its run to stop, re-decides the session's
// owner as the snapshot read before registration shows it: a unit's reviewer
// session its unit, a task's architect session its task, ended or not, a
// report's triage session its report and the dispatcher session the
// dispatcher queue. A session whose unit has ended, a session the snapshot
// lacks and another input naming a session add nothing.
func TestDecidedSessionResultOwner(t *testing.T) {
	const (
		reviewer, architect, triager = ids.SessionID("session-reviewer"), ids.SessionID("session-architect"), ids.SessionID("session-triager")
		dispatcher, endedU, endedT   = ids.SessionID("session-dispatcher"), ids.SessionID("session-ended-unit"), ids.SessionID("session-ended-task")
		reviewerRun                  = ids.RunID("run-reviewer")
	)
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(decA, flow.UnitInReview), coretest.WithUnit(decB, flow.UnitEnded),
		coretest.WithTask(decTask, flow.TaskDecomposing), coretest.WithTask(decTask2, flow.TaskEnded),
		coretest.WithReport(decR1, flow.ReportTriaging),
		coretest.WithSession(reviewer, port.SessionKindReviewer, unitRef(decA)),
		coretest.WithSession(architect, port.SessionKindArchitect, taskRef(decTask)),
		coretest.WithSession(triager, port.SessionKindTriager, core.ObjectRef{Kind: core.ObjectReport, ID: string(decR1)}),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, core.ObjectRef{Kind: core.ObjectProject}),
		coretest.WithSession(endedU, port.SessionKindReviewer, unitRef(decB)),
		coretest.WithSession(endedT, port.SessionKindArchitect, taskRef(decTask2)))
	result := func(a core.Action) core.Input {
		ref := core.ActionRef{Kind: a.Kind, Key: a.Key, Object: a.Object}
		return coretest.ActionResult(testProject, stateNow, ref, core.ActionOutcome{Status: core.StatusDone})
	}
	end := func(session ids.SessionID) core.Input { return result(core.EndSessionAction(testProject, session)) }
	for _, c := range []struct {
		name       string
		in         core.Input
		items      []ids.ItemID
		reports    []ids.ReportID
		dispatcher bool
	}{
		{name: "unit's reviewer ended", in: end(reviewer), items: []ids.ItemID{decA}},
		{name: "unit's reviewer asked to stop", in: result(core.StopRunAction(testProject, reviewer, reviewerRun)), items: []ids.ItemID{decA}},
		{name: "task's architect ended", in: end(architect), items: []ids.ItemID{decTask}},
		{name: "report's triager ended", in: end(triager), reports: []ids.ReportID{decR1}},
		{name: "dispatcher ended", in: end(dispatcher), dispatcher: true},
		{name: "ended unit's reviewer ended", in: end(endedU)},
		{name: "ended task's architect ended", in: end(endedT), items: []ids.ItemID{decTask2}},
		{name: "session not in the snapshot", in: end("session-gone")},
		{name: "another input naming a session", in: decInput},
	} {
		t.Run(c.name, func(t *testing.T) {
			objects := []core.ObjectRef{{Kind: core.ObjectSession, ID: string(reviewer)}}
			var reg core.Registered
			if p, ok := c.in.Payload.(core.ActionResultInput); ok {
				objects, reg.Actions = []core.ObjectRef{p.Action.Object}, []core.ActionRef{p.Action}
			}
			d := core.DecidedSet(s, c.in, objects, reg, core.RelationsOf(s))
			checkItems(t, d, c.items...)
			if !slices.Equal(d.Reports, c.reports) || d.Dispatcher != c.dispatcher || d.Whole {
				t.Errorf("Reports = %v, Dispatcher = %v, Whole = %v; want %v, %v, false", d.Reports, d.Dispatcher, d.Whole, c.reports, c.dispatcher)
			}
		})
	}
}
