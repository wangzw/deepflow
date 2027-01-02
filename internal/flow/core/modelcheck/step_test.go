package modelcheck_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	taskRef    = core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	reportRef  = core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}
	projectRef = core.ObjectRef{Kind: core.ObjectProject}
	revisit    = coretest.Timer(core.InputTimerRevisit, project, t0, "revisit-1", unitRef)
)

// quiet returns a model whose stages route no input and give no next step.
func quiet() *modelcheck.Model {
	return &modelcheck.Model{Stages: modelcheck.Stages{
		Routes: func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) { return nil, nil },
		Register: func(*core.Snapshot, core.Input, core.Route) (core.Plan, error) {
			return core.Plan{}, errors.New("no route was given")
		},
		Next: func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) { return core.Next{}, false, nil },
	}}
}

func moves(t *testing.T, m *modelcheck.Model, w *modelcheck.World) []modelcheck.Move {
	t.Helper()
	var out []modelcheck.Move
	if err := m.Moves(w, func(mv modelcheck.Move) { out = append(out, mv) }); err != nil {
		t.Fatalf("moves: %v", err)
	}
	return out
}

func labels(ms []modelcheck.Move) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.Label
	}
	return out
}

// take returns the move labelled label.
func take(t *testing.T, ms []modelcheck.Move, label string) modelcheck.Move {
	t.Helper()
	for _, m := range ms {
		if m.Label == label {
			return m
		}
	}
	t.Fatalf("no move %q among %q", label, labels(ms))
	return modelcheck.Move{}
}

func delivery(in core.Input) string { return string(in.Kind) + " " + in.Identity }

// TestStagesPrepare checks the preparation stage of design-flow
// "计划的生效": it reads the world before the input's run is ended, routing
// and the registration of every route get the input it returns, and the step
// records that input. An error of the stage, an input of another identity
// and an invalid preparation fail the processing; without the stage the
// input is processed as it is.
func TestStagesPrepare(t *testing.T) {
	const run = ids.RunID("0190a0b2-0000-7000-8000-0000000000b6")
	engineer := modelcheck.Session{Role: modelcheck.RoleEngineer, Object: unitRef}
	w := newWorld(t)
	if err := w.BeginRun(session, engineer, run, ""); err != nil {
		t.Fatal(err)
	}
	in, err := w.EndRun(run, port.Outcome{Kind: port.OutcomeStopped})
	if err != nil {
		t.Fatal(err)
	}
	w.Pending = []core.Input{in}
	prepared := &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult}}}
	var (
		running            []bool
		routed, registered []*core.Prepared
	)
	stages := func(prepare func(*modelcheck.World, core.Input) (core.Input, error)) *modelcheck.Model {
		routed, registered = nil, nil
		return &modelcheck.Model{Stages: modelcheck.Stages{
			Prepare: prepare,
			Routes: func(_ *core.Snapshot, _ []modelcheck.ActionRecord, x core.Input) ([]core.Route, error) {
				routed = append(routed, x.Prepared)
				return []core.Route{
					{Table: core.TableUnits, Input: "fixture-a", Object: unitRef},
					{Table: core.TableUnits, Input: "fixture-b", Object: unitRef},
				}, nil
			},
			Register: func(_ *core.Snapshot, x core.Input, _ core.Route) (core.Plan, error) {
				registered = append(registered, x.Prepared)
				return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
			},
			Next: func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) { return core.Next{}, false, nil },
		}}
	}
	with := func(edit func(*core.Input)) func(*modelcheck.World, core.Input) (core.Input, error) {
		return func(pw *modelcheck.World, x core.Input) (core.Input, error) {
			_, busy := pw.Runs[engineer]
			running = append(running, busy)
			x.Prepared = prepared
			edit(&x)
			return x, nil
		}
	}

	mv := take(t, moves(t, stages(with(func(*core.Input) {})), w), delivery(in))
	equal(t, "runs in progress the stage saw", running, []bool{true})
	equal(t, "preparation routing got", routed, []*core.Prepared{prepared})
	equal(t, "preparations the routes' registrations got", registered, []*core.Prepared{prepared, prepared})
	equal(t, "step's preparation", mv.Step.Input.Prepared, prepared)

	mv = take(t, moves(t, stages(nil), w), delivery(in))
	equal(t, "preparation without the stage", []*core.Prepared{mv.Step.Input.Prepared, routed[0]}, []*core.Prepared{nil, nil})

	for _, tc := range []struct {
		name    string
		prepare func(*modelcheck.World, core.Input) (core.Input, error)
		want    string
	}{
		{"stage error", func(*modelcheck.World, core.Input) (core.Input, error) { return core.Input{}, errors.New("no copy") }, "no copy"},
		{"another identity", with(func(x *core.Input) { x.Identity += "-other" }), "changed its kind, identity or project"},
		{"invalid preparation", with(func(x *core.Input) {
			x.Prepared = &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult}, {Key: core.CheckResult}}}
		}), "prepared check"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := stages(tc.prepare).Moves(w, func(modelcheck.Move) {})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("moves: %v, want an error with %q", err, tc.want)
			}
			equal(t, "routes of a failed preparation", len(routed), 0)
		})
	}
}

// TestStepRegistersThenDecides checks the order of design-flow
// "处理一条输入": each route is registered on the world its earlier routes
// left, the decided set gets the snapshot from before registration and the
// items changed, and the next stage reads the registration's writes; without
// a decided-set stage every open object of the project is decided again.
func TestStepRegistersThenDecides(t *testing.T) {
	w := newWorld(t)
	w.Pending = []core.Input{revisit}
	versions := func(s *core.Snapshot) int { return len(s.Units[unit].Ledger.Versions) }
	before := versions(w.Snapshot)
	routes := []core.Route{
		{Table: core.TableUnits, Input: "fixture-a", Object: unitRef},
		{Table: core.TableUnits, Input: "fixture-b", Object: unitRef},
		{Table: core.TableTrigger, Object: taskRef},
	}
	var (
		sawB, sawDecided, sawNext int
		objects, decided          []core.ObjectRef
		changed                   []ids.ItemID
	)
	m := &modelcheck.Model{Stages: modelcheck.Stages{
		Routes: func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) { return routes, nil },
		Register: func(s *core.Snapshot, _ core.Input, r core.Route) (core.Plan, error) {
			if r.Input == "fixture-a" {
				return core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{port.RegisterPlanVersion{Item: unit, Digest: "d"}}}, nil
			}
			sawB = versions(s)
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
		},
		Decided: func(s *core.Snapshot, _ core.Input, objs []core.ObjectRef, reg core.Registered, rel core.Relations) core.Decided {
			sawDecided, objects, changed = versions(s), objs, reg.Changed
			if len(rel.Info[unit].Project) == 0 {
				t.Error("the relations lack the unit")
			}
			return core.Decided{Items: []ids.ItemID{task}}
		},
		Next: func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
			sawNext, decided = versions(s), append(decided, o)
			return core.Next{Object: o, Row: row, Flow: []core.FlowWrite{core.TaskRecordWrite{Task: task, ArchitectReturned: true}}}, true, nil
		},
	}}
	mv := take(t, moves(t, m, w), delivery(revisit))
	equal(t, "plan versions the second route saw", sawB, before+1)
	equal(t, "plan versions the decided set saw", sawDecided, before)
	equal(t, "plan versions the next stage saw", sawNext, before+1)
	equal(t, "objects given to the decided set", objects, []core.ObjectRef{unitRef, taskRef})
	equal(t, "items changed", changed, []ids.ItemID{unit})
	equal(t, "objects decided", decided, []core.ObjectRef{taskRef})
	equal(t, "step's objects", mv.Step.Objects, decided)
	equal(t, "next step applied", mv.To.Snapshot.Tasks[task].ArchitectReturned, true)
	equal(t, "pending after, before", []int{len(mv.To.Pending), len(w.Pending)}, []int{0, 1})

	t.Run("every open object", func(t *testing.T) {
		const counterpart = ids.ItemID("0190a0b2-0000-7000-8000-0000000000c1")
		done := ids.ReportID("0190a0b2-0000-7000-8000-0000000000c2")
		s := coretest.NewSnapshot(project, t0,
			coretest.WithTask(task, flow.TaskAwaitingUnits),
			coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
			coretest.WithUnit(coretest.OtherUnit, flow.UnitEnded, coretest.OfTask(task)),
			coretest.WithUnit(counterpart, flow.UnitImplementing, coretest.OfProject(coretest.Originator)),
			coretest.WithReport(report, flow.ReportTriaging),
			coretest.WithReport(done, flow.ReportCompleted),
			coretest.WithFault("main", core.FaultInvestigating),
			coretest.WithFault("next", core.FaultNone),
		)
		w, err := modelcheck.NewWorld(s, &fixtureLedger{})
		if err != nil {
			t.Fatalf("new world: %v", err)
		}
		w.Pending, m.Stages.Decided, decided = []core.Input{revisit}, nil, nil
		mv := take(t, moves(t, m, w), delivery(revisit))
		main := core.ObjectRef{Kind: core.ObjectTargetBranch, ID: "main"}
		open := []core.ObjectRef{unitRef, taskRef, reportRef, projectRef, main}
		equal(t, "objects decided, the task again for the others' writes", decided, append(slices.Clone(open), taskRef))
		equal(t, "step's objects", mv.Step.Objects, open)
		equal(t, "step's objects decided again", mv.Step.Again, []core.ObjectRef{taskRef})
	})
}

// queueingNext is a next stage over newWorld's objects: the project queues a
// matter for the task while the task's queue is empty; the task waits while
// its queue is empty and otherwise takes the matter out of its queue, also
// writing the unit's engine record when other is set. It records the objects
// decided and the entries the task's queue showed each time.
func queueingNext(other bool, decided *[]core.ObjectRef, queued *[]int) func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) {
	entry := core.QueueEntry{Origin: flow.OriginWritePlan, Since: t0, Units: []ids.ItemID{unit}}
	return func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		*decided = append(*decided, o)
		n := len(s.Tasks[task].Queue)
		switch o.Kind {
		case core.ObjectTask:
			*queued = append(*queued, n)
			if n == 0 {
				return core.Next{}, false, nil
			}
			next := core.Next{Object: o, Row: row, Queue: []core.QueueWrite{{Task: task, Entry: s.Tasks[task].Queue[0], Removed: true}}}
			if other {
				next.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: unit}}
			}
			return next, true, nil
		case core.ObjectProject:
			if n == 0 {
				return core.Next{Object: o, Row: row, Queue: []core.QueueWrite{{Task: task, Entry: entry}}}, true, nil
			}
		}
		return core.Next{}, false, nil
	}
}

// TestStepDecidesWrittenObjectsAgain checks the second round of design-flow
// "处理一条输入": the next steps are worked out on one snapshot, and an object
// whose records the step of another object wrote is decided once more on the
// world those steps left. Here the project's step queues a matter for the
// task, whose own step had waited on the empty queue; the second step takes
// the matter up. The objects only their own steps wrote are not decided
// again.
func TestStepDecidesWrittenObjectsAgain(t *testing.T) {
	w := newWorld(t)
	w.Pending = []core.Input{revisit}
	var (
		decided []core.ObjectRef
		queued  []int
	)
	m := quiet()
	m.Stages.Next = queueingNext(false, &decided, &queued)
	mv := take(t, moves(t, m, w), delivery(revisit))
	equal(t, "objects decided", decided, []core.ObjectRef{unitRef, taskRef, reportRef, projectRef, taskRef})
	equal(t, "entries the task's steps saw", queued, []int{0, 1})
	equal(t, "entries left in the task's queue", len(mv.To.Snapshot.Tasks[task].Queue), 0)
	equal(t, "steps applied", len(mv.Step.Next), 2)
	equal(t, "objects decided again", mv.Step.Again, []core.ObjectRef{taskRef})
}

// TestSecondRoundWritesOwnRecords checks that the framework reports a
// second-round step that writes another object's records, with the
// shortest trace: here the task, decided again after the project queued a
// matter for it, also writes the unit's engine record.
func TestSecondRoundWritesOwnRecords(t *testing.T) {
	w := newWorld(t)
	w.Pending = []core.Input{revisit}
	var (
		decided []core.ObjectRef
		queued  []int
	)
	m := quiet()
	m.Stages.Next = queueingNext(true, &decided, &queued)
	sc := modelcheck.Scenario{
		Name: "second round writes another object's records", World: w, Stages: m.Stages,
		Ceiling: 20, NoAgreement: true, Goal: func(*modelcheck.World) bool { return true },
	}
	planted(t, sc, "the second round's step of task "+string(task)+" wrote the records of unit "+string(unit), 1)
}

// TestWholeScopeSecondRoundWritesOwnRecords checks that the framework also
// reports a second-round step that writes another object's records when
// only deciding every open object reaches it. While the task's record says
// that the architect returned, the task's step clears that and writes the
// unit's engine record, and the report's step writes the task's record back
// as it was. The decided set gives the task alone, and the unit, decided
// again, waits. Over every open object the report's step, worked out on the
// same snapshot, undoes the task's, so the task is decided again and writes
// the unit's record in the second round. Both scopes end in the same world,
// so the agreement holds, and there every object waits.
func TestWholeScopeSecondRoundWritesOwnRecords(t *testing.T) {
	w := newWorld(t)
	w.Pending = []core.Input{revisit}
	m := quiet()
	m.Stages.Decided = func(*core.Snapshot, core.Input, []core.ObjectRef, core.Registered, core.Relations) core.Decided {
		return core.Decided{Items: []ids.ItemID{task}}
	}
	m.Stages.Next = func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		n := core.Next{Object: o, Row: row}
		if !s.Tasks[task].ArchitectReturned {
			return n, true, nil
		}
		switch o {
		case taskRef:
			n.Flow = []core.FlowWrite{core.TaskRecordWrite{Task: task}, core.EngineRecordWrite{Unit: unit}}
		case reportRef:
			n.Flow = []core.FlowWrite{core.TaskRecordWrite{Task: task, ArchitectReturned: true}}
		}
		return n, true, nil
	}
	sc := modelcheck.Scenario{
		Name: "second round over every open object writes another object's records", World: w, Stages: m.Stages,
		Ceiling: 20, Goal: func(*modelcheck.World) bool { return true },
	}
	planted(t, sc, "over every open object: after input "+delivery(revisit)+
		" the second round's step of task "+string(task)+" wrote the records of unit "+string(unit), 1)
}

// TestStepReportsStallAndUnregistered checks that a cell that cannot occur
// and a cell with no rule are recorded on the step, the first with its stall
// record, and that any other error of the stage fails the move.
func TestStepReportsStallAndUnregistered(t *testing.T) {
	w := newWorld(t)
	w.Pending = []core.Input{revisit}
	stall := core.Route{Table: core.TableUnits, Input: "fixture-stall", Object: unitRef}
	none := core.Route{Table: core.TableTasks, Input: "fixture-none", Object: taskRef}
	m := quiet()
	m.Stages.Routes = func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) {
		return []core.Route{stall, none}, nil
	}
	m.Stages.Register = func(_ *core.Snapshot, _ core.Input, r core.Route) (core.Plan, error) {
		if r == stall {
			return core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: "cannot occur"}}, nil
		}
		return core.Plan{}, fmt.Errorf("%w: cell fixture-none/awaiting-units", core.ErrNoRule)
	}
	mv := take(t, moves(t, m, w), delivery(revisit))
	equal(t, "stalls", mv.Step.Stalls, []core.Route{stall})
	if len(mv.Step.Unregistered) != 1 || !errors.Is(mv.Step.Unregistered[0], core.ErrNoRule) {
		t.Errorf("unregistered %v, want the cell without a rule", mv.Step.Unregistered)
	}
	var records []core.StallWrite
	for _, r := range mv.To.Records.Stalls {
		records = append(records, r)
	}
	equal(t, "stall records", records, []core.StallWrite{{Kind: flow.StallImpossible, Object: unitRef, Detail: "cannot occur"}})

	m.Stages.Register = func(*core.Snapshot, core.Input, core.Route) (core.Plan, error) {
		return core.Plan{}, errors.New("broken rule")
	}
	if err := m.Moves(w, func(modelcheck.Move) {}); err == nil {
		t.Error("a failing registration stage gave no error")
	}
}

// TestStepRegistersResultBeforeFinishing checks what registration reads of
// the action a done result finishes (design-flow "处理一条输入"): routing and
// the first route read the snapshot from before the action was finished, a
// route after one that wrote or stalled reads it again and sees the action
// finished, a route after one that wrote nothing does not, and the next stage
// sees it finished.
func TestStepRegistersResultBeforeFinishing(t *testing.T) {
	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks, outcome(core.StatusDone, ""))
	done := take(t, moves(t, m, take(t, moves(t, m, w), "begin start-engineer start-1").To), "end start-engineer start-1 done").To
	advancing := func(s *core.Snapshot) string {
		if a := s.Units[unit].Flow.Advancing; a != nil {
			return string(a.Key)
		}
		return "none"
	}
	plans := map[core.TableInput]core.Plan{
		"fixture-discard": {Row: row, Verdict: core.VerdictDiscard},
		"fixture-write":   plan([]core.FlowWrite{core.TaskRecordWrite{Task: task, ArchitectReturned: true}}),
		"fixture-stall":   {Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: "cannot occur"}},
		"fixture-read":    {Row: row, Verdict: core.VerdictDiscard},
	}
	for _, tc := range []struct {
		name   string
		inputs []core.TableInput
		// want is what routing and then each route's registration read.
		want []string
	}{
		{"after a write", []core.TableInput{"fixture-discard", "fixture-write", "fixture-read"}, []string{"start-1", "start-1", "start-1", "none"}},
		{"after a stall", []core.TableInput{"fixture-stall", "fixture-read"}, []string{"start-1", "start-1", "none"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := []core.Route{{Table: core.TableTrigger, Object: taskRef}}
			for _, in := range tc.inputs {
				routes = append(routes, core.Route{Table: core.TableUnits, Input: in, Object: unitRef})
			}
			var saw, next []string
			m.Stages.Routes = func(s *core.Snapshot, _ []modelcheck.ActionRecord, _ core.Input) ([]core.Route, error) {
				saw = append(saw, advancing(s))
				return routes, nil
			}
			m.Stages.Register = func(s *core.Snapshot, _ core.Input, r core.Route) (core.Plan, error) {
				saw = append(saw, advancing(s))
				return plans[r.Input], nil
			}
			m.Stages.Next = func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
				if o == unitRef {
					next = append(next, advancing(s))
				}
				return core.Next{}, false, nil
			}
			read := take(t, moves(t, m, done), delivery(result(1, core.StatusDone)))
			equal(t, "advancing action routing and each registration read", saw, tc.want)
			equal(t, "advancing action the next stage read", next, []string{"none"})
			equal(t, "registered actions, phase after", []any{read.Step.Registered.Actions, read.To.Actions[0].Phase},
				[]any{[]core.ActionRef{start.Ref()}, modelcheck.PhaseFinished})
		})
	}
}

// TestStreamsDeliverInOrder checks that the ledger, train and external
// streams are delivered in order, skipping what belongs to another project,
// and that a tool's ledger write joins the end of the ledger stream.
func TestStreamsDeliverInOrder(t *testing.T) {
	w := newWorld(t)
	change := func(n int64, p ids.ProjectID) port.LedgerChange {
		return port.LedgerChange{Number: n, Project: p, Item: unit, Kind: port.LedgerChangeEvent, At: t0}
	}
	event := func(seq int64) port.TrainEvent {
		return port.TrainEvent{Project: project, Seq: seq, Kind: port.TrainEventSandboxUnusable, At: t0, Payload: port.SandboxUnusablePayload{}}
	}
	external := func(n int64) port.ExternalChange {
		return port.ExternalChange{Number: n, Project: project, Kind: port.ExternalChangeKindTokenRestored, At: t0}
	}
	w.Changes = []port.LedgerChange{change(1, project), change(2, coretest.Originator), change(3, project)}
	w.TrainEvents = []port.TrainEvent{event(1), event(2)}
	w.External = []port.ExternalChange{external(1), external(2)}
	m := quiet()
	m.Sources = []modelcheck.Source{{Name: "tool", Events: func(*modelcheck.World) []modelcheck.Event {
		return []modelcheck.Event{{Label: "plan", Apply: func(w *modelcheck.World) ([]core.Input, error) {
			_, err := w.WriteLedger(port.RegisterPlanVersion{Item: unit, Digest: "d"})
			return nil, err
		}}}
	}}}
	ledger := func(c port.LedgerChange) string { return delivery(coretest.Ledger(project, t0, c)) }
	train := func(e port.TrainEvent) string { return delivery(coretest.Train(project, t0, e)) }
	ext := func(c port.ExternalChange) string { return delivery(coretest.External(project, t0, c)) }

	equal(t, "moves", labels(moves(t, m, w)), []string{ledger(change(1, project)), train(event(1)), ext(external(1)), "tool: plan"})
	first := take(t, moves(t, m, w), ledger(change(1, project)))
	if in, ok := first.Step.Input.Payload.(core.LedgerInput); !ok || first.Step.Input.Project != project || in.Change.Number != 1 {
		t.Errorf("input processed %+v, want change 1 for the project", first.Step.Input)
	}
	third := take(t, moves(t, m, first.To), ledger(change(3, project)))
	equal(t, "ledger stream after change 3", len(third.To.Changes), 0)
	take(t, moves(t, m, take(t, moves(t, m, w), train(event(1))).To), train(event(2)))
	take(t, moves(t, m, take(t, moves(t, m, w), ext(external(1))).To), ext(external(2)))

	wrote := take(t, moves(t, m, w), "tool: plan").To
	if n := len(wrote.Changes); n != 4 || wrote.Changes[3].Detail.EventKind != port.EventPlanRegistered {
		t.Errorf("ledger stream %+v, want the plan registered last", wrote.Changes)
	}
	equal(t, "plan versions", len(wrote.Snapshot.Units[unit].Ledger.Versions), len(w.Snapshot.Units[unit].Ledger.Versions)+1)
}

// TestBudgetsLimitAdverseEvents checks that an event, outcome, time move or
// restart of a budget class is offered only while the class has budget left,
// and that taking it spends one.
func TestBudgetsLimitAdverseEvents(t *testing.T) {
	w := newWorld(t)
	apply(t, w, core.TimerWrite{Key: "revisit-1", Kind: core.InputTimerRevisit, Object: unitRef, At: t1})
	check := action(core.ActionCheckSubmission, "check-1")
	w.Actions = append(w.Actions, modelcheck.ActionRecord{Action: check, Phase: modelcheck.PhaseBegun, Begun: true})
	w.Budgets = map[string]int{"return": 1, "failure": 0, modelcheck.ClassTime: 0, modelcheck.ClassRestart: 1}
	m := quiet()
	none := func(*modelcheck.World) ([]core.Input, error) { return nil, nil }
	m.Sources = []modelcheck.Source{{Name: "user", Events: func(*modelcheck.World) []modelcheck.Event {
		return []modelcheck.Event{{Label: "go", Apply: none}, {Label: "return", Class: "return", Apply: none}}
	}}}
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionCheckSubmission: {
		Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
			return []modelcheck.Outcome{
				{Outcome: core.ActionOutcome{Status: core.StatusDone}},
				{Outcome: core.ActionOutcome{Status: core.StatusFailed}, Class: "failure"},
			}
		},
	}}
	equal(t, "moves", labels(moves(t, m, w)), []string{"end check-submission check-1 done", "user: go", "user: return", "restart"})
	returned := take(t, moves(t, m, w), "user: return").To
	equal(t, "budgets after a return", returned.Budgets["return"], 0)
	equal(t, "moves after a return", labels(moves(t, m, returned)), []string{"end check-submission check-1 done", "user: go", "restart"})
	restarted := take(t, moves(t, m, w), "restart").To
	equal(t, "moves after a restart", labels(moves(t, m, restarted)), []string{"begin check-submission check-1", "user: go", "user: return"})
}

// TestTimePassesToDueTimes checks that time moves to the earliest due time the
// world holds, a next try included, and that the timers due then become
// pending inputs, until nothing is due.
func TestTimePassesToDueTimes(t *testing.T) {
	w := newWorld(t)
	w.Budgets = map[string]int{modelcheck.ClassTime: 4}
	branch := core.ObjectRef{Kind: core.ObjectTargetBranch, ID: "main"}
	apply(t, w,
		core.TimerWrite{Key: "revisit-1", Kind: core.InputTimerRevisit, Object: unitRef, At: t2},
		core.TimerWrite{Key: "fetch-1", Kind: core.InputTimerFetchTargetBranch, Object: branch, At: t1},
	)
	half := t0.Add(30 * time.Minute)
	w.Actions = append(w.Actions, modelcheck.ActionRecord{
		Action: action(core.ActionCheckSubmission, "check-1"), Phase: modelcheck.PhaseRecorded,
		Status: core.StatusFailed, Tries: 1, Failures: 1, NextTryAt: half,
	})
	m := quiet()
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionCheckSubmission: {}}
	at := func(t time.Time) string { return "time " + t.Format(time.RFC3339Nano) }

	retry := take(t, moves(t, m, w), at(half)).To
	equal(t, "now, pending, timers at the next try", []any{retry.Snapshot.Now, len(retry.Pending), len(retry.Timers)}, []any{half, 0, 2})
	fetch := take(t, moves(t, m, retry), at(t1)).To
	equal(t, "pending at t1", fetch.Pending, []core.Input{coretest.Timer(core.InputTimerFetchTargetBranch, project, t1, "fetch-1", branch)})
	equal(t, "budget at t1", fetch.Budgets[modelcheck.ClassTime], 2)
	if fetch.Snapshot.Units[unit].Flow.NextLook == nil {
		t.Error("the revisit timer lost its next look before it fell due")
	}
	look := take(t, moves(t, m, fetch), at(t2)).To
	equal(t, "pending at t2", look.Pending[1:], []core.Input{coretest.Timer(core.InputTimerRevisit, project, t2, "revisit-1", unitRef)})
	equal(t, "timers, next look at t2", []any{len(look.Timers), look.Snapshot.Units[unit].Flow.NextLook}, []any{0, (*time.Time)(nil)})
	for _, mv := range moves(t, m, look) {
		if mv.Class == modelcheck.ClassTime {
			t.Errorf("time moved to %s with nothing due", mv.Label)
		}
	}
}

// TestRoutingShowsDroppedRuns processes a control naming a run the world
// dropped: the routing stage's snapshot shows it as an ended run of its
// session without an outcome, as agent answers about any run it began, while
// the snapshot the registration reads and the world's own do not hold it.
func TestRoutingShowsDroppedRuns(t *testing.T) {
	w := newWorld(t)
	first := dropFirstRun(t, w)
	var routed, registered *core.Snapshot
	m := quiet()
	m.Stages.Routes = func(s *core.Snapshot, _ []modelcheck.ActionRecord, _ core.Input) ([]core.Route, error) {
		routed = s
		return []core.Route{{Table: core.TableUnits, Input: "fixture", Object: unitRef}}, nil
	}
	m.Stages.Register = func(s *core.Snapshot, _ core.Input, _ core.Route) (core.Plan, error) {
		registered = s
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
	}
	in := coretest.Control(project, t0, "interrupt", flow.InterruptRun{Run: first})
	w.Pending = append(w.Pending, in)
	after := take(t, moves(t, m, w), delivery(in)).To
	equal(t, "the dropped run as routing reads it", routed.Runs[first], &core.RunView{ID: first, Session: session, Ended: true})
	if registered.Runs[first] != nil || after.Snapshot.Runs[first] != nil {
		t.Errorf("run %s shown to the registration %v, in the world %v", first, registered.Runs[first], after.Snapshot.Runs[first])
	}
}

// TestProcessShowsNamedActions processes the result of an action: the first
// route is registered on a snapshot that holds the action record the input
// names, For and status included and not finished, the second, after the
// first wrote, on one that shows it finished, and the next stage reads no
// action records.
func TestProcessShowsNamedActions(t *testing.T) {
	w := newWorld(t)
	a := action(core.ActionCheckCredentials, "check")
	a.Object, a.For = projectRef, "pending-1"
	w.Actions = append(w.Actions, modelcheck.ActionRecord{Action: a, Phase: modelcheck.PhaseRecorded, Status: core.StatusDone, Tries: 1})
	in := coretest.ActionResult(project, t0, a.Ref(), core.ActionOutcome{Status: core.StatusDone})
	var seen []*core.ActionView
	m := quiet()
	m.Stages.Routes = func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) {
		return []core.Route{{Table: core.TableUnits, Input: "first", Object: unitRef}, {Table: core.TableUnits, Input: "second", Object: unitRef}}, nil
	}
	m.Stages.Register = func(s *core.Snapshot, _ core.Input, r core.Route) (core.Plan, error) {
		seen = append(seen, s.Actions[a.Key])
		if r.Input == "first" {
			return plan([]core.FlowWrite{core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: t0}}}), nil
		}
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
	}
	var next []map[ids.IdempotencyKey]*core.ActionView
	m.Stages.Next = func(s *core.Snapshot, _ core.ObjectRef) (core.Next, bool, error) {
		next = append(next, s.Actions)
		return core.Next{}, false, nil
	}
	w.Pending = append(w.Pending, in)
	after := take(t, moves(t, m, w), delivery(in)).To
	view := core.ActionView{Ref: a.Ref(), For: "pending-1", Status: core.StatusDone}
	finished := view
	finished.Finished = true
	equal(t, "the action record each route read", seen, []*core.ActionView{&view, &finished})
	for _, got := range next {
		if len(got) > 0 {
			t.Errorf("the next stage read action records %v", got)
		}
	}
	if len(after.Snapshot.Actions) > 0 {
		t.Errorf("the world keeps action records %v", after.Snapshot.Actions)
	}
}
