package line_test

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/line/linetest"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const testInput = core.TableInput("测试输入")

var (
	unit2Ref    = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit2)}
	taskRef     = core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	errInjected = errors.New("injected failure")
	// checked is the Prepared the step tests' Checker puts on the input.
	checked = &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult, Cycle: true, CycleItems: []ids.ItemID{unit, unit2}}}}
	// queued is the write of the dispatcher queue's next step in the step tests.
	queued = core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: stepAt}}
)

// stepRig is a rig with a line's seams: the linetest doubles, the rules a
// test adds, a manual clock and the store behind storefake.Failing. The
// router gives the routes newStepRig was given; the loader holds unit and
// unit2 implementing and task awaiting its units; own input 1 is stored.
type stepRig struct {
	*rig
	rules   core.Rules
	router  linetest.Router
	loader  linetest.Loader
	writes  linetest.LedgerWriter
	records linetest.RecordWriter
	actions linetest.ActionRecorder
	waker   linetest.ActionWaker
	prep    *linetest.Preparer
	checker *linetest.Checker
	decide  line.DecideFunc
	failing *storefake.Failing
	ln      *line.Line
}

func newStepRig(t *testing.T, routes ...core.Route) *stepRig {
	t.Helper()
	s := &stepRig{rig: newRig(t)}
	s.failing = storefake.NewFailing(s.store)
	s.ledger.WriteFunc = s.writes.Write
	s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) { return routes, nil }
	s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		return snapshot(p, now, flow.UnitImplementing), nil
	}
	if err := s.rules.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }); err != nil {
		t.Fatalf("SetPrecondition: %v", err)
	}
	s.addInputs(t, pauseControl(1))
	return s
}

func snapshot(p ids.ProjectID, now time.Time, units flow.UnitState) *core.Snapshot {
	return coretest.NewSnapshot(p, now, coretest.WithUnit(unit, units), coretest.WithUnit(unit2, units),
		coretest.WithTask(task, flow.TaskAwaitingUnits))
}

func (s *stepRig) parts() line.Parts {
	p := line.Parts{
		Store: s.failing, Ledger: s.ledger, External: s.external, Train: s.train, Agent: s.agent,
		Rules: &s.rules, Router: &s.router, Loader: &s.loader, Records: &s.records, Actions: &s.actions,
		Decide: s.decide, Waker: &s.waker, Clock: clocktest.New(stepAt),
	}
	if s.prep != nil {
		p.Preparer = s.prep
	}
	if s.checker != nil {
		p.Checker = s.checker
	}
	return p
}

// step handles the project line's next input with one line for the rig's
// life, through the entry the lines run, and returns its entry.
func (s *stepRig) step(t *testing.T) (line.Entry, error) {
	t.Helper()
	if s.ln == nil {
		s.ln = line.NewLine(s.parts(), project)
	}
	e, ok, err := s.ln.Next(s.ctx)
	if !ok && err == nil {
		t.Fatal("Next found no input")
	}
	return e, err
}

func (s *stepRig) mustStep(t *testing.T) line.Entry {
	t.Helper()
	e, err := s.step(t)
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	return e
}

func (s *stepRig) onUnits(t *testing.T, rule core.RegisterRule) {
	t.Helper()
	if err := s.rules.Units.Add(testInput, flow.UnitImplementing, core.WhereOwn, row, rule); err != nil {
		t.Fatalf("Units.Add: %v", err)
	}
}

func planRule(p core.Plan) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return p }
}

func unitRoute(o core.ObjectRef, item int) core.Route {
	return core.Route{Table: core.TableUnits, Input: testInput, Object: o, Item: item}
}

func timerWrite(key string) core.TimerWrite {
	return core.TimerWrite{Key: key, Kind: core.InputTimerRevisit, Object: unitRef, At: at(500)}
}

// seen is one call of a next-step rule.
type seen struct {
	Object   core.ObjectRef
	Snapshot *core.Snapshot
}

// nextRows adds a first next-step row for units in state and for tasks
// awaiting their units; its step writes the object's record. It returns the
// calls of the row.
func (s *stepRig) nextRows(t *testing.T, state flow.UnitState) *[]seen {
	t.Helper()
	got := new([]seen)
	rule := func(snap *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		*got = append(*got, seen{Object: o, Snapshot: snap})
		return core.Next{Object: o, Row: row, Flow: []core.FlowWrite{stepWrite(o)}}, true
	}
	if err := errors.Join(s.rules.UnitNext.Add(state, 1, row, rule), s.rules.TaskNext.Add(flow.TaskAwaitingUnits, 1, row, rule)); err != nil {
		t.Fatalf("adding next-step rows: %v", err)
	}
	return got
}

func stepWrite(o core.ObjectRef) core.FlowWrite {
	if o.Kind == core.ObjectTask {
		return core.TaskRecordWrite{Task: ids.ItemID(o.ID)}
	}
	return core.EngineRecordWrite{Unit: ids.ItemID(o.ID)}
}

func stepOf(o core.ObjectRef) linetest.Write {
	return linetest.Write{Project: project, Write: stepWrite(o), At: stepAt}
}

// registerAll adds a rule that writes to the ledger, puts a timer and
// records an action, and next-step rows, and returns what one step of own
// input 1 commits.
func (s *stepRig) registerAll(t *testing.T) state {
	t.Helper()
	hold := port.PlaceHold{Item: unit, Reason: "step test"}
	check := core.Action{Kind: core.ActionComputeChangeSize, Project: project, Object: unitRef, Key: "step-test:check"}
	s.onUnits(t, planRule(core.Plan{
		Row: row, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{hold},
		Flow: []core.FlowWrite{timerWrite("registered")}, Actions: []core.Action{check},
	}))
	s.nextRows(t, flow.UnitImplementing)
	return state{
		Ledger: []port.LedgerWrite{hold}, Records: []linetest.Write{stepOf(unitRef), stepOf(unit2Ref), stepOf(taskRef)},
		Actions: []core.Action{check}, Timers: []string{"registered"},
		Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}, Wakes: 1,
	}
}

// state is what the line committed: the doubles' writes and actions, the
// project's timer and present stall keys, its positions and the wakes.
type state struct {
	Ledger    []port.LedgerWrite
	Records   []linetest.Write
	Actions   []core.Action
	Timers    []string
	Stalls    []string
	Positions map[flow.InputSource]int64
	Wakes     int
}

func (s *stepRig) check(t *testing.T, want state) {
	t.Helper()
	timers, err := s.store.Timers(s.ctx, nil, store.TimerFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("Timers: %v", err)
	}
	got := state{
		Ledger: s.writes.Writes(), Records: s.records.Writes(), Actions: s.actions.Actions(),
		Positions: s.positions(t, project), Wakes: s.waker.Wakes(),
	}
	for _, x := range timers {
		got.Timers = append(got.Timers, x.Key)
	}
	for _, x := range s.stalls(t, true) {
		got.Stalls = append(got.Stalls, x.Key)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("committed:\n got %+v\nwant %+v", got, want)
	}
}

func (s *stepRig) positions(t *testing.T, p ids.ProjectID) map[flow.InputSource]int64 {
	t.Helper()
	got, err := line.ReadPositions(s.ctx, nil, s.store, p)
	if err != nil {
		t.Fatalf("ReadPositions: %v", err)
	}
	return got
}

func scopes(loads []linetest.Load) []core.Scope {
	var out []core.Scope
	for _, l := range loads {
		out = append(out, l.Scope)
	}
	return out
}

// TestStepCommitsWithPosition checks that a step commits its input's
// registration, the next steps and the position together, and that an entry
// that is no input only moves its source's position.
func TestStepCommitsWithPosition(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	want := s.registerAll(t)
	s.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {{Seq: 4, Kind: port.RunChangeMessageConfirmed, At: at(4), Run: run, Session: session}},
	})
	if e := s.mustStep(t); e.Source != flow.SourceOwn || e.Position != 1 {
		t.Fatalf("first entry %+v, want own input 1", e)
	}
	s.check(t, want)
	if e := s.mustStep(t); e.Source != flow.SourceAgent || e.Position != 4 || e.Input != nil {
		t.Fatalf("second entry %+v, want agent change 4 without input", e)
	}
	want.Positions[flow.SourceAgent] = 4
	s.check(t, want)
	if n := len(s.loader.Loads()); n != 2 {
		t.Errorf("%d loads, want the 2 of the input only", n)
	}
}

// TestStepFailureCommitsNothing checks that a failure at the position rolls
// back the whole step, and that the next step handles the input again once.
func TestStepFailureCommitsNothing(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	want := s.registerAll(t)
	s.failing.Fail("SetPosition", errInjected, 1)
	if _, err := s.step(t); !errors.Is(err, errInjected) {
		t.Fatalf("Step = %v, want the injected failure", err)
	}
	s.check(t, state{Positions: map[flow.InputSource]int64{}})
	if e := s.mustStep(t); e.Source != flow.SourceOwn || e.Position != 1 {
		t.Fatalf("entry after the failure %+v, want own input 1 again", e)
	}
	s.check(t, want)
}

// TestStepRegistrationThenNextStep checks that the next-step stage loads the
// scope DecideFunc returns from the snapshot read before registration and
// the registration, sees the registration's writes, and decides the units
// and then the tasks in id order on that one snapshot.
func TestStepRegistrationThenNextStep(t *testing.T) {
	route := unitRoute(unitRef, 0)
	s := newStepRig(t, route)
	plan := core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{timerWrite("registered")}}
	s.onUnits(t, planRule(plan))
	s.loader.Func = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		timers, err := s.store.Timers(ctx, tx, store.TimerFilter{Projects: []ids.ProjectID{p}})
		if len(timers) > 0 {
			return snapshot(p, now, flow.UnitInReview), err
		}
		return snapshot(p, now, flow.UnitImplementing), err
	}
	decided := core.Scope{Units: []ids.ItemID{unit2, unit}, Tasks: []ids.ItemID{task}}
	var pre *core.Snapshot
	var reg core.Registration
	s.decide = func(_ context.Context, _ *gorm.DB, p *core.Snapshot, r core.Registration) (core.Scope, error) {
		pre, reg = p, r
		return decided, nil
	}
	got := s.nextRows(t, flow.UnitInReview)
	s.mustStep(t)
	loads := s.loader.Loads()
	if len(loads) != 2 || pre != loads[0].Snapshot || !reflect.DeepEqual(loads[1].Scope, decided) {
		t.Fatalf("loads %+v, decided on %p; want the registration's then the decided scope", loads, pre)
	}
	if reg.Input.Identity != pauseControl(1).Identity || !reflect.DeepEqual(reg.Routes, []core.Route{route}) ||
		!reflect.DeepEqual(reg.Plans, []core.Plan{plan}) || !reflect.DeepEqual(reg.Flow, plan.Flow) {
		t.Errorf("registration %+v", reg)
	}
	var objects []core.ObjectRef
	for _, x := range *got {
		objects = append(objects, x.Object)
		if x.Snapshot != loads[1].Snapshot {
			t.Errorf("next step of %v read another snapshot", x.Object)
		}
	}
	if want := []core.ObjectRef{unitRef, unit2Ref, taskRef}; !slices.Equal(objects, want) {
		t.Errorf("decided %v, want %v", objects, want)
	}
}

// TestStepRecordsCarrySnapshotNow checks that each record write of a step's
// registration and next steps reaches the record writer with the Now of the
// snapshots the step's rules read, not the input's instant.
func TestStepRecordsCarrySnapshotNow(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	s.onUnits(t, planRule(plan(stepWrite(unitRef))))
	s.nextRows(t, flow.UnitImplementing)
	s.mustStep(t)
	loads := s.loader.Loads()
	if len(loads) != 2 || !loads[0].Snapshot.Now.Equal(loads[1].Snapshot.Now) || loads[0].Snapshot.Now.Equal(pauseControl(1).At) {
		t.Fatalf("loads %+v, want two at one instant other than the input's", loads)
	}
	writes := s.records.Writes()
	if len(writes) != 4 {
		t.Fatalf("record writes %+v, want the registration's and three next steps'", writes)
	}
	for _, w := range writes {
		if !w.At.Equal(loads[0].Snapshot.Now) {
			t.Errorf("record write %T given %v, want the snapshot's Now %v", w.Write, w.At, loads[0].Snapshot.Now)
		}
	}
}

// TestStepImpossibleCellStalls checks that an input at a cell designated
// impossible leaves a stall record about the route's object and moves on.
func TestStepImpossibleCellStalls(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	if err := s.rules.Units.Add(testInput, flow.UnitImplementing, core.WhereImpossible, row, nil); err != nil {
		t.Fatalf("Units.Add: %v", err)
	}
	s.mustStep(t)
	s.check(t, state{Stalls: []string{"impossible/unit/" + string(unit)}, Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}})
	if st := s.stalls(t, true); len(st) != 1 || st[0].Kind != string(flow.StallImpossible) ||
		!strings.Contains(st[0].Detail, string(flow.UnitImplementing)) {
		t.Errorf("stalls %+v, want one impossible record naming the state", st)
	}
}

// TestStepNoRuleFails checks that a cell without a rule fails the input.
func TestStepNoRuleFails(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	s.nextRows(t, flow.UnitImplementing)
	if _, err := s.step(t); !errors.Is(err, core.ErrNoRule) {
		t.Fatalf("Step = %v, want core.ErrNoRule", err)
	}
	s.check(t, state{Positions: map[flow.InputSource]int64{}})
}

// TestStepMultiItemReload checks that the routes after one that wrote are
// registered on a new load of their objects, and the routes after one that
// wrote nothing on the same snapshot.
func TestStepMultiItemReload(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0), unitRoute(unit2Ref, 1), core.Route{Table: core.TableTasks, Input: testInput, Object: taskRef, Item: 2})
	var saw []*core.Snapshot
	rule := func(snap *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
		saw = append(saw, snap)
		if o == unitRef {
			return core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{timerWrite("first")}}
		}
		return core.Plan{Row: row, Verdict: core.VerdictApply}
	}
	s.onUnits(t, rule)
	if err := s.rules.Tasks.Add(testInput, flow.TaskAwaitingUnits, core.WhereOwn, row, rule); err != nil {
		t.Fatalf("Tasks.Add: %v", err)
	}
	s.mustStep(t)
	loads := s.loader.Loads()
	want := []core.Scope{
		{Units: []ids.ItemID{unit, unit2}, Tasks: []ids.ItemID{task}},
		{Units: []ids.ItemID{unit2}, Tasks: []ids.ItemID{task}},
		{Whole: true},
	}
	if got := scopes(loads); !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded scopes %+v, want %+v", got, want)
	}
	if len(saw) != 3 || saw[0] != loads[0].Snapshot || saw[1] != loads[1].Snapshot || saw[2] != loads[1].Snapshot {
		t.Errorf("routes registered on %v; want the first load, then the second twice", saw)
	}
}

// TestStepReloadsAfterStall checks that the routes after one at an
// impossible cell, which writes a stall record and nothing else, are
// registered on a new load of their objects.
func TestStepReloadsAfterStall(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0), core.Route{Table: core.TableTasks, Input: testInput, Object: taskRef, Item: 1})
	if err := s.rules.Units.Add(testInput, flow.UnitImplementing, core.WhereImpossible, row, nil); err != nil {
		t.Fatalf("Units.Add: %v", err)
	}
	var saw *core.Snapshot
	err := s.rules.Tasks.Add(testInput, flow.TaskAwaitingUnits, core.WhereOwn, row, func(snap *core.Snapshot, _ core.Input, _ core.ObjectRef) core.Plan {
		saw = snap
		return core.Plan{Row: row, Verdict: core.VerdictApply}
	})
	if err != nil {
		t.Fatalf("Tasks.Add: %v", err)
	}
	s.mustStep(t)
	loads := s.loader.Loads()
	want := []core.Scope{{Units: []ids.ItemID{unit}, Tasks: []ids.ItemID{task}}, {Tasks: []ids.ItemID{task}}, {Whole: true}}
	if got := scopes(loads); !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded scopes %+v, want %+v", got, want)
	}
	if saw != loads[1].Snapshot {
		t.Errorf("the task's route registered on %p, want the load after the stall %p", saw, loads[1].Snapshot)
	}
}

// TestStepFinishesActionAfterFirstLoad checks that the action of an action
// result is finished after the snapshot read before registration, which
// shows it unfinished, and that it counts among the registration's actions.
func TestStepFinishesActionAfterFirstLoad(t *testing.T) {
	s := newStepRig(t)
	s.mustStep(t)
	ref := core.ActionRef{Kind: core.ActionStartEngineer, Key: ids.IdempotencyKey("advancing-" + string(unit)), Object: unitRef}
	result := coretest.ActionResult(project, at(50), ref, core.ActionOutcome{Status: core.StatusDone})
	s.addInputs(t, result)
	s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) {
		return []core.Route{unitRoute(unitRef, 0)}, nil
	}
	s.onUnits(t, planRule(core.Plan{Row: row, Verdict: core.VerdictApply}))
	finished := false
	s.actions.FinishFunc = func(core.Input) (bool, error) {
		finished = true
		return true, nil
	}
	s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		var edits []coretest.UnitEdit
		if !finished {
			edits = append(edits, coretest.Advancing(ref.Kind))
		}
		return coretest.NewSnapshot(p, now, coretest.WithUnit(unit, flow.UnitImplementing, edits...)), nil
	}
	var pre *core.Snapshot
	var reg core.Registration
	s.decide = func(_ context.Context, _ *gorm.DB, p *core.Snapshot, r core.Registration) (core.Scope, error) {
		pre, reg = p, r
		return core.Scope{}, nil
	}
	s.ln = nil
	if e := s.mustStep(t); e.Position != 2 {
		t.Fatalf("entry %+v, want own input 2", e)
	}
	var shown *core.ActionRef
	if pre != nil && pre.Units[unit] != nil {
		shown = pre.Units[unit].Flow.Advancing
	}
	if shown == nil || *shown != ref {
		t.Errorf("the snapshot before registration shows the unit's advancing action %+v, want %+v unfinished", shown, ref)
	}
	if !slices.Contains(reg.Actions, ref) || !slices.Equal(s.actions.Finished(), []core.ActionRef{ref}) {
		t.Errorf("registration's actions %v, finished %v; want the action in both", reg.Actions, s.actions.Finished())
	}
}

// TestStepArmsSandboxIdleTimer checks that registering the result of an
// action that needs the project sandbox, ended done, failed or at its retry
// limit, puts the sandbox idle timer due the policy's idle time after the
// step, in the step's transaction, and that the result of a session start,
// one without a place and a project whose idle time is zero put none.
func TestStepArmsSandboxIdleTimer(t *testing.T) {
	const idle = 10 * time.Minute
	for _, c := range []struct {
		name   string
		kind   core.ActionKind
		status core.ActionStatus
		idle   time.Duration
		armed  bool
	}{
		{"step action done", core.ActionCheckSubmission, core.StatusDone, idle, true},
		{"step action failed", core.ActionCheckSubmission, core.StatusFailed, idle, true},
		{"step action at the retry limit", core.ActionCheckSubmission, core.StatusRetryLimit, idle, true},
		{"session start", core.ActionStartEngineer, core.StatusDone, idle, false},
		{"no place", core.ActionCheckSubmission, core.StatusNoSandboxPlace, idle, false},
		{"idle time zero", core.ActionCheckSubmission, core.StatusDone, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStepRig(t)
			s.mustStep(t)
			ref := core.ActionRef{Kind: c.kind, Key: ids.IdempotencyKey("advancing-" + string(unit)), Object: unitRef}
			s.addInputs(t, coretest.ActionResult(project, at(50), ref, core.ActionOutcome{Status: c.status}))
			s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) {
				return []core.Route{unitRoute(unitRef, 0)}, nil
			}
			s.onUnits(t, planRule(core.Plan{Row: row, Verdict: core.VerdictApply}))
			s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
				snap := coretest.NewSnapshot(p, now, coretest.WithUnit(unit, flow.UnitImplementing, coretest.Advancing(ref.Kind)))
				snap.ProjectView.Policy.ProjectSandboxIdle = c.idle
				return snap, nil
			}
			s.ln = nil
			if e := s.mustStep(t); e.Position != 2 {
				t.Fatalf("entry %+v, want own input 2", e)
			}
			timers, err := s.store.Timers(s.ctx, nil, store.TimerFilter{Projects: []ids.ProjectID{project}, Kinds: []string{string(core.InputTimerSandboxIdle)}})
			if err != nil {
				t.Fatalf("Timers: %v", err)
			}
			if !c.armed {
				if len(timers) != 0 {
					t.Errorf("timers %+v, want none", timers)
				}
				return
			}
			if len(timers) != 1 || timers[0].Key != core.SandboxIdleTimerKey || timers[0].Object.Kind != string(core.ObjectProject) ||
				!timers[0].DueAt.Equal(stepAt.Add(idle)) {
				t.Errorf("timers %+v, want %s about the project due at %v", timers, core.SandboxIdleTimerKey, stepAt.Add(idle))
			}
		})
	}
}

// TestStepRecordsProcessedRun checks that a run's outcome records that the
// outcome of the run has been processed, for the role and object the
// snapshot before registration gives its session, at the step's instant and
// among the registration's writes; an outcome of a session that snapshot
// lacks records nothing.
func TestStepRecordsProcessedRun(t *testing.T) {
	s := newStepRig(t)
	s.mustStep(t)
	s.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{port.ProjectStream(project): {
		{Seq: 1, Kind: port.RunChangeOutcome, At: at(50), Run: run, Session: session, Outcome: &port.Outcome{Kind: port.OutcomeNoResult}},
		{Seq: 2, Kind: port.RunChangeOutcome, At: at(51), Run: assistantRun, Session: assistantSession, Outcome: &port.Outcome{Kind: port.OutcomeStopped}},
	}})
	s.agent.RunFunc = func(_ context.Context, _ *gorm.DB, id ids.RunID) (port.RunInfo, error) {
		return port.RunInfo{ID: id}, nil
	}
	s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) {
		return []core.Route{unitRoute(unitRef, 0)}, nil
	}
	s.onUnits(t, planRule(core.Plan{Row: row, Verdict: core.VerdictApply}))
	s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		return coretest.NewSnapshot(p, now, coretest.WithUnit(unit, flow.UnitImplementing),
			coretest.WithSession(session, port.SessionKindEngineer, unitRef)), nil
	}
	var regs []core.Registration
	s.decide = func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, r core.Registration) (core.Scope, error) {
		regs = append(regs, r)
		return core.Scope{}, nil
	}
	s.ln = nil
	s.mustStep(t)
	s.mustStep(t)
	processed := core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: run, Processed: true}
	if got, want := s.records.Writes(), []linetest.Write{{Project: project, Write: processed, At: stepAt}}; !reflect.DeepEqual(got, want) {
		t.Errorf("records written %+v, want %+v", got, want)
	}
	if len(regs) != 2 || !reflect.DeepEqual(regs[0].Flow, []core.FlowWrite{processed}) || len(regs[1].Flow) != 0 {
		t.Errorf("registrations %+v, want the processed run among the first's writes and none in the second", regs)
	}
}

// TestStepSessionResultDecidesOwner checks, with the records loader, that
// the first load of an input holds the session a route names, built from its
// runs, so that the result of ending a reviewer session re-decides the
// session's unit although no route names the unit and nothing else loads it
// (core.DecidedSet).
func TestStepSessionResultDecidesOwner(t *testing.T) {
	s := newStepRig(t)
	s.mustStep(t)
	end := core.EndSessionAction(project, session)
	ref := core.ActionRef{Kind: end.Kind, Key: end.Key, Object: end.Object}
	in := coretest.ActionResult(project, at(50), ref, core.ActionOutcome{Status: core.StatusDone})
	routes, err := core.RouteInput(in, nil)
	if err != nil {
		t.Fatalf("RouteInput: %v", err)
	}
	for _, r := range routes {
		if r.Object.Kind != core.ObjectSession {
			t.Fatalf("route %+v, want only routes to the session", r)
		}
		if err := s.rules.Other.Add(r.Input, row, planRule(core.Plan{Row: row, Verdict: core.VerdictApply})); err != nil {
			t.Fatalf("Other.Add: %v", err)
		}
	}
	s.addInputs(t, in)
	s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) { return routes, nil }

	owner := port.ItemInfo{ID: unit, Kind: port.ItemKindUnit, Project: project, Parent: task, Task: task, Unit: unit, Status: port.StatusStarted}
	s.ledger.ItemsFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.ItemInfo, error) {
		if slices.Contains(list, unit) {
			return []port.ItemInfo{owner}, nil
		}
		return nil, nil
	}
	s.ledger.UnitsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) {
		return []port.UnitValues{{ID: unit, Project: project, Task: task, Title: "unit", Priority: port.PriorityNormal, Status: port.StatusStarted}}, nil
	}
	s.ledger.TasksFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.TaskValues, error) {
		return []port.TaskValues{{ID: task, Project: project, Title: "task", Status: port.StatusStarted, Units: []port.ItemInfo{owner}}}, nil
	}
	s.ledger.ProjectPendingsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.PendingValue, error) {
		return nil, nil
	}
	review := port.RunInfo{
		ID: run, Session: session, Kind: port.SessionKindReviewer, Owner: port.Owner{Project: project, Item: unit},
		StartedAt: at(10), EndedAt: at(20), Outcome: &port.Outcome{Kind: port.OutcomeNoResult},
	}
	s.agent.RunsFunc = func(_ context.Context, _ *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
		match := (len(q.Sessions) == 0 || slices.Contains(q.Sessions, session)) &&
			(len(q.Items) == 0 || slices.Contains(q.Items, unit)) &&
			(len(q.Kinds) == 0 || slices.Contains(q.Kinds, port.SessionKindReviewer))
		if match && q.Ended {
			return []port.RunInfo{review}, nil
		}
		return nil, nil
	}
	s.agent.SessionFunc = func(_ context.Context, _ *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
		return port.SessionInfo{ID: id, State: port.SessionStateEnded}, nil
	}
	s.train.TargetBranchesFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.TargetBranchState, error) {
		return nil, nil
	}
	s.loader.Func = records.NewLoader(s.store, s.ledger, s.agent, s.train, clocktest.New(stepAt)).Load
	s.decide = line.Decide(s.ledger)
	got := s.nextRows(t, flow.UnitImplementing)
	first := len(s.loader.Loads())
	s.ln = nil
	s.mustStep(t)

	loads := s.loader.Loads()
	held := &core.SessionView{Role: port.SessionKindReviewer, Object: unitRef, Ended: true, Latest: run, InvalidRuns: 1}
	if len(loads) <= first {
		t.Fatalf("%d loads, want the step's after the first %d", len(loads), first)
	}
	if got := loads[first].Snapshot.Sessions[session]; !reflect.DeepEqual(got, held) {
		t.Errorf("the first load holds the session the result is routed to as %+v, want %+v", got, held)
	}
	var objects []core.ObjectRef
	for _, x := range *got {
		objects = append(objects, x.Object)
	}
	if want := []core.ObjectRef{unitRef}; !slices.Equal(objects, want) {
		t.Errorf("decided %v, want %v: the ended session's unit", objects, want)
	}
}

// TestStepRegistrationValidated checks that a registration that
// core.Registration.Validate refuses, here with a trigger route naming a
// table input, fails the input and commits nothing.
func TestStepRegistrationValidated(t *testing.T) {
	s := newStepRig(t, core.Route{Table: core.TableTrigger, Input: testInput, Object: unitRef})
	s.decide = func(context.Context, *gorm.DB, *core.Snapshot, core.Registration) (core.Scope, error) {
		t.Error("DecideFunc got a refused registration")
		return core.Scope{}, nil
	}
	if _, err := s.step(t); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("Step = %v, want core.ErrInvalid", err)
	}
	s.check(t, state{Positions: map[flow.InputSource]int64{}})
}

// TestStepTriggerOnly checks that a trigger route calls no rule, reaches
// DecideFunc with the zero plan and its object gets its next step.
func TestStepTriggerOnly(t *testing.T) {
	trigger := core.Route{Table: core.TableTrigger, Object: unitRef}
	s := newStepRig(t, trigger)
	var reg core.Registration
	s.decide = func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, r core.Registration) (core.Scope, error) {
		reg = r
		return core.Scope{Units: []ids.ItemID{unit}}, nil
	}
	s.nextRows(t, flow.UnitImplementing)
	s.mustStep(t)
	if !reflect.DeepEqual(reg.Routes, []core.Route{trigger}) || !reflect.DeepEqual(reg.Plans, []core.Plan{{}}) {
		t.Errorf("registration %+v, want the trigger route with the zero plan", reg)
	}
	s.check(t, state{Records: []linetest.Write{stepOf(unitRef)}, Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}})
}

// TestStepPrepareOutsideTransaction checks that the input is prepared before
// the transaction and handled as prepared, and that a preparation that fails
// or changes what identifies the input leaves the input unhandled.
func TestStepPrepareOutsideTransaction(t *testing.T) {
	s := newStepRig(t)
	outside := false
	s.prep = &linetest.Preparer{Func: func(ctx context.Context, in core.Input) (core.Input, error) {
		outside = errors.Is(db.AfterCommit(ctx, func(context.Context) {}), db.ErrNoAfterCommit)
		in.At = at(77)
		return in, nil
	}}
	var routed core.Input
	s.router.Func = func(_ context.Context, _ *gorm.DB, in core.Input) ([]core.Route, error) {
		routed = in
		return nil, nil
	}
	s.mustStep(t)
	if !outside || !routed.At.Equal(at(77)) || len(s.prep.Inputs()) != 1 {
		t.Errorf("prepared outside a transaction: %v; routed %+v; want the prepared input", outside, routed)
	}
	for _, c := range []struct {
		name    string
		prepare func(context.Context, core.Input) (core.Input, error)
		want    error
	}{
		{"failed", func(context.Context, core.Input) (core.Input, error) { return core.Input{}, errInjected }, errInjected},
		{"identity changed", func(_ context.Context, in core.Input) (core.Input, error) {
			in.Identity += "-changed"
			return in, nil
		}, core.ErrInvalid},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStepRig(t)
			s.prep = &linetest.Preparer{Func: c.prepare}
			if _, err := s.step(t); !errors.Is(err, c.want) {
				t.Fatalf("Step = %v, want %v", err, c.want)
			}
			if n := len(s.loader.Loads()); n > 0 {
				t.Errorf("%d loads after a failed preparation", n)
			}
			s.check(t, state{Positions: map[flow.InputSource]int64{}})
		})
	}
}

// TestStepChecksBeforeRegistration checks that the Checker is called once, in
// the line's transaction with the snapshot read before registration, after
// that read and before the first route is registered, and that the rule of
// every route and the registration get the input it returned.
func TestStepChecksBeforeRegistration(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0), unitRoute(unit2Ref, 1))
	var order []string
	var txs []*gorm.DB
	load := s.loader.Func
	s.loader.Func = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
		order, txs = append(order, "load"), append(txs, tx)
		return load(ctx, tx, p, scope, now)
	}
	s.checker = &linetest.Checker{Func: func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, in core.Input) (core.Input, error) {
		order = append(order, "check")
		in.Prepared = checked
		return in, nil
	}}
	var saw []*core.Prepared
	s.onUnits(t, func(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		order, saw = append(order, "register"), append(saw, in.Prepared)
		return core.Plan{Row: row, Verdict: core.VerdictApply}
	})
	var reg core.Registration
	s.decide = func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, r core.Registration) (core.Scope, error) {
		reg = r
		return core.Scope{}, nil
	}
	s.mustStep(t)
	if want := []string{"load", "check", "register", "register", "load"}; !slices.Equal(order, want) {
		t.Errorf("order %v, want %v", order, want)
	}
	calls, loads := s.checker.Calls(), s.loader.Loads()
	if len(calls) != 1 || len(loads) == 0 || calls[0].Tx != txs[0] || calls[0].Snapshot != loads[0].Snapshot ||
		calls[0].Input.Identity != pauseControl(1).Identity {
		t.Fatalf("checks %+v, want one of own input 1 with the first load's transaction and snapshot", calls)
	}
	if !reflect.DeepEqual(saw, []*core.Prepared{checked, checked}) || reg.Input.Prepared != checked {
		t.Errorf("rules saw %v, registration has %v; want the checked input in both", saw, reg.Input.Prepared)
	}
}

// TestStepCheckFailureCommitsNothing checks that a failed check fails the
// input with its error and rolls back the whole step, and that the next step
// handles the input again once.
func TestStepCheckFailureCommitsNothing(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	want := s.registerAll(t)
	fail := true
	s.checker = &linetest.Checker{Func: func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, in core.Input) (core.Input, error) {
		if fail {
			return core.Input{}, errInjected
		}
		return in, nil
	}}
	if _, err := s.step(t); !errors.Is(err, errInjected) {
		t.Fatalf("Step = %v, want the injected failure", err)
	}
	s.check(t, state{Positions: map[flow.InputSource]int64{}})
	fail = false
	if e := s.mustStep(t); e.Source != flow.SourceOwn || e.Position != 1 {
		t.Fatalf("entry after the failure %+v, want own input 1 again", e)
	}
	s.check(t, want)
	if n := len(s.checker.Calls()); n != 2 {
		t.Errorf("%d checks, want one per attempt", n)
	}
}

// TestStepCheckerKeepsIdentity checks that a check that changes the kind,
// identity or project of the input fails it with core.ErrInvalid before any
// route is registered and commits nothing.
func TestStepCheckerKeepsIdentity(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*core.Input)
	}{
		{"kind", func(in *core.Input) { in.Kind = core.InputControlResumeProject }},
		{"identity", func(in *core.Input) { in.Identity += "-changed" }},
		{"project", func(in *core.Input) { in.Project = project2 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStepRig(t, unitRoute(unitRef, 0))
			registered := false
			s.onUnits(t, func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
				registered = true
				return core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{timerWrite("registered")}}
			})
			s.checker = &linetest.Checker{Func: func(_ context.Context, _ *gorm.DB, _ *core.Snapshot, in core.Input) (core.Input, error) {
				c.change(&in)
				return in, nil
			}}
			if _, err := s.step(t); !errors.Is(err, core.ErrInvalid) || registered {
				t.Fatalf("Step = %v, a route registered: %v; want core.ErrInvalid before registration", err, registered)
			}
			s.check(t, state{Positions: map[flow.InputSource]int64{}})
		})
	}
}

// TestStepWakesExecutorAfterCommit checks that the executor is woken after a
// commit that recorded an action or changed a timer, and not before it,
// after a rollback or for other writes.
func TestStepWakesExecutorAfterCommit(t *testing.T) {
	act := core.Plan{Row: row, Verdict: core.VerdictApply, Actions: []core.Action{
		{Kind: core.ActionComputeChangeSize, Project: project, Object: unitRef, Key: "step-test:check"},
	}}
	for _, c := range []struct {
		name string
		plan core.Plan
		fail bool
		want int
	}{
		{"action", act, false, 1},
		{"timer", core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{timerWrite("t")}}, false, 1},
		{"record", core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{stepWrite(unitRef)}}, false, 0},
		{"rolled back", act, true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStepRig(t, unitRoute(unitRef, 0))
			s.onUnits(t, planRule(c.plan))
			during, load := -1, s.loader.Func
			s.loader.Func = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
				if scope.Whole {
					during = s.waker.Wakes()
				}
				return load(ctx, tx, p, scope, now)
			}
			if c.fail {
				s.failing.Fail("SetPosition", errInjected, 1)
			}
			if _, err := s.step(t); (err != nil) != c.fail {
				t.Fatalf("Step = %v, want failure %v", err, c.fail)
			}
			if during != 0 || s.waker.Wakes() != c.want {
				t.Errorf("wakes %d in the transaction, %d after it; want 0 and %d", during, s.waker.Wakes(), c.want)
			}
		})
	}
}

// TestStepDiscardMovesPosition checks that a discarded input writes nothing
// and moves the position.
func TestStepDiscardMovesPosition(t *testing.T) {
	s := newStepRig(t, unitRoute(unitRef, 0))
	s.onUnits(t, planRule(core.Plan{Row: row, Verdict: core.VerdictDiscard}))
	s.mustStep(t)
	s.check(t, state{Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}})
}

// TestSettleWholeProject checks that the start-up pass decides every unit
// and then every task of the project on one whole-project load, leaves the
// counterparts of other projects alone and moves no position.
func TestSettleWholeProject(t *testing.T) {
	s := newStepRig(t)
	s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		snap := snapshot(p, now, flow.UnitImplementing)
		coretest.WithUnit(coretest.OtherUnit, flow.UnitImplementing, coretest.OfProject(coretest.Originator))(snap)
		return snap, nil
	}
	got := s.nextRows(t, flow.UnitImplementing)
	if err := line.NewLine(s.parts(), project).Settle(s.ctx); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if loads := s.loader.Loads(); !reflect.DeepEqual(scopes(loads), []core.Scope{{Whole: true}}) {
		t.Errorf("loaded scopes %+v, want the whole project once", scopes(loads))
	}
	if len(*got) != 3 {
		t.Errorf("next steps of %+v, want unit, unit2 and task", *got)
	}
	s.check(t, state{Records: []linetest.Write{stepOf(unitRef), stepOf(unit2Ref), stepOf(taskRef)}, Positions: map[flow.InputSource]int64{}})
}

// dispatcherRule registers the dispatcher queue's next step, which writes
// queued, and returns the snapshots it was called on.
func (s *stepRig) dispatcherRule(t *testing.T) *[]*core.Snapshot {
	t.Helper()
	got := new([]*core.Snapshot)
	err := s.rules.SetDispatcherNext(func(snap *core.Snapshot, _ func(core.ActionKind) bool) (core.Next, bool) {
		*got = append(*got, snap)
		return core.Next{Object: projectRef, Row: row, Flow: []core.FlowWrite{queued}}, true
	})
	if err != nil {
		t.Fatalf("SetDispatcherNext: %v", err)
	}
	return got
}

// TestStepDecidesDispatcherQueue checks that the next-step stage decides the
// dispatcher queue after the units and tasks, on their snapshot, when the
// decided scope has the queue or is the whole project, and not otherwise.
func TestStepDecidesDispatcherQueue(t *testing.T) {
	items := core.Scope{Units: []ids.ItemID{unit, unit2}, Tasks: []ids.ItemID{task}}
	queue := items
	queue.Dispatcher = true
	for _, c := range []struct {
		name  string
		scope *core.Scope
		want  bool
	}{
		{"dispatcher", &queue, true},
		{"whole project", nil, true},
		{"without dispatcher", &items, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newStepRig(t)
			if c.scope != nil {
				scope := *c.scope
				s.decide = func(context.Context, *gorm.DB, *core.Snapshot, core.Registration) (core.Scope, error) {
					return scope, nil
				}
			}
			s.nextRows(t, flow.UnitImplementing)
			saw := s.dispatcherRule(t)
			s.mustStep(t)
			records, calls := []linetest.Write{stepOf(unitRef), stepOf(unit2Ref), stepOf(taskRef)}, 0
			if c.want {
				records, calls = append(records, linetest.Write{Project: project, Write: queued, At: stepAt}), 1
			}
			s.check(t, state{Records: records, Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}})
			loads := s.loader.Loads()
			if len(*saw) != calls || (calls > 0 && (*saw)[0] != loads[len(loads)-1].Snapshot) {
				t.Errorf("dispatcher queue decided on %v, want %d time(s) on the next-step load", *saw, calls)
			}
		})
	}
}

// TestStepDecidesWrittenObjectsAgain checks the second round of design-flow
// "处理一条输入": after the next steps, worked out on one load, an object whose
// records the step of another object wrote is decided once more, on a new
// load of just those objects. Here the dispatcher queue's step queues a
// matter for the task, whose own step had waited on the empty queue; the
// second step takes the matter up.
func TestStepDecidesWrittenObjectsAgain(t *testing.T) {
	s := newStepRig(t)
	entry := core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginWritePlan, Since: stepAt, Units: []ids.ItemID{unit}}}
	again := core.Scope{Tasks: []ids.ItemID{task}}
	s.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
		snap := snapshot(p, now, flow.UnitImplementing)
		if reflect.DeepEqual(scope, again) {
			snap.Tasks[task].Queue = []core.QueueEntry{{No: 1, Origin: entry.Entry.Origin, Since: stepAt, Units: entry.Entry.Units}}
		}
		return snap, nil
	}
	var saw []*core.Snapshot
	taskRule := func(snap *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		saw = append(saw, snap)
		if len(snap.Tasks[task].Queue) == 0 {
			return core.Next{}, false
		}
		return core.Next{Object: o, Row: row, Flow: []core.FlowWrite{stepWrite(o)}}, true
	}
	err := errors.Join(s.rules.TaskNext.Add(flow.TaskAwaitingUnits, 1, row, taskRule),
		s.rules.SetDispatcherNext(func(snap *core.Snapshot, _ func(core.ActionKind) bool) (core.Next, bool) {
			if len(snap.Tasks[task].Queue) > 0 {
				return core.Next{}, false
			}
			return core.Next{Object: projectRef, Row: row, Queue: []core.QueueWrite{entry}}, true
		}))
	if err != nil {
		t.Fatalf("adding next-step rules: %v", err)
	}
	s.mustStep(t)
	loads := s.loader.Loads()
	if got := scopes(loads); len(got) != 3 || !reflect.DeepEqual(got[1:], []core.Scope{{Whole: true}, again}) {
		t.Fatalf("loaded scopes %+v, want the registration's, the whole project's and the task's", got)
	}
	if len(saw) != 2 || saw[0] != loads[1].Snapshot || saw[1] != loads[2].Snapshot {
		t.Errorf("task decided on %v, want on the next-step load and then on the task's", saw)
	}
	queued := linetest.Write{Project: project, Write: entry, At: stepAt}
	s.check(t, state{Records: []linetest.Write{queued, stepOf(taskRef)}, Positions: map[flow.InputSource]int64{flow.SourceOwn: 1}})
}

// TestSettleDecidesDispatcherQueue checks that the start-up pass decides the
// dispatcher queue on its whole-project load, after the units and tasks.
func TestSettleDecidesDispatcherQueue(t *testing.T) {
	s := newStepRig(t)
	s.nextRows(t, flow.UnitImplementing)
	saw := s.dispatcherRule(t)
	if err := line.NewLine(s.parts(), project).Settle(s.ctx); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if loads := s.loader.Loads(); len(loads) != 1 || len(*saw) != 1 || (*saw)[0] != loads[0].Snapshot {
		t.Errorf("dispatcher queue decided on %v, want once on the whole-project load", *saw)
	}
	queue := linetest.Write{Project: project, Write: queued, At: stepAt}
	s.check(t, state{Records: []linetest.Write{stepOf(unitRef), stepOf(unit2Ref), stepOf(taskRef), queue}, Positions: map[flow.InputSource]int64{}})
}

// TestSettleAnswersForEndedTasks checks, with the records loader and the
// rules of decide.Rules, that the start-up pass holds the ended tasks that
// have a question or the user's words neither delivered to their architect
// nor answered and resumes each one's architect only to answer (design-flow
// "任务的判定表", row 已结束), and does not hold an ended task whose
// question its architect has got.
func TestSettleAnswersForEndedTasks(t *testing.T) {
	const (
		asked  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000a1")
		told   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000a2")
		handed = ids.ItemID("0190a0b2-0000-7000-8000-0000000000a3")
	)
	s := newStepRig(t)
	sessionOf := func(id ids.ItemID) ids.SessionID { return ids.SessionID("session-" + id) }
	deliveredAt := at(3)
	deliveries := []store.Delivery{
		{Project: project, Kind: string(core.DeliveryQuestion), Ref: "question-a", Session: sessionOf(asked), Item: asked, CreatedAt: at(1)},
		{Project: project, Kind: string(core.DeliveryWords), Ref: "words-b", Session: sessionOf(told), Item: told, CreatedAt: at(2)},
		{
			Project: project, Kind: string(core.DeliveryQuestion), Ref: "question-c", Session: sessionOf(handed), Item: handed,
			DeliveredRun: "run-c", DeliveredAt: &deliveredAt, CreatedAt: at(3),
		},
	}
	err := s.store.Transact(s.ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, d := range deliveries {
			if _, err := s.store.PutDelivery(ctx, tx, d); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PutDelivery: %v", err)
	}
	rules, err := decide.Rules()
	if err != nil {
		t.Fatalf("decide.Rules: %v", err)
	}
	ended := []ids.ItemID{asked, told, handed}
	s.ledger.OpenItemsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return nil, nil }
	s.ledger.ItemsFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.ItemInfo, error) {
		var out []port.ItemInfo
		for _, id := range list {
			if slices.Contains(ended, id) {
				out = append(out, port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: project, Task: id, Status: port.StatusCompleted})
			}
		}
		return out, nil
	}
	s.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
		var out []port.TaskValues
		for _, id := range list {
			if !slices.Contains(ended, id) {
				return nil, &port.NotFoundError{Kind: port.RecordKindItem, ID: string(id)}
			}
			out = append(out, port.TaskValues{ID: id, Project: project, Title: "task", Status: port.StatusCompleted})
		}
		return out, nil
	}
	s.ledger.ProjectPendingsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.PendingValue, error) { return nil, nil }
	s.agent.RunsFunc = func(_ context.Context, _ *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
		var out []port.RunInfo
		for _, id := range q.Items {
			if slices.Contains(ended, id) && q.Ended && (len(q.Kinds) == 0 || slices.Contains(q.Kinds, port.SessionKindArchitect)) {
				out = append(out, port.RunInfo{
					ID: ids.RunID("run-" + id), Session: sessionOf(id), Kind: port.SessionKindArchitect, Owner: port.Owner{Project: project, Item: id},
					StartedAt: at(10), EndedAt: at(20), Outcome: &port.Outcome{Kind: port.OutcomeValidResult},
				})
			}
		}
		return out, nil
	}
	s.agent.SessionFunc = func(_ context.Context, _ *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
		return port.SessionInfo{ID: id, State: port.SessionStateEnded}, nil
	}
	s.train.TargetBranchesFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.TargetBranchState, error) { return nil, nil }
	s.loader.Func = records.NewLoader(s.store, s.ledger, s.agent, s.train, clocktest.New(stepAt)).Load
	parts := s.parts()
	parts.Rules = rules
	if err := line.NewLine(parts, project).Settle(s.ctx); err != nil {
		t.Fatalf("Settle: %v", err)
	}

	loads := s.loader.Loads()
	if len(loads) == 0 {
		t.Fatal("no load")
	}
	if held := slices.Sorted(maps.Keys(loads[0].Snapshot.Tasks)); !slices.Equal(held, []ids.ItemID{asked, told}) {
		t.Errorf("the whole-project load holds tasks %v, want %v: the ended tasks with something to answer", held, []ids.ItemID{asked, told})
	}
	var resumed []ids.ItemID
	for _, a := range s.actions.Actions() {
		b, err := core.DecodeSessionBrief(a)
		if a.Kind != core.ActionStartArchitect || err != nil || b.Purpose != core.PurposeArchitectReplyOnly {
			t.Errorf("action %s about %+v for %q, want only reply-only starts of architects", a.Kind, a.Object, b.Purpose)
			continue
		}
		resumed = append(resumed, ids.ItemID(a.Object.ID))
	}
	if !slices.Equal(resumed, []ids.ItemID{asked, told}) {
		t.Errorf("architects resumed to answer for %v, want %v", resumed, []ids.ItemID{asked, told})
	}
}

// TestServiceLineStep checks that the service line registers its input on a
// load of the empty project and commits its position, without a decided set
// or next steps.
func TestServiceLineStep(t *testing.T) {
	const name = core.TableInput("服务一级的输入")
	s := newStepRig(t, core.Route{Table: core.TableOther, Input: name, Object: core.ObjectRef{Kind: core.ObjectService}})
	s.addInputs(t, coretest.Situation(core.InputSituationNoOutput, "", at(2), run, session))
	write := core.ControlResultWrite{Control: "conversation:service"}
	if err := s.rules.Other.Add(name, row, planRule(core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{write}})); err != nil {
		t.Fatalf("Other.Add: %v", err)
	}
	s.decide = func(context.Context, *gorm.DB, *core.Snapshot, core.Registration) (core.Scope, error) {
		t.Error("the service line decided a scope")
		return core.Scope{}, nil
	}
	got := s.nextRows(t, flow.UnitImplementing)
	e, ok, err := line.NewLine(s.parts(), "").Next(s.ctx)
	if err != nil || !ok || e.Source != flow.SourceOwn || e.Position != 1 {
		t.Fatalf("Step = %+v, %v, %v; want the service's own input 1", e, ok, err)
	}
	if loads := s.loader.Loads(); len(loads) != 1 || loads[0].Project != "" || len(*got) > 0 {
		t.Errorf("loads %+v and next steps %+v; want one load of the empty project and no step", loads, *got)
	}
	if w := s.records.Writes(); !reflect.DeepEqual(w, []linetest.Write{{Write: write, At: stepAt}}) {
		t.Errorf("records %+v, want the service's write", w)
	}
	if p := s.positions(t, ""); !reflect.DeepEqual(p, map[flow.InputSource]int64{flow.SourceOwn: 1}) {
		t.Errorf("service positions %v, want own 1", p)
	}
}

// TestRegisterLoadsNamedRecords checks that registration loads, with the
// objects of its routes, the records its input names, on the first load and
// on the reload after a route that wrote, on a project line and on the
// service line, and that the load of the next steps names none.
func TestRegisterLoadsNamedRecords(t *testing.T) {
	s := newStepRig(t)
	s.mustStep(t)
	before := len(s.loader.Loads())
	ref := core.ActionRef{
		Kind: core.ActionStopRun, Key: ids.IdempotencyKey("stop-run/" + string(run)),
		Object: core.ObjectRef{Kind: core.ObjectSession, ID: string(session)},
	}
	s.addInputs(t, coretest.ActionResult(project, at(50), ref, core.ActionOutcome{Status: core.StatusDone}))
	s.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) {
		return []core.Route{unitRoute(unitRef, 0), unitRoute(unit2Ref, 1)}, nil
	}
	s.onUnits(t, func(_ *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
		p := core.Plan{Row: row, Verdict: core.VerdictApply}
		if o == unitRef {
			p.Flow = []core.FlowWrite{timerWrite("named")}
		}
		return p
	})
	s.ln = nil
	s.mustStep(t)
	sessions, actions := []ids.SessionID{session}, []ids.IdempotencyKey{ref.Key}
	want := []core.Scope{
		{Units: []ids.ItemID{unit, unit2}, Sessions: sessions, Actions: actions},
		{Units: []ids.ItemID{unit2}, Sessions: sessions, Actions: actions},
		{Whole: true},
	}
	if got := scopes(s.loader.Loads()[before:]); !reflect.DeepEqual(got, want) {
		t.Errorf("project line loaded scopes %+v, want %+v", got, want)
	}

	const name = core.TableInput("服务一级的输入")
	svc := newStepRig(t, core.Route{Table: core.TableOther, Input: name, Object: core.ObjectRef{Kind: core.ObjectService}})
	svc.addInputs(t, coretest.Situation(core.InputSituationNoOutput, "", at(2), run, session))
	if err := svc.rules.Other.Add(name, row, planRule(core.Plan{Row: row, Verdict: core.VerdictApply})); err != nil {
		t.Fatalf("Other.Add: %v", err)
	}
	if _, _, err := line.NewLine(svc.parts(), "").Next(svc.ctx); err != nil {
		t.Fatalf("service line Next: %v", err)
	}
	want = []core.Scope{{Sessions: sessions, Runs: []ids.RunID{run}}}
	if got := scopes(svc.loader.Loads()); !reflect.DeepEqual(got, want) {
		t.Errorf("service line loaded scopes %+v, want %+v", got, want)
	}
}
