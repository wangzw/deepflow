package modelcheck_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	run      = ids.RunID("0190a0b2-0000-7000-8000-0000000000b6")
	otherRun = ids.RunID("0190a0b2-0000-7000-8000-0000000000b7")
)

var (
	engineer = modelcheck.Session{Role: modelcheck.RoleEngineer, Object: unitRef}
	start    = action(core.ActionStartEngineer, "start-1")
)

func outcome(s core.ActionStatus, class string) modelcheck.Outcome {
	return modelcheck.Outcome{Outcome: core.ActionOutcome{Status: s}, Class: class}
}

func result(try int, s core.ActionStatus) core.Input { return resultOf(start, try, s) }

// resultOf returns the result of a's try with status s.
func resultOf(a core.Action, try int, s core.ActionStatus) core.Input {
	in := coretest.ActionResult(project, t0, a.Ref(), core.ActionOutcome{Status: s})
	p, _ := in.Payload.(core.ActionResultInput)
	p.Try = try
	in.Payload, in.Identity = p, p.Identity()
	return in
}

// starter returns a model whose engineer start begins its session's run and
// ends with the outcomes given, and a world with that start recorded; the
// re-check says due while *due holds and counts its calls in *rechecks.
func starter(t *testing.T, due *bool, rechecks *int, outcomes ...modelcheck.Outcome) (*modelcheck.Model, *modelcheck.World) {
	t.Helper()
	m := quiet()
	m.Stages.Recheck = func(s *core.Snapshot, a core.Action) (bool, error) {
		*rechecks++
		if s.Units[unit] == nil || a.Key != start.Key {
			t.Errorf("re-check of %s on a snapshot without the unit", a.Key)
		}
		return *due, nil
	}
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionStartEngineer: {
		Begin: func(w *modelcheck.World, _ modelcheck.ActionRecord) error {
			w.Runs = map[modelcheck.Session]ids.RunID{engineer: run}
			return nil
		},
		Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome { return outcomes },
	}}
	w := newWorld(t)
	var out modelcheck.Applied
	if err := w.ApplyPlan(plan(nil, start), unitRef, &out); err != nil {
		t.Fatalf("recording the start: %v", err)
	}
	return m, w
}

// TestExecutionPhasesAndRecheck checks the two transitions of an execution:
// beginning re-checks a session start and, no longer due, records it as not
// executed; ending records the outcome and queues its result, and only
// reading a latest done result finishes the action. It also checks the retry
// limit, the model every recorded kind needs and the order of train
// operations on one object.
func TestExecutionPhasesAndRecheck(t *testing.T) {
	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks, outcome(core.StatusDone, ""), outcome(core.StatusFailed, "failure"))
	w.Budgets = map[string]int{"failure": 2}
	w.Snapshot.ProjectView.Policy.Loops.ActionRetries = 1
	begin, end := "begin start-engineer start-1", "end start-engineer start-1 "

	begun := take(t, moves(t, m, w), begin).To
	r := begun.Actions[0]
	equal(t, "phase, begun, rechecks, run", []any{r.Phase, r.Begun, rechecks, begun.Runs[engineer]}, []any{modelcheck.PhaseBegun, true, 1, run})

	done := take(t, moves(t, m, begun), end+"done").To
	r = done.Actions[0]
	equal(t, "done: phase, status, tries, begun", []any{r.Phase, r.Status, r.Tries, r.Begun}, []any{modelcheck.PhaseRecorded, core.StatusDone, 1, false})
	equal(t, "done: pending", done.Pending, []core.Input{result(1, core.StatusDone)})
	if done.Snapshot.Units[unit].Flow.Advancing == nil {
		t.Error("the unit lost its advancing action before its result was read")
	}
	for _, mv := range moves(t, m, done) {
		if strings.HasPrefix(mv.Label, "begin") {
			t.Errorf("a done action was begun again: %s", mv.Label)
		}
	}
	read := take(t, moves(t, m, done), delivery(result(1, core.StatusDone)))
	equal(t, "read: phase, advancing, finished", []any{read.To.Actions[0].Phase, read.To.Snapshot.Units[unit].Flow.Advancing, read.Step.Registered.Actions},
		[]any{modelcheck.PhaseFinished, (*core.ActionRef)(nil), []core.ActionRef{start.Ref()}})

	failed := take(t, moves(t, m, begun), end+"failed").To
	r = failed.Actions[0]
	equal(t, "failed: status, failures, counted", []any{r.Status, r.Failures, r.Counted}, []any{core.StatusFailed, 1, 1})
	kept := take(t, moves(t, m, failed), delivery(result(1, core.StatusFailed))).To
	equal(t, "failed result read: phase", kept.Actions[0].Phase, modelcheck.PhaseRecorded)
	limit := take(t, moves(t, m, take(t, moves(t, m, failed), begin).To), end+"failed").To
	r = limit.Actions[0]
	equal(t, "limit: status, tries, counted", []any{r.Status, r.Tries, r.Counted}, []any{core.StatusRetryLimit, 2, 2})
	equal(t, "limit: result", limit.Pending[1], result(2, core.StatusRetryLimit))

	due = false
	skipped := take(t, moves(t, m, w), begin).To
	r = skipped.Actions[0]
	equal(t, "not due: phase, status, runs", []any{r.Phase, r.Status, len(skipped.Runs)}, []any{modelcheck.PhaseRecorded, core.StatusNotExecuted, 0})
	equal(t, "not due: pending", skipped.Pending, []core.Input{result(1, core.StatusNotExecuted)})

	m.Actions = nil
	if err := m.Moves(w, func(modelcheck.Move) {}); err == nil || !strings.Contains(err.Error(), string(core.ActionStartEngineer)) {
		t.Errorf("a recorded kind without a model gave %v, want an error naming the kind", err)
	}

	lane := newWorld(t)
	hold, release := action(core.ActionHoldOnTrain, "hold-1"), action(core.ActionReleaseOnTrain, "release-1")
	var out modelcheck.Applied
	if err := lane.ApplyPlan(plan(nil, hold, release), unitRef, &out); err != nil {
		t.Fatalf("recording the train operations: %v", err)
	}
	doneOnly := func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
		return []modelcheck.Outcome{outcome(core.StatusDone, "")}
	}
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionHoldOnTrain: {Outcomes: doneOnly}, core.ActionReleaseOnTrain: {Outcomes: doneOnly}}
	equal(t, "train operations", labels(moves(t, m, lane)), []string{"begin hold-on-train hold-1"})
	held := take(t, moves(t, m, take(t, moves(t, m, lane), "begin hold-on-train hold-1").To), "end hold-on-train hold-1 done").To
	take(t, moves(t, m, held), "begin release-on-train release-1")
}

// TestRestartReexecutesWithoutRecheck checks that a restart returns a begun
// execution to be sent again under the same key without the re-check, lets
// its model see the earlier begin, and decides the whole project again; a
// start whose outcome is unknown is also sent again without the re-check.
func TestRestartReexecutesWithoutRecheck(t *testing.T) {
	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks, outcome(core.StatusStartUnknown, "unknown"))
	var resends []bool
	begin := m.Actions[core.ActionStartEngineer].Begin
	m.Actions[core.ActionStartEngineer] = modelcheck.ActionModel{
		Begin: func(w *modelcheck.World, r modelcheck.ActionRecord) error {
			resends = append(resends, r.Begun)
			return begin(w, r)
		},
		Outcomes: m.Actions[core.ActionStartEngineer].Outcomes,
	}
	var decided []core.ObjectRef
	m.Stages.Next = func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		decided = append(decided, o)
		return core.Next{}, false, nil
	}
	w.Budgets = map[string]int{modelcheck.ClassRestart: 1, "unknown": 1}
	beginLabel := "begin start-engineer start-1"

	begun := take(t, moves(t, m, w), beginLabel).To
	decided = nil
	restart := take(t, moves(t, m, begun), "restart")
	r := restart.To.Actions[0]
	equal(t, "after the restart: phase, begun", []any{r.Phase, r.Begun}, []any{modelcheck.PhaseRecorded, true})
	equal(t, "decided after the restart", []any{decided, restart.Step.Objects}, []any{[]core.ObjectRef{unitRef, taskRef, reportRef, projectRef}, decided})
	resent := take(t, moves(t, m, restart.To), beginLabel)
	equal(t, "rechecks, resends, running", []any{rechecks, resends, resent.Running}, []any{1, []bool{false, true}, (*modelcheck.Session)(nil)})

	unknown := take(t, moves(t, m, begun), "end start-engineer start-1 start-unknown").To
	take(t, moves(t, m, unknown), beginLabel)
	equal(t, "rechecks after an unknown start", rechecks, 1)
}

// TestResendKeptUntilReached checks that a resend ending before the
// downstream call, with a failure that started nothing or a wait, keeps
// Begun, also when the failure is recorded as retry-limit, so the next
// execution is a resend again and not re-checked; a first execution ending
// so is re-checked next time.
func TestResendKeptUntilReached(t *testing.T) {
	nothing := modelcheck.Outcome{Outcome: core.ActionOutcome{Status: core.StatusFailed, NothingStarted: true}}
	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks, nothing, outcome(core.StatusNoSandboxPlace, ""))
	w.Budgets = map[string]int{modelcheck.ClassRestart: 1}
	w.Snapshot.ProjectView.Policy.Loops.ActionRetries = 1
	begin, end := "begin start-engineer start-1", "end start-engineer start-1 "
	first := take(t, moves(t, m, w), begin).To
	due = false
	next := func(w *modelcheck.World) modelcheck.ActionRecord { return take(t, moves(t, m, w), begin).To.Actions[0] }

	failed := take(t, moves(t, m, first), end+"failed").To
	equal(t, "after a first execution: next status", next(failed).Status, core.StatusNotExecuted)
	resent := take(t, moves(t, m, take(t, moves(t, m, first), "restart").To), begin).To
	for _, s := range []core.ActionStatus{core.StatusFailed, core.StatusNoSandboxPlace} {
		r := next(take(t, moves(t, m, resent), end+string(s)).To)
		equal(t, "after a resend ended "+string(s)+": next phase, begun", []any{r.Phase, r.Begun}, []any{modelcheck.PhaseBegun, true})
	}
	again := take(t, moves(t, m, take(t, moves(t, m, resent), end+"failed").To), begin).To
	r := take(t, moves(t, m, again), end+"failed").To.Actions[0]
	equal(t, "at the limit: status, begun", []any{r.Status, r.Begun}, []any{core.StatusRetryLimit, true})
}

// TestRunsPerSession checks the session each start is for, that beginning a
// start while its session has a run is recorded for property 3, and that
// reading its run's result ends the run.
func TestRunsPerSession(t *testing.T) {
	for kind, want := range map[core.ActionKind]modelcheck.Session{
		core.ActionStartEngineer:     {Role: modelcheck.RoleEngineer, Object: unitRef},
		core.ActionStartReview:       {Role: modelcheck.RoleReview, Object: unitRef},
		core.ActionExportAndCheckFix: {Role: modelcheck.RoleReview, Object: unitRef},
		core.ActionStartArchitect:    {Role: modelcheck.RoleArchitect, Object: taskRef},
		core.ActionStartDispatcher:   {Role: modelcheck.RoleDispatcher, Object: projectRef},
		core.ActionStartTriage:       {Role: modelcheck.RoleTriage, Object: reportRef},
	} {
		a := core.Action{Kind: kind, Project: project, Object: want.Object, Key: "k"}
		if got, ok := modelcheck.SessionOf(a); !ok || got != want {
			t.Errorf("session of %s = %+v, %v; want %+v", kind, got, ok, want)
		}
	}
	if s, ok := modelcheck.SessionOf(action(core.ActionPrepareWorktree, "p")); ok {
		t.Errorf("prepare-worktree is for session %+v", s)
	}

	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks)
	if mv := take(t, moves(t, m, w), "begin start-engineer start-1"); mv.Running != nil {
		t.Errorf("a start without a run in progress recorded %+v", *mv.Running)
	}
	w.Runs = map[modelcheck.Session]ids.RunID{engineer: run}
	if mv := take(t, moves(t, m, w), "begin start-engineer start-1"); mv.Running == nil || *mv.Running != engineer {
		t.Errorf("a start while its session runs recorded %v, want the engineer session", mv.Running)
	}

	other, own := coretest.Run(project, t0, otherRun, session, "", nil), coretest.Run(project, t0, run, session, "", nil)
	w.Pending = []core.Input{other, own}
	equal(t, "runs after another run's result", take(t, moves(t, m, w), delivery(other)).To.Runs, map[modelcheck.Session]ids.RunID{engineer: run})
	equal(t, "runs after its own result", len(take(t, moves(t, m, w), delivery(own)).To.Runs), 0)
}

// runOf returns the state of the run on o as s shows it.
func runOf(s *core.Snapshot, o core.ObjectRef) flow.RunState {
	switch o.Kind {
	case core.ObjectUnit:
		return s.Units[ids.ItemID(o.ID)].Flow.Run
	case core.ObjectTask:
		return s.Tasks[ids.ItemID(o.ID)].Run
	case core.ObjectReport:
		return s.Reports[ids.ReportID(o.ID)].Run
	}
	return ""
}

// TestRunStatesFollowRuns checks that the snapshot shows the runs of the
// sessions the engine starts (design-flow "现状的构成", row 单元上的运行): a
// run is running on its object once it begins, still running on the
// snapshot its result is registered on, and none once that result is
// processed, unless another session of the object has a run.
func TestRunStatesFollowRuns(t *testing.T) {
	objects := []core.ObjectRef{unitRef, taskRef, reportRef}
	for _, kind := range []core.ActionKind{
		core.ActionStartEngineer, core.ActionStartReview, core.ActionExportAndCheckFix,
		core.ActionStartArchitect, core.ActionStartTriage, core.ActionStartDispatcher,
	} {
		a := core.Action{Kind: kind, Project: project, Key: ids.IdempotencyKey("start-" + kind)}
		a.Object = map[core.ObjectKind]core.ObjectRef{
			core.ObjectUnit: unitRef, core.ObjectTask: taskRef, core.ObjectReport: reportRef, core.ObjectProject: {Kind: core.ObjectProject},
		}[kind.Props().Object]
		s, _ := modelcheck.SessionOf(a)
		m := quiet()
		m.Stages.Recheck = func(*core.Snapshot, core.Action) (bool, error) { return true, nil }
		m.Actions = map[core.ActionKind]modelcheck.ActionModel{kind: {Begin: func(w *modelcheck.World, _ modelcheck.ActionRecord) error {
			w.Runs = map[modelcheck.Session]ids.RunID{s: run}
			return nil
		}}}
		w := newWorld(t)
		if err := w.ApplyPlan(plan(nil, a), a.Object, &modelcheck.Applied{}); err != nil {
			t.Fatalf("recording %s: %v", kind, err)
		}
		begun := take(t, moves(t, m, w), "begin "+string(kind)+" "+string(a.Key)).To
		var got, want []flow.RunState
		for _, o := range objects {
			got = append(got, runOf(begun.Snapshot, o))
			if o == a.Object {
				want = append(want, flow.RunRunning)
			} else {
				want = append(want, "")
			}
		}
		equal(t, string(kind)+": run states of the unit, the task and the report", got, want)
	}

	due, rechecks := true, 0
	m, w := starter(t, &due, &rechecks)
	begun := take(t, moves(t, m, w), "begin start-engineer start-1").To
	other, own := coretest.Run(project, t0, otherRun, session, "", nil), coretest.Run(project, t0, run, session, "", nil)
	begun.Pending = []core.Input{own}
	var saw, next []flow.RunState
	m.Stages.Routes = func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) {
		return []core.Route{
			{Table: core.TableUnits, Input: "fixture-write", Object: unitRef},
			{Table: core.TableUnits, Input: "fixture-read", Object: unitRef},
		}, nil
	}
	m.Stages.Register = func(s *core.Snapshot, _ core.Input, r core.Route) (core.Plan, error) {
		saw = append(saw, runOf(s, unitRef))
		if r.Input == "fixture-write" {
			return plan([]core.FlowWrite{core.TaskRecordWrite{Task: task, ArchitectReturned: true}}), nil
		}
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
	}
	m.Stages.Next = func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		if o == unitRef {
			next = append(next, runOf(s, unitRef))
		}
		return core.Next{}, false, nil
	}
	ended := take(t, moves(t, m, begun), delivery(own)).To
	equal(t, "run state each route read, the next stage read, after", []any{saw, next, runOf(ended.Snapshot, unitRef)},
		[]any{[]flow.RunState{flow.RunRunning, flow.RunNone}, []flow.RunState{flow.RunNone}, flow.RunNone})

	const reviewSession = ids.SessionID("0190a0b2-0000-7000-8000-0000000000b8")
	review := modelcheck.Session{Role: modelcheck.RoleReview, Object: unitRef}
	both := begun.Clone()
	both.Sessions[reviewSession], both.Runs[review] = review, otherRun
	begun.Pending = []core.Input{other}
	equal(t, "run state after another run's result", runOf(take(t, moves(t, m, begun), delivery(other)).To.Snapshot, unitRef), flow.RunRunning)
	equal(t, "run state after the engineer's result while the review runs",
		runOf(take(t, moves(t, m, both), delivery(own)).To.Snapshot, unitRef), flow.RunRunning)
}

// TestResultFinishesAtLatestTry checks that reading a done result finishes
// its action only when it is the latest outcome recorded (design-flow
// "核心数据结构", row 动作记录): an action restarted after a done outcome and
// failed since stays unfinished and advancing when the earlier result is
// read, and its next done result finishes it.
func TestResultFinishesAtLatestTry(t *testing.T) {
	check := action(core.ActionCheckSubmission, "check-1")
	m := quiet()
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionCheckSubmission: {
		Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
			return []modelcheck.Outcome{outcome(core.StatusDone, ""), outcome(core.StatusFailed, "")}
		},
	}}
	w := newWorld(t)
	w.Snapshot.ProjectView.Policy.Loops.ActionRetries = 3
	if err := w.ApplyPlan(plan(nil, check), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("recording the check: %v", err)
	}
	execute := func(w *modelcheck.World, s core.ActionStatus) *modelcheck.World {
		t.Helper()
		begun := take(t, moves(t, m, w), "begin check-submission check-1").To
		return take(t, moves(t, m, begun), "end check-submission check-1 "+string(s)).To
	}
	done := execute(w, core.StatusDone)
	apply(t, done, core.ActionWrite{Action: check.Ref(), Restart: true})
	earlier := take(t, moves(t, m, execute(done, core.StatusFailed)), delivery(resultOf(check, 1, core.StatusDone)))
	r := earlier.To.Actions[0]
	equal(t, "earlier done read: phase, tries, advancing, finished",
		[]any{r.Phase, r.Tries, earlier.To.Snapshot.Units[unit].Flow.Advancing != nil, earlier.Step.Registered.Actions},
		[]any{modelcheck.PhaseRecorded, 2, true, []core.ActionRef(nil)})
	latest := take(t, moves(t, m, execute(earlier.To, core.StatusDone)), delivery(resultOf(check, 3, core.StatusDone)))
	equal(t, "latest done read: phase, finished", []any{latest.To.Actions[0].Phase, latest.Step.Registered.Actions},
		[]any{modelcheck.PhaseFinished, []core.ActionRef{check.Ref()}})
}

// TestRetryLimitAndRestart checks that an action whose counted failures pass
// the retry limit is not executed again and holds its object's train lane,
// before and after its result is read (design-flow "各状态通用的规定", row
// 重试到上限), and that an action write restarting it lets it execute again
// with its count started over.
func TestRetryLimitAndRestart(t *testing.T) {
	hold, release := action(core.ActionHoldOnTrain, "hold-1"), action(core.ActionReleaseOnTrain, "release-1")
	outcomes := func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
		return []modelcheck.Outcome{outcome(core.StatusDone, ""), outcome(core.StatusFailed, "")}
	}
	m := quiet()
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionHoldOnTrain: {Outcomes: outcomes}, core.ActionReleaseOnTrain: {Outcomes: outcomes}}
	w := newWorld(t)
	w.Snapshot.ProjectView.Policy.Loops.ActionRetries = 1
	if err := w.ApplyPlan(plan(nil, hold, release), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("recording the train operations: %v", err)
	}
	beginHold := "begin hold-on-train hold-1"
	execute := func(w *modelcheck.World, s core.ActionStatus) *modelcheck.World {
		t.Helper()
		return take(t, moves(t, m, take(t, moves(t, m, w), beginHold).To), "end hold-on-train hold-1 "+string(s)).To
	}
	limit := execute(execute(w, core.StatusFailed), core.StatusFailed)
	equal(t, "status at the limit", limit.Actions[0].Status, core.StatusRetryLimit)
	read := take(t, moves(t, m, limit), delivery(resultOf(hold, 2, core.StatusRetryLimit))).To
	for _, c := range []struct {
		name string
		w    *modelcheck.World
	}{{"at the limit", limit}, {"with its result read", read}} {
		for _, mv := range moves(t, m, c.w) {
			if strings.HasPrefix(mv.Label, "begin") {
				t.Errorf("%s: %s", c.name, mv.Label)
			}
		}
	}

	apply(t, read, core.ActionWrite{Action: hold.Ref(), Restart: true})
	again := execute(read, core.StatusFailed)
	r := again.Actions[0]
	equal(t, "failed after the restart: status, counted, failures", []any{r.Status, r.Counted, r.Failures}, []any{core.StatusFailed, 1, 3})
	take(t, moves(t, m, execute(again, core.StatusDone)), "begin release-on-train release-1")
}

// TestUncountedOnlyWhenRetriedByCause checks that an execution may end with
// an uncounted outcome only when it failed and its kind retries by cause
// (core.ActionProps.RetriesByCause), and that such a failure adds to
// Failures and not to Counted.
func TestUncountedOnlyWhenRetriedByCause(t *testing.T) {
	for _, tc := range []struct {
		kind   core.ActionKind
		status core.ActionStatus
		ok     bool
	}{
		{core.ActionCheckSubmission, core.StatusFailed, true},
		{core.ActionCheckSubmission, core.StatusDone, false},
		{core.ActionHoldOnTrain, core.StatusFailed, false},
	} {
		name := "uncounted " + string(tc.status) + " of " + string(tc.kind)
		m := quiet()
		m.Actions = map[core.ActionKind]modelcheck.ActionModel{tc.kind: {
			Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
				return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: tc.status, Uncounted: true}}}
			},
		}}
		w := newWorld(t)
		w.Actions = append(w.Actions, modelcheck.ActionRecord{Action: action(tc.kind, "a-1"), Phase: modelcheck.PhaseBegun, Begun: true})
		var got []modelcheck.Move
		err := m.Moves(w, func(mv modelcheck.Move) { got = append(got, mv) })
		switch {
		case tc.ok && err != nil:
			t.Errorf("%s: %v", name, err)
		case tc.ok:
			r := take(t, got, "end "+string(tc.kind)+" a-1 "+string(tc.status)).To.Actions[0]
			equal(t, name+": failures, counted", []int{r.Failures, r.Counted}, []int{1, 0})
		case err == nil:
			t.Errorf("%s was recorded", name)
		}
	}
}

// TestRunRecordsFollowProcessing checks that processing a run's outcome
// records the run as processed for the role and object its session has in
// the snapshot before registration, among the step's registered writes,
// while the first route still reads the run as current; and that the
// object's run shows running while its record holds a current run, after
// agent ended the run included, and none once the outcome is processed.
func TestRunRecordsFollowProcessing(t *testing.T) {
	w := newWorld(t)
	if err := w.BeginRun(session, engineer, run, ""); err != nil {
		t.Fatalf("BeginRun: %v", err)
	}
	apply(t, w, core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: run})
	in, err := w.EndRun(run, port.Outcome{Kind: port.OutcomeNoResult})
	if err != nil {
		t.Fatalf("EndRun: %v", err)
	}
	equal(t, "run state once the run ended with its outcome pending", w.Snapshot.Units[unit].Flow.Run, flow.RunRunning)
	w.Pending = []core.Input{in}
	m := quiet()
	var saw []core.RunRecord
	m.Stages.Routes = func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) {
		return []core.Route{{Table: core.TableUnits, Input: "fixture-read", Object: unitRef}}, nil
	}
	m.Stages.Register = func(s *core.Snapshot, _ core.Input, _ core.Route) (core.Plan, error) {
		saw = append(saw, s.RunRecordOf(unitRef, port.SessionKindEngineer))
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}, nil
	}
	mv := take(t, moves(t, m, w), delivery(in))
	after := mv.To.Snapshot.Units[unit].Flow
	processed := core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: run, Processed: true}
	equal(t, "record the route read, writes registered, record and run state after",
		[]any{saw, mv.Step.Registered.Flow, after.RunRecords, after.Run},
		[]any{
			[]core.RunRecord{{Current: run}},
			[]core.FlowWrite{processed},
			map[port.SessionKind]core.RunRecord{port.SessionKindEngineer: {Processed: run}},
			flow.RunNone,
		})
}
