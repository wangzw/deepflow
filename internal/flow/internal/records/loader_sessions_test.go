package records_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func listed[T ~string](list []T, v T) bool { return len(list) == 0 || slices.Contains(list, v) }

// sessionAgent answers the reads of agent as agent does: Runs by RunQuery's
// matching rules, a run without an outcome running; Session with the state in
// states, and an unknown session for any other; Run from runs.
func sessionAgent(states map[ids.SessionID]port.SessionState, runs ...port.RunInfo) *porttest.Agent {
	return &porttest.Agent{
		RunsFunc: func(_ context.Context, _ *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
			var out []port.RunInfo
			for _, r := range runs {
				if listed(q.Sessions, r.Session) && listed(q.Items, r.Owner.Item) && listed(q.Kinds, r.Kind) &&
					(r.Outcome == nil && q.Running || r.Outcome != nil && q.Ended) {
					out = append(out, r)
				}
			}
			return out, nil
		},
		SessionFunc: func(_ context.Context, _ *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
			st, ok := states[id]
			if !ok {
				return port.SessionInfo{}, fmt.Errorf("%w: %s", port.ErrUnknownSession, id)
			}
			return port.SessionInfo{ID: id, State: st}, nil
		},
		RunFunc: func(_ context.Context, _ *gorm.DB, id ids.RunID) (port.RunInfo, error) {
			i := slices.IndexFunc(runs, func(r port.RunInfo) bool { return r.ID == id })
			if i < 0 {
				return port.RunInfo{}, fmt.Errorf("%w: %s", port.ErrUnknownRun, id)
			}
			return runs[i], nil
		},
	}
}

// ended returns r ended at at(n) with an outcome of kind.
func ended(r port.RunInfo, kind port.OutcomeKind, n int) port.RunInfo {
	r.EndedAt, r.Outcome = at(n), &port.Outcome{Kind: kind}
	return r
}

func view(r port.RunInfo, stopAsked bool) *core.RunView {
	return &core.RunView{ID: r.ID, Session: r.Session, StartedAt: r.StartedAt, Ended: r.Outcome != nil, StopAsked: stopAsked, Outcome: r.Outcome}
}

// stall adds an open stall record of kind about o and run, recorded at at(n),
// and clears it at at(cleared) unless cleared is 0.
func (r rig) stall(p ids.ProjectID, kind flow.StallKind, o store.Object, run ids.RunID, n, cleared int) {
	r.t.Helper()
	key := fmt.Sprintf("%s/%s/%s/%s/%d", kind, o.Kind, o.ID, run, n)
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		if _, _, err := r.s.AddStall(ctx, tx, store.Stall{Project: p, Key: key, Kind: string(kind), Object: o, Run: run, RecordedAt: at(n)}); err != nil {
			return err
		}
		if cleared == 0 {
			return nil
		}
		_, err := r.s.ClearStall(ctx, tx, p, key, at(cleared))
		return err
	})
	if err != nil {
		r.t.Fatalf("stall %s: %v", key, err)
	}
}

// oneUnit is the ledger of unit-a in task-a, both started.
func oneUnit() ledgerItems {
	return ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))},
	}
}

// TestLoaderSessionsPerRole checks that a load holds the sessions of the
// units, tasks and reports it holds and of the open entries of the
// dispatcher queue, each with its role, its object, whether it ended, its
// latest run that confirmed its start and its count of runs without a valid
// result, and every run of them, ended ones included, with the stop asked
// for it; and no session of a report not held or of another project.
func TestLoaderSessionsPerRole(t *testing.T) {
	r := open(t)
	report := core.ReportView{ID: "report-a", FromProject: otherProject, FromTask: "task-o", Content: "fix", Progress: flow.ReportTriaging}
	entry := core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: at(1)}
	r.apply(at(1), core.ReportWrite{Record: report}, core.DispatcherWrite{Entry: entry})
	entry.No, entry.Session = 1, "session-d"
	r.apply(at(1), core.DispatcherWrite{Entry: entry})
	stop := core.StopRunAction(project, "session-e", "run-e2")
	r.action(string(stop.Key), core.ActionStopRun, obj(flow.ObjectSession, "session-e"), 11, false)

	e1 := ended(run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 1), port.OutcomeValidResult, 3)
	e2 := run("run-e2", "session-e", port.SessionKindEngineer, project, "unit-a", 10)
	r1 := ended(run("run-r1", "session-r", port.SessionKindReviewer, project, "unit-a", 5), port.OutcomeNoResult, 6)
	t1 := run("run-t1", "session-t", port.SessionKindArchitect, project, "task-a", 10)
	g1 := ended(triager("run-g1", "session-g", project, "report-a"), port.OutcomeInvalidResult, 12)
	d1 := ended(port.RunInfo{ID: "run-d1", Session: "session-d", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project}, StartedAt: at(2)}, port.OutcomeNotStarted, 2)
	d2 := ended(port.RunInfo{ID: "run-d2", Session: "session-d", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project}, StartedAt: at(4)}, port.OutcomeLost, 5)
	d2.Outcome.NeverConfirmedStarted = true
	agent := sessionAgent(
		map[ids.SessionID]port.SessionState{"session-r": port.SessionStateEnded, "session-g": port.SessionStateIdle, "session-d": port.SessionStateIdle},
		e1, e2, r1, t1, g1, d1, d2,
		triager("run-o", "session-o", otherProject, "report-a"), triager("run-b", "session-b", project, "report-b"),
		port.RunInfo{ID: "run-x", Session: "session-x", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project}, StartedAt: at(3)})

	s := r.load(oneUnit(), agent, core.Scope{Units: []ids.ItemID{"unit-a"}, Tasks: []ids.ItemID{"task-a"}, Reports: []ids.ReportID{"report-a"}})
	unit, task := unitRef("unit-a"), core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}
	sameJSON(t, "sessions", s.Sessions, map[ids.SessionID]*core.SessionView{
		"session-e": {Role: port.SessionKindEngineer, Object: unit, Latest: "run-e2"},
		"session-r": {Role: port.SessionKindReviewer, Object: unit, Ended: true, Latest: "run-r1", InvalidRuns: 1},
		"session-t": {Role: port.SessionKindArchitect, Object: task, Latest: "run-t1"},
		"session-g": {Role: port.SessionKindTriager, Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-a"}, Latest: "run-g1", InvalidRuns: 1},
		"session-d": {Role: port.SessionKindDispatcher, Object: core.ObjectRef{Kind: core.ObjectProject}},
	})
	sameJSON(t, "runs", s.Runs, map[ids.RunID]*core.RunView{
		"run-e1": view(e1, false), "run-e2": view(e2, true), "run-r1": view(r1, false), "run-t1": view(t1, false),
		"run-g1": view(g1, false), "run-d1": view(d1, false), "run-d2": view(d2, false),
	})
	if id, _, ok := s.SessionOf(unit, port.SessionKindReviewer); ok {
		t.Errorf("SessionOf(unit-a, reviewer) = %s, want none: the review session ended", id)
	}
}

// TestLoaderSessionsNamed checks that a load holds each session the scope
// names that has a run, built from its runs as the sessions of the items
// held are, though its owner is not held; a named session without a run is
// left out and never read from agent, and a named session whose owner is
// held has each of its runs once.
func TestLoaderSessionsNamed(t *testing.T) {
	r := open(t)
	r1 := ended(run("run-r1", "session-r", port.SessionKindReviewer, project, "unit-a", 1), port.OutcomeNoResult, 2)
	n1 := ended(run("run-n1", "session-n", port.SessionKindReviewer, project, "unit-b", 3), port.OutcomeInvalidResult, 4)
	agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-r": port.SessionStateIdle, "session-n": port.SessionStateEnded}, r1, n1)

	s := r.load(oneUnit(), agent, core.Scope{Units: []ids.ItemID{"unit-a"}, Sessions: []ids.SessionID{"session-r", "session-n", "session-z"}})
	sameJSON(t, "sessions", s.Sessions, map[ids.SessionID]*core.SessionView{
		"session-n": {Role: port.SessionKindReviewer, Object: unitRef("unit-b"), Ended: true, Latest: "run-n1", InvalidRuns: 1},
		"session-r": {Role: port.SessionKindReviewer, Object: unitRef("unit-a"), Latest: "run-r1", InvalidRuns: 1},
	})
	sameJSON(t, "runs", s.Runs, map[ids.RunID]*core.RunView{"run-n1": view(n1, false), "run-r1": view(r1, false)})
	if s.Units["unit-b"] != nil {
		t.Error("the load holds unit-b, which only a named session belongs to")
	}
}

// TestLoaderSessionsCount checks that a session's count of runs without a
// valid result counts back from its newest run over the runs ended after the
// latest clearing of a no-valid-result stall record of one of its runs, and
// over all its runs when there is none; a cleared record of another kind
// changes nothing.
func TestLoaderSessionsCount(t *testing.T) {
	r := open(t)
	l := oneUnit()
	l.units["unit-b"] = unitValues("unit-b", "task-a", project, port.StatusStarted)
	runs := func(session ids.SessionID, unit ids.ItemID) []port.RunInfo {
		var out []port.RunInfo
		for i, k := range []port.OutcomeKind{
			port.OutcomeValidResult, port.OutcomeNoResult, port.OutcomeInvalidResult, port.OutcomeServerError, port.OutcomeLost, port.OutcomeStopped,
		} {
			id := ids.RunID(fmt.Sprintf("%s-%d", session, i+1))
			out = append(out, ended(run(id, session, port.SessionKindEngineer, project, unit, 2*i+1), k, 2*i+2))
		}
		return out
	}
	r.stall(project, flow.StallNoValidResult, obj(flow.ObjectUnit, "unit-b"), "session-f-3", 6, 7)
	r.stall(project, flow.StallRetryLimit, obj(flow.ObjectUnit, "unit-a"), "session-e-5", 10, 11)
	idle := map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle, "session-f": port.SessionStateIdle}
	agent := sessionAgent(idle, slices.Concat(runs("session-e", "unit-a"), runs("session-f", "unit-b"))...)

	s := r.load(l, agent, core.Scope{Units: []ids.ItemID{"unit-a", "unit-b"}})
	got := map[ids.SessionID]int{}
	for id, v := range s.Sessions {
		got[id] = v.InvalidRuns
	}
	sameJSON(t, "runs without a valid result", got, map[ids.SessionID]int{"session-e": 3, "session-f": 1})
}

// TestLoaderSessionsCountUnconcluded checks that the count of an architect's
// session takes a run that returned a valid result as one without a valid
// result when its task's record marks it as not concluding its matter, with
// the runs without a valid result around it, and that a valid result the
// record does not mark still ends the count.
func TestLoaderSessionsCountUnconcluded(t *testing.T) {
	r := open(t)
	r.apply(at(1), core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true, Unconcluded: []ids.RunID{"run-t3", "run-u1"}})
	architect := func(id ids.RunID, session ids.SessionID, kind port.OutcomeKind, n int) port.RunInfo {
		return ended(run(id, session, port.SessionKindArchitect, project, "task-a", n), kind, n+1)
	}
	agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-t": port.SessionStateIdle, "session-u": port.SessionStateIdle},
		architect("run-t1", "session-t", port.OutcomeValidResult, 1), architect("run-t2", "session-t", port.OutcomeNoResult, 3),
		architect("run-t3", "session-t", port.OutcomeValidResult, 5), architect("run-t4", "session-t", port.OutcomeInvalidResult, 7),
		architect("run-u1", "session-u", port.OutcomeValidResult, 9), architect("run-u2", "session-u", port.OutcomeValidResult, 11))

	s := r.load(oneUnit(), agent, core.Scope{Tasks: []ids.ItemID{"task-a"}})
	got := map[ids.SessionID]int{}
	for id, v := range s.Sessions {
		got[id] = v.InvalidRuns
	}
	sameJSON(t, "runs without a valid result", got, map[ids.SessionID]int{"session-t": 3, "session-u": 0})
}

// TestLoaderStalls checks that a load holds the project's open stall records
// in the order they were written, each with its kind, object, run and time
// and the session of its run, found among the runs held or read from agent,
// and neither the cleared records nor those of another project.
func TestLoaderStalls(t *testing.T) {
	r := open(t)
	unitA, unitX := obj(flow.ObjectUnit, "unit-a"), obj(flow.ObjectUnit, "unit-x")
	r.stall(project, flow.StallNoValidResult, unitA, "run-e0", 19, 20)
	r.stall(project, flow.StallNoValidResult, unitA, "run-e1", 20, 0)
	r.stall(project, flow.StallRetryLimit, unitA, "", 21, 0)
	r.stall(project, flow.StallRunSilent, unitX, "run-x", 22, 0)
	r.stall(otherProject, flow.StallRetryLimit, unitA, "", 23, 0)
	agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle},
		ended(run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 1), port.OutcomeNoResult, 2),
		ended(run("run-x", "session-x", port.SessionKindEngineer, project, "unit-x", 3), port.OutcomeLost, 4))

	s := r.load(oneUnit(), agent, core.Scope{Units: []ids.ItemID{"unit-a"}})
	sameJSON(t, "stalls", s.ProjectView.Stalls, []core.StallView{
		{Kind: flow.StallNoValidResult, Object: unitRef("unit-a"), Run: "run-e1", Session: "session-e", Since: at(20)},
		{Kind: flow.StallRetryLimit, Object: unitRef("unit-a"), Since: at(21)},
		{Kind: flow.StallRunSilent, Object: unitRef("unit-x"), Run: "run-x", Session: "session-x", Since: at(22)},
	})
}

// TestLoaderAdvanced checks that a load holds the number of advancing
// actions ever recorded about each unit, task and report it holds and about
// the project, and not another project's count.
func TestLoaderAdvanced(t *testing.T) {
	r := open(t)
	r.apply(at(1), core.ReportWrite{Record: core.ReportView{ID: "report-a", FromProject: otherProject, FromTask: "task-o", Content: "fix", Progress: flow.ReportTriaging}})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for _, b := range []struct {
			p ids.ProjectID
			o store.Object
			n int
		}{
			{project, obj(flow.ObjectUnit, "unit-a"), 2},
			{project, obj(flow.ObjectTask, "task-a"), 1},
			{project, obj(flow.ObjectReport, "report-a"), 3},
			{project, obj(flow.ObjectProject, ""), 4},
			{otherProject, obj(flow.ObjectProject, ""), 5},
			{project, obj(flow.ObjectUnit, "unit-z"), 6},
		} {
			for range b.n {
				if _, err := r.s.BumpActionSequence(ctx, tx, b.p, b.o); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("BumpActionSequence: %v", err)
	}

	s := r.load(oneUnit(), agentRuns(), core.Scope{Units: []ids.ItemID{"unit-a"}, Reports: []ids.ReportID{"report-a"}})
	got := map[string]int{
		"unit-a": s.Units["unit-a"].Flow.Advanced, "task-a": s.Tasks["task-a"].Advanced,
		"report-a": s.Reports["report-a"].Advanced, "project": s.ProjectView.Advanced,
	}
	sameJSON(t, "advanced", got, map[string]int{"unit-a": 2, "task-a": 1, "report-a": 3, "project": 4})
}

// TestRecheckSnapshotSessions checks that the snapshot for an action's
// re-check holds the sessions and runs of its object and the project's open
// stall records.
func TestRecheckSnapshotSessions(t *testing.T) {
	r := open(t)
	r.stall(project, flow.StallNoValidResult, obj(flow.ObjectUnit, "unit-a"), "run-e1", 20, 0)
	e1 := ended(run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 1), port.OutcomeNoResult, 2)
	loader := records.NewLoader(r.s, oneUnit().port(), sessionAgent(map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle}, e1),
		branches(), clocktest.New(at(60)))
	var s *core.Snapshot
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		var err error
		s, err = loader.RecheckSnapshot(ctx, tx, core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef("unit-a"), Key: "start-engineer:unit-a"})
		return err
	})
	if err != nil {
		t.Fatalf("RecheckSnapshot: %v", err)
	}
	sameJSON(t, "sessions", s.Sessions, map[ids.SessionID]*core.SessionView{
		"session-e": {Role: port.SessionKindEngineer, Object: unitRef("unit-a"), Latest: "run-e1", InvalidRuns: 1},
	})
	sameJSON(t, "runs", s.Runs, map[ids.RunID]*core.RunView{"run-e1": view(e1, false)})
	sameJSON(t, "stalls", s.ProjectView.Stalls, []core.StallView{
		{Kind: flow.StallNoValidResult, Object: unitRef("unit-a"), Run: "run-e1", Session: "session-e", Since: at(20)},
	})
	if !core.SessionAtLimit(s, unitRef("unit-a"), port.SessionKindEngineer) {
		t.Errorf("SessionAtLimit(unit-a, engineer) = false, want true on the re-check snapshot")
	}
}

// doneStart records the done start action key of kind on o, finished, whose
// result says it began run of session with the plan version.
func (r rig) doneStart(key string, kind core.ActionKind, o store.Object, recorded int, session ids.SessionID, run ids.RunID, version int) {
	r.t.Helper()
	raw, err := core.EncodeSessionStarted(core.SessionStarted{
		Session: session, Run: run, Purpose: core.PurposeEngineerImplement, PlanVersion: version,
	})
	if err != nil {
		r.t.Fatalf("EncodeSessionStarted: %v", err)
	}
	a := store.Action{
		Key: ids.IdempotencyKey(key), Project: project, Kind: string(kind), Object: o, Advancing: kind.Props().Advancing,
		Status: string(core.StatusDone), RecordedAt: at(recorded), FinishedAt: ptr(at(recorded + 1)), Result: raw,
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { _, _, err := r.s.AddAction(ctx, tx, a); return err }); err != nil {
		r.t.Fatalf("AddAction %s: %v", key, err)
	}
}

// TestLoaderSessionsPlanVersion checks that a session's view carries the plan
// version its start recorded in the start action's result, the start of
// another session of the object does not count, and a session with no
// recorded start has 0.
func TestLoaderSessionsPlanVersion(t *testing.T) {
	r := open(t)
	unit := obj(flow.ObjectUnit, "unit-a")
	r.doneStart("start-engineer:unit-a:1", core.ActionStartEngineer, unit, 1, "session-e", "run-e1", 1)
	r.doneStart("start-review:unit-a:1", core.ActionStartReview, unit, 5, "session-other", "run-o1", 3)
	e1 := run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 2)
	r1 := run("run-r1", "session-r", port.SessionKindReviewer, project, "unit-a", 6)
	agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle, "session-r": port.SessionStateIdle}, e1, r1)

	s := r.load(oneUnit(), agent, core.Scope{Units: []ids.ItemID{"unit-a"}})
	for id, want := range map[ids.SessionID]int{"session-e": 1, "session-r": 0} {
		if got := s.Sessions[id].PlanVersion; got != want {
			t.Errorf("Sessions[%s].PlanVersion = %d, want %d", id, got, want)
		}
	}
}

// TestLoaderSessionsPlanVersionKept checks that a done start whose result
// records no plan version, such as a resume for a fix, leaves the session
// the version of its latest done start that recorded one.
func TestLoaderSessionsPlanVersionKept(t *testing.T) {
	r := open(t)
	unit := obj(flow.ObjectUnit, "unit-a")
	r.doneStart("start-engineer:unit-a:1", core.ActionStartEngineer, unit, 1, "session-e", "run-e1", 2)
	r.doneStart("start-engineer:unit-a:2", core.ActionStartEngineer, unit, 5, "session-e", "run-e2", 0)
	e1 := ended(run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 2), port.OutcomeValidResult, 3)
	e2 := run("run-e2", "session-e", port.SessionKindEngineer, project, "unit-a", 6)
	agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle}, e1, e2)

	s := r.load(oneUnit(), agent, core.Scope{Units: []ids.ItemID{"unit-a"}})
	if got := s.Sessions["session-e"].PlanVersion; got != 2 {
		t.Errorf("Sessions[session-e].PlanVersion = %d, want 2", got)
	}
}

// startAction returns the unfinished start-engineer action key on o,
// recorded at at(recorded), whose payload is brief and whose executions
// begun number attempts, the latest still under way.
func startAction(t *testing.T, key string, o store.Object, recorded int, brief core.SessionBrief, attempts int) store.Action {
	t.Helper()
	raw, err := core.EncodeSessionBrief(brief)
	if err != nil {
		t.Fatalf("EncodeSessionBrief: %v", err)
	}
	a := store.Action{
		Key: ids.IdempotencyKey(key), Project: project, Kind: string(core.ActionStartEngineer), Object: o, Advancing: true,
		Payload: raw, Status: "pending", Attempts: attempts, RecordedAt: at(recorded),
	}
	if attempts > 0 {
		a.StartedAt = ptr(at(recorded + 1))
	}
	return a
}

// TestLoaderSessionsStartingPlanVersion checks that a session's view carries
// the plan version the brief of its unfinished start or resume hands over
// once the start's execution has begun, a done start's included: a resume
// gives it to the session it names, a new start to the sessions of its role
// on its object that no finished start names. A start not begun, a finished
// one and a session of another role give none.
func TestLoaderSessionsStartingPlanVersion(t *testing.T) {
	r := open(t)
	objs := map[string]store.Object{}
	var units []ids.ItemID
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{}, tasks: map[ids.ItemID]port.TaskValues{}}
	for _, id := range []ids.ItemID{"unit-a", "unit-b", "unit-c", "unit-d"} {
		objs[string(id)] = obj(flow.ObjectUnit, string(id))
		units = append(units, id)
		l.units[id] = unitValues(id, "task-a", project, port.StatusStarted)
	}
	l.tasks["task-a"] = taskValues("task-a", project)
	collate := func(session ids.SessionID, version int) core.SessionBrief {
		return core.SessionBrief{Purpose: core.PurposeEngineerCollate, Session: session, PlanVersion: version, Checkout: true}
	}
	add := func(a store.Action) {
		if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { _, _, err := r.s.AddAction(ctx, tx, a); return err }); err != nil {
			t.Fatalf("AddAction %s: %v", a.Key, err)
		}
	}
	r.doneStart("start-engineer:unit-a:1", core.ActionStartEngineer, objs["unit-a"], 1, "session-a", "run-a1", 1)
	add(startAction(t, "start-engineer:unit-a:2", objs["unit-a"], 5, collate("session-a", 2), 1))
	r.doneStart("start-engineer:unit-b:1", core.ActionStartEngineer, objs["unit-b"], 1, "session-o", "run-o1", 1)
	add(startAction(t, "start-engineer:unit-b:2", objs["unit-b"], 5, collate("", 3), 2))
	add(startAction(t, "start-engineer:unit-c:1", objs["unit-c"], 5, collate("session-c", 2), 0))
	done := startAction(t, "start-engineer:unit-d:1", objs["unit-d"], 5, collate("", 4), 1)
	raw, err := core.EncodeSessionStarted(core.SessionStarted{Session: "session-d", Run: "run-d1", Purpose: core.PurposeEngineerCollate, PlanVersion: 4})
	if err != nil {
		t.Fatalf("EncodeSessionStarted: %v", err)
	}
	done.Status, done.StartedAt, done.Result = string(core.StatusDone), nil, raw
	add(done)
	runs := []port.RunInfo{
		ended(run("run-a1", "session-a", port.SessionKindEngineer, project, "unit-a", 2), port.OutcomeValidResult, 3),
		run("run-a2", "session-a", port.SessionKindEngineer, project, "unit-a", 6),
		run("run-r1", "session-r", port.SessionKindReviewer, project, "unit-a", 7),
		ended(run("run-o1", "session-o", port.SessionKindEngineer, project, "unit-b", 2), port.OutcomeValidResult, 3),
		ended(run("run-n1", "session-n", port.SessionKindEngineer, project, "unit-b", 6), port.OutcomeValidResult, 7),
		run("run-c1", "session-c", port.SessionKindEngineer, project, "unit-c", 2),
		ended(run("run-d1", "session-d", port.SessionKindEngineer, project, "unit-d", 6), port.OutcomeValidResult, 7),
	}
	states := map[ids.SessionID]port.SessionState{}
	for _, run := range runs {
		states[run.Session] = port.SessionStateIdle
	}

	s := r.load(l, sessionAgent(states, runs...), core.Scope{Units: units})
	want := map[ids.SessionID][2]int{
		"session-a": {1, 2}, "session-r": {0, 0}, "session-o": {1, 0}, "session-n": {0, 3}, "session-c": {0, 0}, "session-d": {4, 4},
	}
	for id, w := range want {
		v := s.Sessions[id]
		if v == nil {
			t.Errorf("no session %s", id)
			continue
		}
		if got := [2]int{v.PlanVersion, v.StartingPlanVersion}; got != w {
			t.Errorf("Sessions[%s] has the plan version and the starting one %v, want %v", id, got, w)
		}
	}
}

// startResults is the name the results of session starts are routed to.
const startResults core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"

// TestStartResultKeepsCarriedDeliveries checks, with the assembled rules,
// the writer and the loader, that the words a done start of a unit's or a
// task's session carried stay the item's after the start result's writes,
// marked delivered to the run the start began.
func TestStartResultKeepsCarriedDeliveries(t *testing.T) {
	rules, err := decide.Rules()
	if err != nil {
		t.Fatalf("decide.Rules: %v", err)
	}
	for _, c := range []struct {
		name    string
		kind    core.ActionKind
		purpose core.RunPurpose
		object  core.ObjectRef
		run     port.RunInfo
		scope   core.Scope
	}{
		{
			"unit", core.ActionStartEngineer, core.PurposeEngineerImplement, unitRef("unit-a"),
			run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 2),
			core.Scope{Units: []ids.ItemID{"unit-a"}},
		},
		{
			"task", core.ActionStartArchitect, core.PurposeArchitectWork,
			core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"},
			run("run-t1", "session-t", port.SessionKindArchitect, project, "task-a", 2),
			core.Scope{Tasks: []ids.ItemID{"task-a"}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := open(t)
			words := core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: c.run.Session}
			r.apply(at(1), core.DeliveryWrite{State: words, Item: ids.ItemID(c.object.ID)})
			agent := func() *porttest.Agent {
				return sessionAgent(map[ids.SessionID]port.SessionState{c.run.Session: port.SessionStateRunning}, c.run)
			}
			deliveries := func(s *core.Snapshot) []core.Delivery {
				if c.object.Kind == core.ObjectUnit {
					return s.Units["unit-a"].Flow.Deliveries
				}
				return s.Tasks["task-a"].Deliveries
			}
			s := r.load(oneUnit(), agent(), c.scope)
			sameJSON(t, "deliveries before the start result", deliveries(s), []core.Delivery{words})

			data, err := core.EncodeSessionStarted(core.SessionStarted{
				Session: c.run.Session, Run: c.run.ID, Purpose: c.purpose,
				Carried: []core.CarriedItem{{Kind: core.CarriedDelivery, Delivery: words.Kind, Ref: words.Ref}},
			})
			if err != nil {
				t.Fatalf("EncodeSessionStarted: %v", err)
			}
			ref := core.ActionRef{Kind: c.kind, Key: ids.IdempotencyKey(string(c.kind) + ":" + c.object.ID), Object: c.object}
			in := coretest.ActionResult(project, at(3), ref, core.ActionOutcome{Status: core.StatusDone, Data: data})
			p, err := rules.Register(s, in, core.Route{Table: core.TableOther, Input: startResults, Object: c.object})
			if err != nil || p.Verdict != core.VerdictApply {
				t.Fatalf("Register = %+v, %v; want a plan to apply", p, err)
			}
			r.apply(at(3), p.Flow...)
			words.Delivered, words.DeliveredRun = true, c.run.ID
			sameJSON(t, "deliveries after the start result", deliveries(r.load(oneUnit(), agent(), c.scope)), []core.Delivery{words})
		})
	}
}
