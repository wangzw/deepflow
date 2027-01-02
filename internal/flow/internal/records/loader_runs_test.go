package records_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestLoadRunState checks that the runs of a unit, a task and a report come
// from the engine's run records, written as the start-result rule and the
// processing line write them (core.RunStarted, core.RunProcessed): a run
// whose start's result was processed shows as running, or stop requested
// once a stop-run action is recorded for it, and still does after agent
// ended it while its outcome is not processed; processing the outcome takes
// it away; a start's result processed after its run's outcome records
// nothing; and an agent run whose start's result is not processed shows no
// run.
func TestLoadRunState(t *testing.T) {
	r := open(t)
	report := core.ReportView{ID: "report-a", FromProject: otherProject, FromTask: "task-o", Content: "fix", Progress: flow.ReportTriaging}
	r.apply(at(1), core.ReportWrite{Record: report})
	unitA, task := unitRef("unit-a"), core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}
	reportA := core.ObjectRef{Kind: core.ObjectReport, ID: "report-a"}
	runs := []port.RunInfo{
		run("run-e1", "session-e", port.SessionKindEngineer, project, "unit-a", 2),
		run("run-t1", "session-t", port.SessionKindArchitect, project, "task-a", 2),
		triager("run-g1", "session-g", project, "report-a"),
		run("run-b1", "session-b", port.SessionKindReviewer, project, "unit-b", 2),
	}
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{}, tasks: map[ids.ItemID]port.TaskValues{}}
	var infos []port.ItemInfo
	for _, id := range []ids.ItemID{"unit-a", "unit-b"} {
		l.units[id] = unitValues(id, "task-a", project, port.StatusStarted)
		infos = append(infos, info(id, "task-a", port.StatusStarted))
	}
	l.tasks["task-a"] = taskValues("task-a", project, infos...)
	idle := map[ids.SessionID]port.SessionState{"session-e": port.SessionStateIdle, "session-g": port.SessionStateIdle}
	scope := core.Scope{Units: []ids.ItemID{"unit-a", "unit-b"}, Tasks: []ids.ItemID{"task-a"}, Reports: []ids.ReportID{"report-a"}}
	load := func() *core.Snapshot { return r.load(l, sessionAgent(idle, runs...), scope) }
	states := func(s *core.Snapshot) map[string]flow.RunState {
		return map[string]flow.RunState{
			"unit-a": s.Units["unit-a"].Flow.Run, "unit-b": s.Units["unit-b"].Flow.Run,
			"task-a": s.Tasks["task-a"].Run, "report-a": s.Reports["report-a"].Run,
		}
	}
	started := func(n int, o core.ObjectRef, role port.SessionKind, run ids.RunID) {
		if w, ok := core.RunStarted(load(), o, role, run); ok {
			r.apply(at(n), w)
		}
	}
	processed := func(n int, run port.RunInfo) {
		if w, ok := core.RunProcessed(load(), coretest.Run(project, at(n), run.ID, run.Session, "", nil)); ok {
			r.apply(at(n), w)
		}
	}
	engineer := func(rec core.RunRecord) map[port.SessionKind]core.RunRecord {
		return map[port.SessionKind]core.RunRecord{port.SessionKindEngineer: rec}
	}

	started(3, unitA, port.SessionKindEngineer, "run-e1")
	started(3, task, port.SessionKindArchitect, "run-t1")
	started(3, reportA, port.SessionKindTriager, "run-g1")
	stop := core.StopRunAction(project, "session-t", "run-t1")
	r.action(string(stop.Key), core.ActionStopRun, obj(flow.ObjectSession, "session-t"), 3, false)
	sameJSON(t, "run states after the starts' results", states(load()), map[string]flow.RunState{
		"unit-a": flow.RunRunning, "unit-b": flow.RunNone, "task-a": flow.RunStopRequested, "report-a": flow.RunRunning,
	})

	runs[0] = ended(runs[0], port.OutcomeNoResult, 4)
	s := load()
	sameJSON(t, "run states once the engineer's run ended with its outcome not processed", states(s), map[string]flow.RunState{
		"unit-a": flow.RunRunning, "unit-b": flow.RunNone, "task-a": flow.RunStopRequested, "report-a": flow.RunRunning,
	})
	sameJSON(t, "unit-a's run records with the outcome not processed", s.Units["unit-a"].Flow.RunRecords, engineer(core.RunRecord{Current: "run-e1"}))

	runs[2] = ended(runs[2], port.OutcomeNotStarted, 5)
	processed(5, runs[0])
	processed(5, runs[2])
	s = load()
	sameJSON(t, "run states once the outcomes were processed", states(s), map[string]flow.RunState{
		"unit-a": flow.RunNone, "unit-b": flow.RunNone, "task-a": flow.RunStopRequested, "report-a": flow.RunNone,
	})
	sameJSON(t, "unit-a's run records once the outcome was processed", s.Units["unit-a"].Flow.RunRecords, engineer(core.RunRecord{Processed: "run-e1"}))

	e2 := ended(run("run-e2", "session-e", port.SessionKindEngineer, project, "unit-a", 6), port.OutcomeLost, 7)
	runs = append(runs, e2)
	processed(8, e2)
	started(9, unitA, port.SessionKindEngineer, "run-e2")
	s = load()
	sameJSON(t, "unit-a's run state and records after a start's result processed after its run's outcome",
		[]any{s.Units["unit-a"].Flow.Run, s.Units["unit-a"].Flow.RunRecords}, []any{flow.RunNone, engineer(core.RunRecord{Processed: "run-e2"})})
}
