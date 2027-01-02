package core_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rrTask       ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c01"
	rrReport     ids.ReportID  = "0190a0b2-0000-7000-8000-000000000c02"
	rrDispatcher ids.SessionID = "0190a0b2-0000-7000-8000-000000000c11"
	rrGone       ids.SessionID = "0190a0b2-0000-7000-8000-000000000c12"
)

var (
	rrTaskRef   = core.ObjectRef{Kind: core.ObjectTask, ID: string(rrTask)}
	rrReportRef = core.ObjectRef{Kind: core.ObjectReport, ID: string(rrReport)}
	rrProject   = core.ObjectRef{Kind: core.ObjectProject}
)

// runRecordSnapshot holds a unit whose review sessions' current run is ssR2
// and last processed run ssR1, a task and a report without run records, and
// the sessions ssS1, ssS2 and ssS3 of the unit's engineer, the task's
// architect and the report's triage, a dispatcher session and an engineer
// session of a unit the snapshot lacks.
func runRecordSnapshot() *core.Snapshot {
	s := coretest.NewSnapshot(ssProject, ssNow,
		coretest.WithUnit(ssUnit, flow.UnitImplementing), coretest.WithTask(rrTask, flow.TaskDecomposing),
		coretest.WithReport(rrReport, flow.ReportTriaging),
		coretest.WithSession(ssS1, port.SessionKindEngineer, ssUnitRef),
		coretest.WithSession(ssS2, port.SessionKindArchitect, rrTaskRef),
		coretest.WithSession(ssS3, port.SessionKindTriager, rrReportRef),
		coretest.WithSession(rrDispatcher, port.SessionKindDispatcher, rrProject),
		coretest.WithSession(rrGone, port.SessionKindEngineer, ssOthRef))
	s.Units[ssUnit].Flow.RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindReviewer: {Current: ssR2, Processed: ssR1}}
	return s
}

// TestRunRecordOf checks that the record of a role on a unit is the one the
// snapshot holds, and the zero record for a role, a task, a report or an
// object without one.
func TestRunRecordOf(t *testing.T) {
	s := runRecordSnapshot()
	for _, c := range []struct {
		name   string
		object core.ObjectRef
		role   port.SessionKind
		want   core.RunRecord
	}{
		{"the unit's review sessions", ssUnitRef, port.SessionKindReviewer, core.RunRecord{Current: ssR2, Processed: ssR1}},
		{"the unit's engineer sessions", ssUnitRef, port.SessionKindEngineer, core.RunRecord{}},
		{"the task's architect", rrTaskRef, port.SessionKindArchitect, core.RunRecord{}},
		{"the report's triage", rrReportRef, port.SessionKindTriager, core.RunRecord{}},
		{"a unit the snapshot lacks", ssOthRef, port.SessionKindReviewer, core.RunRecord{}},
	} {
		if got := s.RunRecordOf(c.object, c.role); got != c.want {
			t.Errorf("%s: RunRecordOf = %+v, want %+v", c.name, got, c.want)
		}
	}
	s.Tasks[rrTask].RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindArchitect: {Current: ssR3}}
	s.Reports[rrReport].RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindTriager: {Processed: ssR4}}
	if got := []core.RunRecord{s.RunRecordOf(rrTaskRef, port.SessionKindArchitect), s.RunRecordOf(rrReportRef, port.SessionKindTriager)}; got[0] != (core.RunRecord{Current: ssR3}) || got[1] != (core.RunRecord{Processed: ssR4}) {
		t.Errorf("records of the task and the report %+v, want their own", got)
	}
}

// TestRunStarted checks that a run of a session of a unit, a task or a report
// whose start succeeded gives the write recording it as the current run of
// its role's sessions there, that the run whose outcome was processed last
// gives none, and that a dispatcher's run, a role the object's sessions do
// not have and an object the snapshot lacks give none.
func TestRunStarted(t *testing.T) {
	s := runRecordSnapshot()
	for _, c := range []struct {
		name   string
		object core.ObjectRef
		role   port.SessionKind
		run    ids.RunID
		want   bool
	}{
		{"the unit's engineer", ssUnitRef, port.SessionKindEngineer, ssR3, true},
		{"the unit's review, a new run", ssUnitRef, port.SessionKindReviewer, ssR3, true},
		{"the unit's review, the run last processed", ssUnitRef, port.SessionKindReviewer, ssR1, false},
		{"the task's architect", rrTaskRef, port.SessionKindArchitect, ssR3, true},
		{"the report's triage", rrReportRef, port.SessionKindTriager, ssR3, true},
		{"the dispatcher", rrProject, port.SessionKindDispatcher, ssR3, false},
		{"an architect of a unit", ssUnitRef, port.SessionKindArchitect, ssR3, false},
		{"a unit the snapshot lacks", ssOthRef, port.SessionKindEngineer, ssR3, false},
	} {
		got, ok := core.RunStarted(s, c.object, c.role, c.run)
		want := core.RunWrite{}
		if c.want {
			want = core.RunWrite{Object: c.object, Role: c.role, Run: c.run}
		}
		if ok != c.want || got != want {
			t.Errorf("%s: RunStarted = %+v, %v; want %+v, %v", c.name, got, ok, want, c.want)
		}
	}
}

// TestRunProcessed checks that a run's outcome, whatever it is, gives the
// write recording the run as processed for its session's role and object,
// and that an action result, a session the snapshot lacks, a dispatcher's
// session and a session of an object the snapshot lacks give none.
func TestRunProcessed(t *testing.T) {
	s := runRecordSnapshot()
	for _, c := range []struct {
		name string
		in   core.Input
		want core.RunWrite
	}{
		{
			"the unit's engineer", coretest.Run(ssProject, ssNow, ssR3, ssS1, "", nil),
			core.RunWrite{Object: ssUnitRef, Role: port.SessionKindEngineer, Run: ssR3, Processed: true},
		},
		{
			"the task's architect", coretest.Run(ssProject, ssNow, ssR3, ssS2, "", nil),
			core.RunWrite{Object: rrTaskRef, Role: port.SessionKindArchitect, Run: ssR3, Processed: true},
		},
		{
			"the report's triage", coretest.Run(ssProject, ssNow, ssR3, ssS3, "", nil),
			core.RunWrite{Object: rrReportRef, Role: port.SessionKindTriager, Run: ssR3, Processed: true},
		},
		{"the dispatcher", coretest.Run(ssProject, ssNow, ssR3, rrDispatcher, "", nil), core.RunWrite{}},
		{"a session the snapshot lacks", coretest.Run(ssProject, ssNow, ssR3, ssS1+"0", "", nil), core.RunWrite{}},
		{"a session of a unit the snapshot lacks", coretest.Run(ssProject, ssNow, ssR3, rrGone, "", nil), core.RunWrite{}},
		{"an action result", coretest.ActionResult(ssProject, ssNow, core.ActionRef{Kind: core.ActionStartEngineer, Key: "start", Object: ssUnitRef},
			core.ActionOutcome{Status: core.StatusDone}), core.RunWrite{}},
	} {
		got, ok := core.RunProcessed(s, c.in)
		if ok != (c.want != core.RunWrite{}) || got != c.want {
			t.Errorf("%s: RunProcessed = %+v, %v; want %+v", c.name, got, ok, c.want)
		}
	}
}
