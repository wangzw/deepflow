package core

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// runRoles are the roles whose runs the engine records per object kind (row
// 条目上的运行); the dispatcher's runs are not among them.
var runRoles = map[ObjectKind][]port.SessionKind{
	ObjectUnit:   {port.SessionKindEngineer, port.SessionKindReviewer},
	ObjectTask:   {port.SessionKindArchitect},
	ObjectReport: {port.SessionKindTriager},
}

// keepsRuns reports whether the engine records the runs of role's sessions
// on objects of kind.
func keepsRuns(kind ObjectKind, role port.SessionKind) bool {
	return slices.Contains(runRoles[kind], role)
}

// runRecords returns the field holding o's run records, nil when s does not
// hold o or o is of a kind without them.
func (s *Snapshot) runRecords(o ObjectRef) *map[port.SessionKind]RunRecord {
	switch o.Kind {
	case ObjectUnit:
		if u := s.Units[ids.ItemID(o.ID)]; u != nil {
			return &u.Flow.RunRecords
		}
	case ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return &t.RunRecords
		}
	case ObjectReport:
		if r := s.Reports[ids.ReportID(o.ID)]; r != nil {
			return &r.RunRecords
		}
	}
	return nil
}

// RunRecordOf returns the engine's record of the runs of o's sessions of
// role (design-flow "核心数据结构", row 条目上的运行), the zero record when s
// holds none.
func (s *Snapshot) RunRecordOf(o ObjectRef, role port.SessionKind) RunRecord {
	if m := s.runRecords(o); m != nil {
		return (*m)[role]
	}
	return RunRecord{}
}

// RunStarted returns the write that records run, of a session of role on o
// whose start or resume has succeeded, as the current run of those sessions
// (row 条目上的运行). It returns false when run is the last of their runs
// whose outcome has been processed, the outcome having been processed before
// the start's result, when the engine keeps no run record of role on o, and
// when s does not hold o.
func RunStarted(s *Snapshot, o ObjectRef, role port.SessionKind, run ids.RunID) (RunWrite, bool) {
	if !keepsRuns(o.Kind, role) || s.runRecords(o) == nil || s.RunRecordOf(o, role).Processed == run {
		return RunWrite{}, false
	}
	return RunWrite{Object: o, Role: role, Run: run}, true
}

// RunProcessed returns the write that records the run whose outcome in is as
// processed for its session's role and object in s, whatever the outcome
// (row 条目上的运行). It returns false for an input that is no run's outcome,
// and for a session s does not hold or whose runs the engine keeps no record
// of.
func RunProcessed(s *Snapshot, in Input) (RunWrite, bool) {
	p, ok := in.Payload.(RunInput)
	if !ok {
		return RunWrite{}, false
	}
	v := s.Sessions[p.Session]
	if v == nil || !keepsRuns(v.Object.Kind, v.Role) || s.runRecords(v.Object) == nil {
		return RunWrite{}, false
	}
	return RunWrite{Object: v.Object, Role: v.Role, Run: p.Run, Processed: true}, true
}
