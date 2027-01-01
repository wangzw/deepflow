package core

import (
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ErrUnknownItem marks a state query for an identifier the snapshot does not
// hold.
var ErrUnknownItem = errors.New("flow core: unknown item")

// UnitState returns the state of the unit id (design-flow "状态一览") from its
// ledger values and flow's records; nothing is derived from events. The first
// case that holds applies:
//
//   - the ledger's status ended the unit: UnitEnded;
//   - not started: UnitPlanPending when its latest plan version is pending or
//     failed, UnitAwaitingStart when it has a current version, and
//     UnitAwaitingPlan otherwise;
//   - started with a valid approval: UnitApproved when an unboarding took
//     effect, UnitHandlingTrainReport when a train report is open, UnitOnTrain
//     when it has a train record or its segment is on the train, and
//     UnitApproved otherwise;
//   - started with a valid submission: UnitInReview;
//   - otherwise UnitImplementing.
//
// A train event read before the hand-over's result leaves a train record or
// moves the ledger, so the state follows the event at once. It returns
// ErrUnknownItem for a unit the snapshot does not hold and ErrInvalid for a
// unit whose ledger status is not valid.
func (s *Snapshot) UnitState(id ids.ItemID) (flow.UnitState, error) {
	u := s.Units[id]
	if u == nil {
		return "", unknownItem("unit %s", id)
	}
	l := &u.Ledger
	switch {
	case !l.Status.Valid():
		return "", invalid("status %q of unit %s", l.Status, id)
	case l.Status.Ended():
		return flow.UnitEnded, nil
	case l.Status != port.StatusStarted:
		switch latestPlanState(l.Versions) {
		case port.PlanVersionStatePending, port.PlanVersionStateFailed:
			return flow.UnitPlanPending, nil
		}
		if l.Current > 0 {
			return flow.UnitAwaitingStart, nil
		}
		return flow.UnitAwaitingPlan, nil
	case l.ValidApproval != nil:
		return approvedState(u), nil
	case l.ValidSubmission != "":
		return flow.UnitInReview, nil
	}
	return flow.UnitImplementing, nil
}

func approvedState(u *UnitView) flow.UnitState {
	t := u.Flow.Train
	switch {
	case t != nil && (t.Unboard == UnboardEffective || t.Unboard == UnboardYielded):
		return flow.UnitApproved
	case t != nil && t.Open != nil:
		return flow.UnitHandlingTrainReport
	case t != nil || u.Ledger.OnTrain:
		return flow.UnitOnTrain
	}
	return flow.UnitApproved
}

func latestPlanState(versions []port.PlanVersion) port.PlanVersionState {
	var latest port.PlanVersion
	for _, v := range versions {
		if v.Version > latest.Version {
			latest = v
		}
	}
	return latest.State
}

// TaskState returns the state of the task id from the first row of the task
// state table of design-flow "现状的构成" that holds, top down: TaskEnded when
// the ledger's status ended it; TaskWithdrawing when it comes from a
// withdrawn requirement; TaskDecomposing when the architect has not returned
// a result since it was registered or last reopened; TaskAwaitingUnits while
// one of its units has not ended; TaskVerifying otherwise. It returns
// ErrUnknownItem for a task the snapshot does not hold and ErrInvalid for a
// task whose ledger status is not valid.
func (s *Snapshot) TaskState(id ids.ItemID) (flow.TaskState, error) {
	t := s.Tasks[id]
	if t == nil {
		return "", unknownItem("task %s", id)
	}
	l := &t.Ledger
	switch {
	case !l.Status.Valid():
		return "", invalid("status %q of task %s", l.Status, id)
	case l.Status.Ended():
		return flow.TaskEnded, nil
	case t.RequirementWithdrawn && l.Origin.Requirement != "":
		return flow.TaskWithdrawing, nil
	case !t.ArchitectReturned:
		return flow.TaskDecomposing, nil
	}
	for _, unit := range l.Units {
		if !unit.Status.Ended() {
			return flow.TaskAwaitingUnits, nil
		}
	}
	return flow.TaskVerifying, nil
}

// ReportProgress returns the progress flow's record of the report id holds
// (design-flow "跨项目的报告和受理"). It returns ErrUnknownItem for a report
// the snapshot does not hold and ErrInvalid for a record whose progress is not
// valid.
func (s *Snapshot) ReportProgress(id ids.ReportID) (flow.ReportProgress, error) {
	r := s.Reports[id]
	if r == nil {
		return "", unknownItem("report %s", id)
	}
	if !r.Progress.Valid() {
		return "", invalid("progress %q of report %s", r.Progress, id)
	}
	return r.Progress, nil
}

func unknownItem(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnknownItem, fmt.Sprintf(format, args...))
}
