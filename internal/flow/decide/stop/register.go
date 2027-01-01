package stop

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// The names of the inputs the rules of this package register, as the first
// cell of their rows.
const (
	inputHalt         core.TableInput = "叫停单元"
	inputAlight       core.TableInput = "让单元下车"
	inputHold         core.TableInput = "搁置条目"
	inputRelease      core.TableInput = "解除条目"
	inputHoldReleased core.TableInput = "一条搁置解除"
)

var (
	liveUnitStates = []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
	openTaskStates = []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying}
)

// Register adds the package's rules to r: the precondition of the advancing
// actions, and the rules of halting a unit, holding and releasing an item.
// An error wraps core.ErrDuplicate or core.ErrInvalid.
func Register(r *core.Rules) error {
	if err := r.SetPrecondition(Precondition); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if err := registerHolds(r); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	return nil
}

// registerHolds adds the rows of halting a unit, holding an item and
// releasing a hold.
func registerHolds(r *core.Rules) error {
	general := []struct {
		input core.TableInput
		row   string
		rule  core.RegisterRule
	}{
		{inputHalt, rowHalt, haltUnit},
		{inputHold, rowHold, holdUnit},
		{inputHoldReleased, rowHoldReleased, holdReleased},
	}
	for _, g := range general {
		for _, st := range liveUnitStates {
			if err := r.Units.Add(g.input, st, core.WhereGeneral, g.row, g.rule); err != nil {
				return err
			}
		}
	}
	for _, in := range []core.TableInput{inputHalt, inputAlight, inputHold, inputHoldReleased} {
		if err := r.Units.Add(in, flow.UnitEnded, core.WhereLate, rowLateStop, lateStop); err != nil {
			return err
		}
	}
	for _, st := range openTaskStates {
		if err := r.Tasks.Add(inputHold, st, core.WhereOwn, rowHoldTask, holdTask(true, "")); err != nil {
			return err
		}
		if err := r.Tasks.Add(inputRelease, st, core.WhereOwn, rowReleaseTask, releaseTask(true)); err != nil {
			return err
		}
	}
	for _, c := range []struct {
		state   flow.TaskState
		refusal string
	}{
		{flow.TaskWithdrawing, ReasonRequirementWithdrawn},
		{flow.TaskEnded, ReasonTaskEnded},
	} {
		if err := r.Tasks.Add(inputHold, c.state, core.WhereOwn, rowHoldTask, holdTask(false, c.refusal)); err != nil {
			return err
		}
		if err := r.Tasks.Add(inputRelease, c.state, core.WhereOwn, rowReleaseTask, releaseTask(false)); err != nil {
			return err
		}
	}
	if err := r.Other.Add(inputRelease, rowReleaseUnit, releaseUnit); err != nil {
		return err
	}
	return r.Other.Add(inputHoldReleased, rowTaskHold, taskHoldReleased)
}
