package task

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const (
	rowTask = "design-flow#任务的判定表|"
	rowUnit = "design-flow#单元的下一步|待计划"
)

// Register adds the rules of this package to r: the task's next step, the
// two next-step rows of a unit awaiting its plan, the table of inputs of the
// task, the inputs outside the tables about the task's scope, the engine's
// answers and the submission of a requirement and its check, the dispatch of
// the conclusion on a matter and the matters this package owns. It returns
// the error of the registry that refuses a rule, wrapping core.ErrDuplicate
// or core.ErrInvalid.
func Register(r *core.Rules) error {
	for _, row := range []struct {
		states   []flow.TaskState
		position int
		name     string
		rule     core.NextRule
	}{
		{[]flow.TaskState{flow.TaskWithdrawing}, 1, "撤回中", withdrawnEnds},
		{[]flow.TaskState{flow.TaskWithdrawing}, 2, "撤回中", withdrawnWaits},
		{[]flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying}, 3, "拆解中、等单元、验收中", takeFirst},
		{[]flow.TaskState{flow.TaskDecomposing}, 4, "拆解中", startDecompose},
		{[]flow.TaskState{flow.TaskAwaitingUnits}, 5, "等单元", awaitUnits},
		{[]flow.TaskState{flow.TaskVerifying}, 6, "验收中", awaitHold},
		{[]flow.TaskState{flow.TaskVerifying}, 7, "验收中", awaitAnswer},
		{[]flow.TaskState{flow.TaskVerifying}, 8, "验收中", endVerified},
		{[]flow.TaskState{flow.TaskVerifying}, 9, "验收中", resumeVerify},
		{[]flow.TaskState{flow.TaskEnded}, 10, "已结束", replyOnly},
	} {
		for _, st := range row.states {
			if err := r.TaskNext.Add(st, row.position, rowTask+row.name, row.rule); err != nil {
				return err
			}
		}
	}
	for i, rule := range []core.NextRule{awaitPlanDependency, queueWritePlan} {
		if err := r.UnitNext.Add(flow.UnitAwaitingPlan, i+1, rowUnit, rule); err != nil {
			return err
		}
	}
	if err := registerInputs(r); err != nil {
		return err
	}
	if err := registerOther(r); err != nil {
		return err
	}
	if err := registerRequirement(r); err != nil {
		return err
	}
	if err := registerConclusions(r); err != nil {
		return err
	}
	return registerMatters(r)
}
