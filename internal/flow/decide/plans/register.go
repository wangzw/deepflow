package plans

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// The first cells of the rows of "单元的判定表" this package registers.
const (
	inputActivated core.TableInput = "新版本成为当前版本"
	inputFailed    core.TableInput = "新版本没有通过"
	inputWithdrawn core.TableInput = "收回计划"
	inputSubmitted core.TableInput = "交回新计划"
	inputTaskPlans core.TableInput = "新增、修改或撤销单元，交回计划"
)

// The rows that hold the cells' handling, as core.RuleEntry.Row writes them;
// rowGeneral and rowPending are followed by the input.
const (
	rowGeneral    = "design-flow#各状态通用的规定|"
	rowPending    = "design-flow#计划待生效|"
	rowLate       = "design-flow#迟到或重复的输入|新版本成为当前版本、新版本没有通过"
	rowImpossible = "design-flow#不会出现的输入|新版本成为当前版本、新版本没有通过"
	rowTask       = "design-flow#任务的判定表|新增、修改或撤销单元，交回计划"
)

var (
	notStarted    = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
	startedStates = []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
)

// Register adds the rules of design-flow "计划的生效" to r. It returns the
// error of the first registration r refuses.
func Register(r *core.Rules) error {
	var err error
	add := func(input core.TableInput, where core.Where, row string, rule core.RegisterRule, states ...flow.UnitState) {
		for _, state := range states {
			if err == nil {
				err = r.Units.Add(input, state, where, row, rule)
			}
		}
	}
	for _, input := range []core.TableInput{inputActivated, inputFailed} {
		rule := activated
		if input == inputFailed {
			rule = failed
		}
		add(input, core.WhereOwn, rowPending+string(input), rule, flow.UnitPlanPending)
		add(input, core.WhereGeneral, rowGeneral+string(input), rule, startedStates...)
		add(input, core.WhereLate, rowLate, late, flow.UnitEnded)
		add(input, core.WhereImpossible, rowImpossible, nil, flow.UnitAwaitingPlan, flow.UnitAwaitingStart)
	}
	add(inputWithdrawn, core.WhereGeneral, rowGeneral+string(inputWithdrawn), withdrawn, notStarted...)
	add(inputWithdrawn, core.WhereGeneral, rowGeneral+string(inputWithdrawn), withdrawn, startedStates...)
	add(inputSubmitted, core.WhereGeneral, rowGeneral+string(inputSubmitted), submitted, notStarted...)
	add(inputSubmitted, core.WhereGeneral, rowGeneral+string(inputSubmitted), submitted, startedStates...)
	for _, state := range []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskWithdrawing, flow.TaskEnded} {
		if err != nil {
			break
		}
		rule := taskRow
		if state == flow.TaskWithdrawing || state == flow.TaskEnded {
			rule = taskDiscard
		}
		err = r.Tasks.Add(inputTaskPlans, state, core.WhereOwn, rowTask, rule)
	}
	if err == nil {
		err = r.SetProposals(proposals)
	}
	return err
}

func taskDiscard(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowTask, Verdict: core.VerdictDiscard}
}

func late(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowLate, Verdict: core.VerdictDiscard}
}
