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
	inputEnded     core.TableInput = "定义冲突的对方结束"
	inputCollated  core.TableInput = "对照计划的结论"
	inputStopped   core.TableInput = "已经停下"
	inputInvalid   core.TableInput = "没有合法的结果"
	inputDuring    core.TableInput = "对照期间批里的单元撤销、计划收回，或写明按原计划继续"
)

// The rows that hold the cells' handling, as core.RuleEntry.Row writes them;
// rowGeneral, rowPending, rowDispatcher and rowNext are followed by the
// input or the row's condition.
const (
	rowGeneral     = "design-flow#各状态通用的规定|"
	rowPending     = "design-flow#计划待生效|"
	rowLate        = "design-flow#迟到或重复的输入|新版本成为当前版本、新版本没有通过"
	rowLateChanges = "design-flow#迟到或重复的输入|改优先级、修改单元、交回新计划、收回计划"
	rowImpossible  = "design-flow#不会出现的输入|新版本成为当前版本、新版本没有通过"
	rowTask        = "design-flow#任务的判定表|新增、修改或撤销单元，交回计划"
	rowDispatcher  = "design-flow#任务的判定表|"
	rowQueue       = "design-flow#任务的判定表|每个项目有一个调度的队列"
	rowNext        = "design-flow#单元的下一步|"
)

var (
	notStarted    = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
	startedStates = []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
)

// Register adds the rules of design-flow "计划的生效" to r, with the matters
// the architect is given for plans that did not take effect. It returns the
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
	add(inputEnded, core.WhereGeneral, rowGeneral+string(inputEnded), counterpartEnded, notStarted...)
	add(inputEnded, core.WhereGeneral, rowGeneral+string(inputEnded), counterpartEnded, startedStates...)
	for _, input := range []core.TableInput{"改优先级", "修改单元", inputSubmitted, inputWithdrawn} {
		add(input, core.WhereLate, rowLateChanges, lateChange, flow.UnitEnded)
	}
	for _, d := range []struct {
		input core.TableInput
		rule  core.RegisterRule
	}{{inputCollated, collated}, {inputStopped, stopped}, {inputInvalid, invalid}, {inputDuring, during}} {
		if err == nil {
			err = r.Dispatcher.Add(d.input, core.WhereOwn, rowDispatcher+string(d.input), d.rule)
		}
	}
	if err == nil {
		err = r.UnitNext.Add(flow.UnitPlanPending, 3, rowNext+"所在的一批还没有对照", nextQueued)
	}
	if err == nil {
		err = r.UnitNext.Add(flow.UnitPlanPending, 4, rowNext+"所在的一批没有通过", nextFailed)
	}
	if err == nil {
		err = r.SetDispatcherNext(dispatcherNext)
	}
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
	if err == nil {
		err = registerMatters(r)
	}
	return err
}

func taskDiscard(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowTask, Verdict: core.VerdictDiscard}
}

func late(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowLate, Verdict: core.VerdictDiscard}
}
