package unitwork

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Inputs of the total table of design-flow "单元的判定表" this package
// registers cells of.
const (
	inWorktreeReady core.TableInput = "worktree 备好"
	inIssueOpened   core.TableInput = "补开 issue 的结果"
	inQuotaChanged  core.TableInput = "名额或策略参数变化"
	inNeedWorktree  core.TableInput = "需要 worktree"
	inMetInput      core.TableInput = "依赖或等待变为满足"
	inUnmetInput    core.TableInput = "依赖或等待不再满足"
)

var (
	statesBeforeStart = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending}
	statesAfterStart  = []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport}
	statesUnended     = []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
)

// Register adds the cells and next-step rows of the units' start, worktree
// and dependency changes to r. It returns what the registries return,
// wrapping core.ErrDuplicate or core.ErrInvalid.
func Register(r *core.Rules) error {
	for _, add := range []func(*core.Rules) error{
		registerStart, registerWorktree, registerDependencies, registerCheck, registerImplementing,
	} {
		if err := add(r); err != nil {
			return err
		}
	}
	return nil
}

// row returns the design row named name under heading, as Plan.Row writes it.
func row(heading, name string) string { return "design-flow#" + heading + "|" + name }

func addCells(r *core.Rules, input core.TableInput, where core.Where, at string, rule core.RegisterRule, states ...flow.UnitState) error {
	for _, state := range states {
		if err := r.Units.Add(input, state, where, at, rule); err != nil {
			return err
		}
	}
	return nil
}

func unitRef(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

// engineBy is the registrant of a ledger write the engine makes on its own.
func engineBy(reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason}
}

// applied is the plan of a row that registers nothing.
func applied(at string) core.Plan { return core.Plan{Row: at, Verdict: core.VerdictApply} }

// noWrites is the rule of a row that only changes later judgements.
func noWrites(at string) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return applied(at) }
}
