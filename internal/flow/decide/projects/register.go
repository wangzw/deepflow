package projects

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// The names of the inputs in design-flow "输入的清单" whose rules this package
// registers.
const (
	nameGiveGrant    core.TableInput = "授予授权"
	nameRevokeGrant  core.TableInput = "收回授权"
	nameInstructions core.TableInput = "增加和删除项目的指示"
	nameSetPolicy    core.TableInput = "设定策略参数"
)

// Register adds to r the rules of the inputs about a project's grants,
// instructions, policy, dedicated sandbox and fetches of its target branches
// in design-flow "输入的清单". An error wraps core.ErrDuplicate or
// core.ErrInvalid from the registry.
func Register(r *core.Rules) error {
	for _, e := range []struct {
		name core.TableInput
		rule core.RegisterRule
	}{
		{nameGiveGrant, giveGrant},
		{nameRevokeGrant, revokeGrant},
		{nameInstructions, instructions},
		{nameSetPolicy, setPolicy},
		{nameSandboxIdle, sandboxIdle},
		{nameFetchTimer, fetchTimer},
		{nameSandboxUnusable, sandboxUnusable},
		{nameFetchResult, resultRule(nameFetchResult, core.ActionFetchTargetBranch, core.ActionUpdateRemoteRefs)},
		{nameSandboxResult, sandboxResult},
		{nameSetObservation, resultRule(nameSetObservation, core.ActionSetObservation)},
		{nameSetTrainParams, setTrainParamsResult},
		{nameBranchMoved, branchMoved},
	} {
		if err := r.Other.Add(e.name, row(e.name), e.rule); err != nil {
			return fmt.Errorf("flow projects: %w", err)
		}
	}
	return nil
}

// row returns the design row that holds the handling of name: its item of
// "输入的清单", except for 设定列车参数, whose handling is stated in the
// operations table of "与合并列车交界的判定表".
func row(name core.TableInput) string {
	if name == nameSetTrainParams {
		return "design-flow#与合并列车交界的判定表|" + string(name)
	}
	return "design-flow#输入的清单|" + string(name)
}

// request returns the control request in carries and its control as a T,
// false when in is not the call of such a control.
func request[T flow.Control](in core.Input) (flow.ControlRequest, T, bool) {
	p, ok := in.Payload.(core.ControlInput)
	c, isT := p.Request.Control.(T)
	return p.Request, c, ok && isT
}

// unexpected is the plan of an input that never reaches the rule of name.
func unexpected(name core.TableInput, in core.Input) core.Plan {
	return stalled(name, fmt.Sprintf("input %s does not reach the rule of %s", in.Kind, name))
}

// stalled is the plan of an input the rule of name cannot handle, for the
// reason detail.
func stalled(name core.TableInput, detail string) core.Plan {
	return core.Plan{Row: row(name), Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: detail}}
}

// decided is the plan of the rule of name that applies writes, the control's
// result last.
func decided(name core.TableInput, writes ...core.FlowWrite) core.Plan {
	return core.Plan{Row: row(name), Verdict: core.VerdictApply, Flow: writes}
}

func applied(req flow.ControlRequest, d flow.ControlDetail) core.ControlResultWrite {
	return core.ControlResultWrite{Control: req.ID, Reply: flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: d}}
}

func notApplied(req flow.ControlRequest, reason string) core.ControlResultWrite {
	return core.ControlResultWrite{Control: req.ID, Reply: flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: reason}}
}
