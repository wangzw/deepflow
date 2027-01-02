package projects

import (
	"encoding/json"
	"slices"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const (
	nameSetObservation core.TableInput = "设定观察参数"
	nameSetTrainParams core.TableInput = "设定列车参数"
	nameBranchMoved    core.TableInput = "目标分支移动"
)

// hasUnfinished reports whether an action of one of kinds about the project is
// unfinished.
func hasUnfinished(s *core.Snapshot, kinds ...core.ActionKind) bool {
	return slices.ContainsFunc(s.ProjectView.Unfinished, func(a core.ActionRef) bool { return slices.Contains(kinds, a.Kind) })
}

// actionResult returns the result in carries when it is the result of an
// action of one of kinds.
func actionResult(in core.Input, kinds ...core.ActionKind) (core.ActionResultInput, bool) {
	r, ok := in.Payload.(core.ActionResultInput)
	return r, ok && in.Kind == core.InputActionResult && slices.Contains(kinds, r.Action.Kind)
}

// retryLimit returns the stall record of an action of r that reached its
// retry limit, in, of the kind of its own for a rebuild of the sandbox.
func retryLimit(in core.Input, r core.ActionResultInput) []core.FlowWrite {
	w := core.RetryLimitStall(in)
	if len(w) > 0 && r.Action.Kind == core.ActionRebuildProjectSandbox {
		w = []core.FlowWrite{core.StallWrite{Kind: flow.StallSandboxRebuildFailed, Object: r.Action.Object, Detail: string(r.Action.Kind)}}
	}
	return w
}

// resultRule returns the rule of name for the results of the actions of
// kinds, which writes nothing but the stall record of the retry limit.
func resultRule(name core.TableInput, kinds ...core.ActionKind) core.RegisterRule {
	return func(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		r, ok := actionResult(in, kinds...)
		if !ok {
			return unexpected(name, in)
		}
		return decided(name, retryLimit(in, r)...)
	}
}

// setTrainParamsResult is resultRule's rule for set-train-params, except that
// a done result whose data says train does not know the project, which cannot
// occur, is a stall.
func setTrainParamsResult(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	r, ok := actionResult(in, core.ActionSetTrainParams)
	if !ok || r.Outcome.Status != core.StatusDone || len(r.Outcome.Data) == 0 {
		return resultRule(nameSetTrainParams, core.ActionSetTrainParams)(s, in, o)
	}
	var d SetTrainParamsData
	if json.Unmarshal(r.Outcome.Data, &d) != nil {
		return stalled(nameSetTrainParams, "the data of a set-train-params is not a SetTrainParamsData")
	}
	if d.ProjectUnknown {
		return stalled(nameSetTrainParams, "the project is not registered with train")
	}
	return decided(nameSetTrainParams)
}

func branchMoved(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if in.Kind != core.InputExternalBranchMoved {
		return unexpected(nameBranchMoved, in)
	}
	return decided(nameBranchMoved)
}
