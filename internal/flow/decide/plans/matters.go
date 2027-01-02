package plans

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const rowMatter = "design-flow#交给 architect 的事和它的结论|"

// registerMatters adds the matters of plans that did not take effect, of
// design-flow "交给 architect 的事和它的结论": a batch that failed its check or
// collation for a unit, a definition conflict, and a unit that ended with a
// plan still open.
func registerMatters(r *core.Rules) error {
	for _, m := range []struct {
		origin   flow.QueueOrigin
		cell     string
		outcomes []kinds.Outcome
		rule     core.MatterRule
	}{
		{
			flow.OriginPlanCheckFailed, "校验不通过，缺依赖，对照的材料不够，依赖因成环没有登记",
			[]kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeWithdrawPlan, kinds.OutcomeCancel, kinds.OutcomeKeepPlan},
			matterConcluded,
		},
		{
			flow.OriginDefinitionConflict, "定义冲突",
			[]kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeOtherChanged, kinds.OutcomeWithdrawPlan, kinds.OutcomeKeepPlan},
			matterConcluded,
		},
		{
			flow.OriginEndedWithOpenPlan, "单元已经结束，而它还有没生效、没对照完或没重审完的新计划，或还要返工",
			[]kinds.Outcome{kinds.OutcomeAddUnits, kinds.OutcomeNotNeeded},
			registeredByResult,
		},
	} {
		if err := r.Matters.Add(m.origin, rowMatter+m.cell, m.outcomes, m.rule); err != nil {
			return err
		}
	}
	return nil
}

// matterConcluded is the rule of plan-check-failed and definition-conflict:
// ConcludeMatter's writes, so the batches are formed again and the units the
// result keeps continue as planned.
func matterConcluded(s *core.Snapshot, in core.Input, _ ids.ItemID, e core.QueueEntry, _ kinds.Conclusion) core.Plan {
	ledger, flows, _ := ConcludeMatter(s, in, e)
	return core.Plan{Verdict: core.VerdictApply, Ledger: ledger, Flow: flows}
}

// registeredByResult is the rule of a matter whose conclusion the rows of
// the result register; the state then judges the task again.
func registeredByResult(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
	return core.Plan{Verdict: core.VerdictApply}
}
