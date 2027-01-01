package task

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const rowMatter = "design-flow#交给 architect 的事和它的结论|"

// GroundsReopenedNotNeeded are the grounds of the verification an ended
// task's reopening concludes with when the architect needs no change.
const GroundsReopenedNotNeeded = "No change is needed for the reason the task was reopened."

// registerMatters adds the rules of the four matters this package owns:
// 写计划, 拆解, 验收 and 重开任务的缘由 (design-flow "交给 architect 的事和它的
// 结论"). The registration of what a conclusion carries belongs to the rows of
// the result, which run before it; the rules here give what the engine does
// after, and the state re-judges the unit and the task.
func registerMatters(r *core.Rules) error {
	for _, m := range []struct {
		origin   flow.QueueOrigin
		cell     string
		outcomes []kinds.Outcome
		rule     core.MatterRule
	}{
		{flow.OriginWritePlan, "写计划", []kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel, kinds.OutcomeResplit}, settled("写计划")},
		{flow.OriginDecompose, "拆解", []kinds.Outcome{kinds.OutcomeBreakdown, kinds.OutcomeNoUnits}, settled("拆解")},
		{flow.OriginVerify, "验收", []kinds.Outcome{kinds.OutcomeVerify, kinds.OutcomeAddUnits}, settled("验收")},
		{flow.OriginReopenReason, "重开任务的缘由", []kinds.Outcome{kinds.OutcomeAddUnits, kinds.OutcomeNotNeeded}, reopenReason},
	} {
		if err := r.Matters.Add(m.origin, rowMatter+m.cell, m.outcomes, m.rule); err != nil {
			return err
		}
	}
	return nil
}

func settled(cell string) core.MatterRule {
	return func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
		return core.Plan{Row: rowMatter + cell, Verdict: core.VerdictApply}
	}
}

// reopenReason is the rule of 重开任务的缘由: new units are registered by
// the rows of the result; no change needed ends the task when it was
// reopened for this entry, as passing the verification and declaring that
// nothing follows does.
func reopenReason(s *core.Snapshot, _ core.Input, task ids.ItemID, e core.QueueEntry, c kinds.Conclusion) core.Plan {
	p := core.Plan{Row: rowMatter + "重开任务的缘由", Verdict: core.VerdictApply}
	if c.Outcome == kinds.OutcomeNotNeeded && ReopenedFor(s, task, e) {
		grounds := c.Reason
		if grounds == "" {
			grounds = GroundsReopenedNotNeeded
		}
		p.Ledger = []port.LedgerWrite(VerifiedAndDone(task, grounds))
	}
	return p
}
