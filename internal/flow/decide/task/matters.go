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
		check    core.MatterCheck
	}{
		{flow.OriginWritePlan, "写计划", []kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel, kinds.OutcomeResplit}, settled("写计划"), nil},
		{flow.OriginDecompose, "拆解", []kinds.Outcome{kinds.OutcomeBreakdown, kinds.OutcomeNoUnits}, settled("拆解"), nil},
		{flow.OriginVerify, "验收", []kinds.Outcome{kinds.OutcomeVerify, kinds.OutcomeAddUnits}, settled("验收"), lacking},
		{flow.OriginReopenReason, "重开任务的缘由", []kinds.Outcome{kinds.OutcomeAddUnits, kinds.OutcomeNotNeeded}, reopenReason, lacking},
	} {
		var err error
		if m.check == nil {
			err = r.Matters.Add(m.origin, rowMatter+m.cell, m.outcomes, m.rule)
		} else {
			err = r.Matters.AddChecked(m.origin, rowMatter+m.cell, m.outcomes, m.rule, m.check)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// lacking is the check of 验收 and 重开任务的缘由: a conclusion whose outcome
// needs new units or the verification conclusion misses what the result does
// not carry (design-flow "交给 architect 的事和它的结论"); the plans the result
// returns are those it changes.
func lacking(_ *core.Snapshot, in core.Input, _ ids.ItemID, _ core.QueueEntry, c kinds.Conclusion) ([]ids.ItemID, string) {
	_, a, ok := architectResult(in)
	switch {
	case !ok:
		return nil, "the conclusion carries no architect result"
	case c.Outcome == kinds.OutcomeAddUnits && len(a.AddUnits) == 0:
		return nil, "the conclusion adds units and the result has none"
	case c.Outcome == kinds.OutcomeVerify && (a.Verification == nil || a.Verification.Result != kinds.VerificationResultPassed && len(a.AddUnits) == 0):
		return nil, "the verification conclusion is missing, or it failed without new units"
	}
	return planUnits(a), ""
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
