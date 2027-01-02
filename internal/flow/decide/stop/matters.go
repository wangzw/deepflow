package stop

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const rowNewPlan = "design-flow#交给 architect 的事和它的结论|叫停之后写新计划"

// registerNewPlan adds the matter 叫停之后写新计划 of design-flow "交给
// architect 的事和它的结论", whose entries halting a unit queues.
func registerNewPlan(r *core.Rules) error {
	return r.Matters.Add(flow.OriginNewPlanAfterHalt, rowNewPlan,
		[]kinds.Outcome{kinds.OutcomeChangePlan, kinds.OutcomeKeepPlan, kinds.OutcomeWaitFor, kinds.OutcomeCancel}, newPlanConcluded)
}

// newPlanConcluded is the rule of 叫停之后写新计划. Continuing on the original
// plan releases the halts of the entry's units that wait for a plan, with no
// collation or re-review and the approval kept; a halt kept for a wait
// stays. A new plan, the items to wait for and the cancellation are
// registered by the rows of the result, and the halt goes when the new plan
// becomes current or the unit ends.
func newPlanConcluded(s *core.Snapshot, in core.Input, _ ids.ItemID, e core.QueueEntry, c kinds.Conclusion) core.Plan {
	p := core.Plan{Row: rowNewPlan, Verdict: core.VerdictApply}
	if c.Outcome != kinds.OutcomeKeepPlan {
		return p
	}
	by := byOf(in, "the architect continues on the original plan")
	for _, unit := range e.Units {
		u := s.Units[unit]
		if u == nil {
			continue
		}
		for _, h := range u.Ledger.Holds {
			a, parsed := core.ParseHaltAwaiting(h.Awaiting.Change)
			if h.ReleasedAt == nil && h.Reason == string(flow.HoldHalted) && (!parsed || !a.Waits) {
				p.Ledger = append(p.Ledger, port.ReleaseHold{Hold: h.ID, By: by})
			}
		}
	}
	return p
}
