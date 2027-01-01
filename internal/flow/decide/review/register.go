package review

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const inputConclusion core.TableInput = "评审的结论"

const (
	rowConclusion = "design-flow#评审中|评审的结论"
	rowLate       = "design-flow#迟到或重复的输入|评审的结论"
	rowImpossible = "design-flow#不会出现的输入|评审的结论"
)

// Register adds the rules of this package to r. Its errors wrap
// core.ErrDuplicate or core.ErrInvalid.
func Register(r *core.Rules) error {
	if err := r.Units.Add(inputConclusion, flow.UnitInReview, core.WhereOwn, rowConclusion, conclude); err != nil {
		return err
	}
	for _, s := range []flow.UnitState{
		flow.UnitImplementing, flow.UnitApproved, flow.UnitOnTrain,
		flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		if err := r.Units.Add(inputConclusion, s, core.WhereLate, rowLate, endSessionOnly); err != nil {
			return err
		}
	}
	for _, s := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart} {
		if err := r.Units.Add(inputConclusion, s, core.WhereImpossible, rowImpossible, nil); err != nil {
			return err
		}
	}
	return nil
}
