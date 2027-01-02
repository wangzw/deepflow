package review

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const (
	inputConclusion core.TableInput = "评审的结论"
	inputReReview   core.TableInput = "重审的结论"
	inputCollation  core.TableInput = "对照新计划的结论"
)

const (
	rowConclusion          = "design-flow#评审中|评审的结论"
	rowLate                = "design-flow#迟到或重复的输入|评审的结论"
	rowImpossible          = "design-flow#不会出现的输入|评审的结论"
	rowReReview            = "design-flow#各状态通用的规定|重审的结论"
	rowReReviewImpossible  = "design-flow#不会出现的输入|重审的结论"
	rowCollation           = "design-flow#各状态通用的规定|对照新计划的结论"
	rowCollationEnded      = "design-flow#已结束|对照新计划的结论"
	rowCollationImpossible = "design-flow#不会出现的输入|对照新计划的结论"
)

const (
	rowNextCollate  = "design-flow#单元的下一步|评审中、已批准、在合并列车上、处理上车问题/新计划还没有对照"
	rowNextReReview = "design-flow#单元的下一步|已批准、在合并列车上、处理上车问题/有“等重审”的搁置"
	rowNextReview   = "design-flow#单元的下一步|评审中/其余"
)

// Positions of the rows of design-flow "单元的下一步" this package registers.
const (
	posCollate  = 18
	posReReview = 20
	posReview   = 21
)

var (
	statesOnApproval = []flow.UnitState{flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport}
	statesBeforeEnd  = append([]flow.UnitState{flow.UnitInReview}, statesOnApproval...)
	statesNotStarted = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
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
	for _, s := range statesNotStarted {
		if err := r.Units.Add(inputConclusion, s, core.WhereImpossible, rowImpossible, nil); err != nil {
			return err
		}
	}
	if err := registerReReview(r); err != nil {
		return err
	}
	if err := registerCollation(r); err != nil {
		return err
	}
	if err := registerRevisit(r); err != nil {
		return err
	}
	if err := registerIssues(r); err != nil {
		return err
	}
	return registerNext(r)
}

func registerReReview(r *core.Rules) error {
	for _, s := range statesOnApproval {
		if err := r.Units.Add(inputReReview, s, core.WhereGeneral, rowReReview, reReviewed); err != nil {
			return err
		}
	}
	for _, s := range append(statesNotStarted, flow.UnitImplementing, flow.UnitInReview) {
		if err := r.Units.Add(inputReReview, s, core.WhereImpossible, rowReReviewImpossible, nil); err != nil {
			return err
		}
	}
	return nil
}

func registerCollation(r *core.Rules) error {
	for _, s := range statesBeforeEnd {
		if err := r.Units.Add(inputCollation, s, core.WhereGeneral, rowCollation, collated); err != nil {
			return err
		}
	}
	if err := r.Units.Add(inputCollation, flow.UnitEnded, core.WhereOwn, rowCollationEnded, collatedAfterEnd); err != nil {
		return err
	}
	for _, s := range append(statesNotStarted, flow.UnitImplementing) {
		if err := r.Units.Add(inputCollation, s, core.WhereImpossible, rowCollationImpossible, nil); err != nil {
			return err
		}
	}
	return nil
}

func registerNext(r *core.Rules) error {
	for _, s := range statesBeforeEnd {
		if err := r.UnitNext.Add(s, posCollate, rowNextCollate, nextCollate); err != nil {
			return err
		}
	}
	for _, s := range statesOnApproval {
		if err := r.UnitNext.Add(s, posReReview, rowNextReReview, nextReReview); err != nil {
			return err
		}
	}
	return r.UnitNext.Add(flow.UnitInReview, posReview, rowNextReview, nextReview)
}
