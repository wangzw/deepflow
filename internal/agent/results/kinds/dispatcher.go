package kinds

import "github.com/wangzw/deepflow/internal/base/ids"

// The result kinds of a dispatcher session.
const (
	KindDispatcherPlanCheck Name = "dispatcher.plan_check"
	KindDispatcherRootCause Name = "dispatcher.root_cause"
)

// PlanConclusion is the dispatcher's conclusion on one unit's plan.
type PlanConclusion string

// The conclusions on a plan.
const (
	PlanConclusionStart             PlanConclusion = "start"
	PlanConclusionWait              PlanConclusion = "wait"
	PlanConclusionMissingDependency PlanConclusion = "missing_dependency"
	PlanConclusionConflict          PlanConclusion = "conflict"
	PlanConclusionInsufficient      PlanConclusion = "insufficient"
)

// Values returns the values of PlanConclusion.
func (PlanConclusion) Values() []string {
	return []string{"start", "wait", "missing_dependency", "conflict", "insufficient"}
}

// CauseKind tells where the cause of a target branch failure lies.
type CauseKind string

// The places a cause can lie.
const (
	CauseKindUnit         CauseKind = "unit"
	CauseKindOutside      CauseKind = "outside"
	CauseKindInsufficient CauseKind = "insufficient"
)

// Values returns the values of CauseKind.
func (CauseKind) Values() []string { return []string{"unit", "outside", "insufficient"} }

// UnitConclusion is the conclusion on the plan of one unit at one version. On
// lists the units waited for or in conflict, Explanation gives the reason and
// Missing lists what is missing to judge.
type UnitConclusion struct {
	Unit        ids.ItemID     `json:"unit"`
	Version     int            `json:"version"`
	Conclusion  PlanConclusion `json:"conclusion"`
	On          []ids.ItemID   `json:"on,omitempty"`
	Explanation string         `json:"explanation,omitempty"`
	Missing     []string       `json:"missing,omitempty"`
}

// DispatcherPlanCheck holds the conclusions on the plans of several units.
type DispatcherPlanCheck struct {
	Envelope
	Units []UnitConclusion `json:"units"`
}

// DispatcherRootCause names the cause of a target branch failure.
type DispatcherRootCause struct {
	Envelope
	Cause       CauseKind  `json:"cause"`
	Explanation string     `json:"explanation"`
	Unit        ids.ItemID `json:"unit,omitempty"`
	Missing     []string   `json:"missing,omitempty"`
}

// ResultKind returns KindDispatcherPlanCheck.
func (*DispatcherPlanCheck) ResultKind() Name { return KindDispatcherPlanCheck }

// ResultKind returns KindDispatcherRootCause.
func (*DispatcherRootCause) ResultKind() Name { return KindDispatcherRootCause }

func (d *DispatcherPlanCheck) checkDuplicates() error {
	seen := newUniqueValues("unit")
	for i, u := range d.Units {
		if err := seen.add(string(u.Unit), pointer("", "units", i, "unit")); err != nil {
			return err
		}
	}
	return nil
}

var (
	_ = registerKind[DispatcherPlanCheck](KindDispatcherPlanCheck, repliesOptional)
	_ = registerKind[DispatcherRootCause](KindDispatcherRootCause, repliesOptional)

	_ = declareRules[DispatcherPlanCheck](atLeastOne("units"))
	_ = declareRules[UnitConclusion](
		positive("version"),
		atLeastOne("on", "missing"),
		requiredWhen("conclusion", []string{"wait", "conflict"}, "on"),
		requiredWhen("conclusion", []string{"wait", "missing_dependency", "conflict"}, "explanation"),
		requiredWhen("conclusion", []string{"insufficient"}, "missing"),
	)
	_ = declareRules[DispatcherRootCause](
		atLeastOne("missing"),
		requiredWhen("cause", []string{"unit"}, "unit"),
		requiredWhen("cause", []string{"insufficient"}, "missing"),
	)
)
