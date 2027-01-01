//go:build deepcheck

package core

import "testing"

// deepScenarios are the rungs of the scheduled tier, smallest first. Each ceiling is at most 1.2 times the states
// the rung reached when its bounds were chosen.
func deepScenarios() []namedScenario {
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	prio := []scenarioUnit{regularUnit("a"), priorityUnit("b")}
	three := []scenarioUnit{regularUnit("a"), regularUnit("b"), regularUnit("c")}
	return []namedScenario{
		{"three-dependency", scenario{units: []scenarioUnit{
			regularUnit("a"), priorityUnit("b"), regularUnit("c", Dependency{Unit: "a", Step: DependencyLanded}),
		}, budget: budget{budgetHold: 1}, ceiling: 17_607}},
		{"three-priority-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b"), priorityUnit("c")},
			budget: budget{budgetHold: 1}, ceiling: 32_256,
		}},
		{"two-failure-conflict", scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetConflict: 1}, ceiling: 77_991}},
		{"three-failure", scenario{units: three, budget: budget{budgetCheckFailure: 1}, ceiling: 95_826}},
		{"priority-hold-failure-unknown", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetUnknownLanding: 1,
		}, ceiling: 163_270}},
		{"two-hold-alight", scenario{units: two, budget: budget{
			budgetHold: 1, budgetAlight: 1, budgetResubmit: 1, budgetConflict: 1,
		}, ceiling: 268_726}},
		{"priority-hold2-failure", scenario{units: prio, budget: budget{budgetHold: 2, budgetCheckFailure: 1}, ceiling: 442_611}},
	}
}

// TestExploreDeep explores each rung of the scheduled tier exhaustively within its ceiling with every property
// checker.
func TestExploreDeep(t *testing.T) {
	for _, q := range deepScenarios() {
		t.Run(q.name, func(t *testing.T) {
			t.Parallel()
			runScenario(t, q, nil)
		})
	}
}
