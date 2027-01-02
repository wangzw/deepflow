package core

import "testing"

type deepScenario struct {
	part string
	name string
	scenario
}

// deepParts are the subtests of TestExploreDeep, each running the rungs of its part. The Makefile's
// SCHEDULED_TRAIN1 selects part1 by name; rename both together.
var deepParts = []string{"part1", "part2"}

// deepScenarios are the rungs of the scheduled tier. Each ceiling is at most 1.2 times the states the rung reached
// when its bounds were chosen.
func deepScenarios() []deepScenario {
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	prio := []scenarioUnit{regularUnit("a"), priorityUnit("b")}
	three := []scenarioUnit{regularUnit("a"), regularUnit("b"), regularUnit("c")}
	dependent := []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})}
	credentials := quickParamsWith(func(p *TrainParams) { p.BuildCredentials = []string{"token"} })
	twoFailures := quickParamsWith(func(p *TrainParams) { p.MaxStepFailures = 2 })
	return []deepScenario{
		{"part2", "pause-hold", scenario{units: two, budget: budget{budgetPause: 1, budgetHold: 1}, ceiling: 3528}},
		{"part2", "landing-refused-two-units", scenario{units: two, budget: budget{budgetLandingRefused: 1}, ceiling: 3446}},
		{"part2", "rollback-tip-push", scenario{units: two, budget: budget{budgetRollback: 1, budgetTipPush: 1}, ceiling: 8764}},
		{"part2", "content-on-base-rollback-two-units", scenario{
			units: two, budget: budget{budgetNoChange: 1, budgetTipPush: 1, budgetRollback: 1}, ceiling: 122_524,
		}},
		{"part2", "three-dependency", scenario{units: []scenarioUnit{
			regularUnit("a"), priorityUnit("b"), regularUnit("c", Dependency{Unit: "a", Step: DependencyLanded}),
		}, budget: budget{budgetHold: 1}, ceiling: 19_874}},
		{"part2", "urgent-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)},
			budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 26_246,
		}},
		{"part2", "three-priority-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b"), priorityUnit("c")},
			budget: budget{budgetHold: 1}, ceiling: 36_280,
		}},
		{"part2", "two-failure-conflict", scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetConflict: 1}, ceiling: 88_857}},
		{"part2", "three-failure", scenario{units: three, budget: budget{budgetCheckFailure: 1}, ceiling: 99_178}},
		{"part2", "priority-hold-failure-unknown", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetUnknownLanding: 1,
		}, ceiling: 185_179}},
		{"part1", "two-hold-alight", scenario{units: two, budget: budget{
			budgetHold: 1, budgetAlight: 1, budgetResubmit: 1, budgetConflict: 1,
		}, ceiling: 277_435}},
		{"part1", "priority-hold2-failure", scenario{units: prio, budget: budget{budgetHold: 2, budgetCheckFailure: 1}, ceiling: 611_319}},
		{"part2", "two-update-hold", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetHold: 1}, ceiling: 18_650}},
		{"part2", "priority-hold-sandbox-credentials", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 23_553}},
		{"part2", "two-hold-basic-check", scenario{units: two, budget: budget{budgetHold: 1, budgetBasicCheckFailure: 1}, ceiling: 23_805}},
		{"part2", "two-update-failure", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetCheckFailure: 1}, ceiling: 109_299}},
		{"part2", "two-alight-local-losses", scenario{units: two, budget: budget{
			budgetAlight: 1, budgetResubmit: 1, budgetLocalLoss: 2,
		}, params: twoFailures, ceiling: 119_032}},
		{"part2", "two-hold-failure-step-failures", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetRemoteFailure: 1, budgetLocalLoss: 1,
		}, params: twoFailures, ceiling: 201_806}},
		{"part2", "two-failure-basic-check", scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetBasicCheckFailure: 1,
		}, ceiling: 261_914}},
		{"part1", "priority-hold-failure-mount-refused", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetMountRefused: 1,
		}, params: credentials, ceiling: 426_264}},
		{"part1", "two-hold-failure-content-on-base", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetNoChange: 1,
		}, ceiling: 529_077}},
	}
}

// TestDeepScenarioParts checks that each rung of the scheduled tier is in exactly one part of TestExploreDeep.
func TestDeepScenarioParts(t *testing.T) {
	for _, q := range deepScenarios() {
		n := 0
		for _, p := range deepParts {
			if p == q.part {
				n++
			}
		}
		if n != 1 {
			t.Errorf("scenario %s has part %q, which is %d of the parts %q; want exactly one", q.name, q.part, n, deepParts)
		}
	}
}
