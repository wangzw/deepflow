//go:build deepcheck

package core

import (
	"testing"
	"time"
)

// deepScenarios are the rungs of the scheduled tier. Each ceiling is at most 1.2 times the states the rung reached
// when its bounds were chosen.
func deepScenarios() []namedScenario {
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	prio := []scenarioUnit{regularUnit("a"), priorityUnit("b")}
	three := []scenarioUnit{regularUnit("a"), regularUnit("b"), regularUnit("c")}
	dependent := []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})}
	credentials := quickParamsWith(func(p *TrainParams) { p.BuildCredentials = []string{"token"} })
	twoFailures := quickParamsWith(func(p *TrainParams) { p.MaxStepFailures = 2 })
	return []namedScenario{
		{"pause-hold", scenario{units: two, budget: budget{budgetPause: 1, budgetHold: 1}, ceiling: 3470}},
		{"rollback-tip-push", scenario{units: two, budget: budget{budgetRollback: 1, budgetTipPush: 1}, ceiling: 8608}},
		{"content-on-base-rollback", scenario{
			units: two, budget: budget{budgetNoChange: 1, budgetTipPush: 1, budgetRollback: 1}, ceiling: 122_452,
		}},
		{"three-dependency", scenario{units: []scenarioUnit{
			regularUnit("a"), priorityUnit("b"), regularUnit("c", Dependency{Unit: "a", Step: DependencyLanded}),
		}, budget: budget{budgetHold: 1}, ceiling: 17_607}},
		{"urgent-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)},
			budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 21_177,
		}},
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
		{"priority-hold2-failure", scenario{units: prio, budget: budget{budgetHold: 2, budgetCheckFailure: 1}, ceiling: 590_954}},
		{"two-update-hold", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetHold: 1}, ceiling: 18_390}},
		{"priority-hold-sandbox-credentials", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 22_561}},
		{"two-hold-basic-check", scenario{units: two, budget: budget{budgetHold: 1, budgetBasicCheckFailure: 1}, ceiling: 23_653}},
		{"two-update-failure", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetCheckFailure: 1}, ceiling: 108_086}},
		{"two-alight-local-losses", scenario{units: two, budget: budget{
			budgetAlight: 1, budgetResubmit: 1, budgetLocalLoss: 2,
		}, params: twoFailures, ceiling: 117_582}},
		{"two-hold-failure-step-failures", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetRemoteFailure: 1, budgetLocalLoss: 1,
		}, params: twoFailures, ceiling: 200_866}},
		{"two-failure-basic-check", scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetBasicCheckFailure: 1,
		}, ceiling: 269_055}},
		{"priority-hold-failure-mount-refused", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetMountRefused: 1,
		}, params: credentials, ceiling: 412_186}},
		{"two-hold-failure-content-on-base", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetNoChange: 1,
		}, ceiling: 505_131}},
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

// forgetFirst lets a restarted rollback walk stop at any update, as a new walk may.
func forgetFirst(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	if w, old := d.State.Branch.Walk, s.Branch.Walk; w != nil && old != nil && w.Start != old.Start {
		w.First = w.Start
	}
	return d
}

// TestExplorerFindsDeepSeededFaults runs findSeededFaults on the faults of the scheduled tier.
func TestExplorerFindsDeepSeededFaults(t *testing.T) {
	a := regularUnit("a")
	findSeededFaults(t, []seededFault{
		{"a restarted rollback walk that forgets where the first began", 15, scenario{
			units:  []scenarioUnit{a, regularUnit("b", Dependency{Unit: "a", Step: DependencyLanded})},
			budget: budget{budgetRollback: 1, budgetExternalPush: 1}, apply: forgetFirst,
		}},
	})
}
