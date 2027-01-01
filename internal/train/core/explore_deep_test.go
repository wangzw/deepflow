//go:build deepcheck

package core

import (
	"cmp"
	"slices"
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
		{"pause-hold", scenario{units: two, budget: budget{budgetPause: 1, budgetHold: 1}, ceiling: 3499}},
		{"landing-refused-two-units", scenario{units: two, budget: budget{budgetLandingRefused: 1}, ceiling: 3393}},
		{"breakage-two-units", scenario{units: two, budget: budget{budgetBreakage: 2, budgetTipInfra: 1}, ceiling: 4322}},
		{"rollback-tip-push", scenario{units: two, budget: budget{budgetRollback: 1, budgetTipPush: 1}, ceiling: 8750}},
		{"content-on-base-rollback", scenario{
			units: two, budget: budget{budgetNoChange: 1, budgetTipPush: 1, budgetRollback: 1}, ceiling: 122_452,
		}},
		{"content-on-base-rollback-one-unit", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetCheckFailure: 1, budgetNoChange: 1, budgetTipPush: 1, budgetRollback: 1}, ceiling: 2880,
		}},
		{"external", scenario{units: two, budget: budget{budgetTipPush: 1, budgetUnknownLanding: 1}, ceiling: 1461}},
		{"rollback", scenario{units: two, budget: budget{budgetRollback: 1}, ceiling: 763}},
		{"urgent", scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)},
			budget: budget{budgetBreakage: 1}, ceiling: 3228,
		}},
		{"three-dependency", scenario{units: []scenarioUnit{
			regularUnit("a"), priorityUnit("b"), regularUnit("c", Dependency{Unit: "a", Step: DependencyLanded}),
		}, budget: budget{budgetHold: 1}, ceiling: 19_278}},
		{"urgent-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)},
			budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 25_731,
		}},
		{"three-priority-hold", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b"), priorityUnit("c")},
			budget: budget{budgetHold: 1}, ceiling: 35_248,
		}},
		{"two-failure-conflict", scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetConflict: 1}, ceiling: 87_700}},
		{"three-failure", scenario{units: three, budget: budget{budgetCheckFailure: 1}, ceiling: 97_494}},
		{"priority-hold-failure-unknown", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetUnknownLanding: 1,
		}, ceiling: 181_855}},
		{"two-hold-alight", scenario{units: two, budget: budget{
			budgetHold: 1, budgetAlight: 1, budgetResubmit: 1, budgetConflict: 1,
		}, ceiling: 275_352}},
		{"priority-hold2-failure", scenario{units: prio, budget: budget{budgetHold: 2, budgetCheckFailure: 1}, ceiling: 590_986}},
		{"two-update-hold", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetHold: 1}, ceiling: 18_496}},
		{"priority-hold-sandbox-credentials", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 22_579}},
		{"two-hold-basic-check", scenario{units: two, budget: budget{budgetHold: 1, budgetBasicCheckFailure: 1}, ceiling: 23_671}},
		{"two-update-failure", scenario{units: dependent, budget: budget{budgetUpdate: 2, budgetCheckFailure: 1}, ceiling: 108_116}},
		{"two-alight-local-losses", scenario{units: two, budget: budget{
			budgetAlight: 1, budgetResubmit: 1, budgetLocalLoss: 2,
		}, params: twoFailures, ceiling: 117_604}},
		{"two-hold-failure-step-failures", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetRemoteFailure: 1, budgetLocalLoss: 1,
		}, params: twoFailures, ceiling: 200_884}},
		{"two-failure-basic-check", scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetBasicCheckFailure: 1,
		}, ceiling: 269_061}},
		{"priority-hold-failure-mount-refused", scenario{units: prio, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetMountRefused: 1,
		}, params: credentials, ceiling: 412_204}},
		{"two-hold-failure-content-on-base", scenario{units: two, budget: budget{
			budgetHold: 1, budgetCheckFailure: 1, budgetNoChange: 1,
		}, ceiling: 525_976}},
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

// recordOrder checks each page of a rollback walk in the order its entries were recorded landed, the latest first,
// and stops the walk at the first entry whose landed tip is still on the target branch, of whatever kind.
func recordOrder(s State, in Input, now time.Time) Decision {
	if p, ok := in.(LandedPageChecked); ok {
		entries := slices.Clone(p.Entries)
		slices.SortStableFunc(entries, func(a, b LandedCheck) int { return cmp.Compare(b.Entry, a.Entry) })
		for i := range entries {
			if entries[i].On {
				entries[i].FromTrain = true
				entries = entries[:i+1]
				break
			}
		}
		p.Entries = entries
		in = p
	}
	return Apply(s, in, now)
}

// urgentBesideRegular leaves on the train the regular segments an urgent segment's boarding voids.
func urgentBesideRegular(s State, now time.Time) Decision {
	return unvoid(s, Round(s, now), VoidDisplacedByUrgent, func(g *Segment) bool { return !g.Urgent })
}

// urgentAnywhere turns the regular segment of an urgent entry on the train into an urgent segment in place during a
// breakage wherever it is, not only at the head: the round runs with such an entry behind the head not urgent, and
// its segment is marked urgent after it.
func urgentAnywhere(s State, now time.Time) Decision {
	if !s.Branch.Broken || s.Paused {
		return Round(s, now)
	}
	t := s.Clone()
	var behind []SegmentID
	for n, i := range t.trainOrder() {
		g := &t.Segments[i]
		if e := t.entryBySequence(g.Entry); n > 0 && !g.Urgent && e != nil && e.Urgent && !e.Held &&
			e.Status != EntryAwaitingAnswer && g.Landing == "" {
			e.Urgent = false
			behind = append(behind, g.ID)
		}
	}
	d := Round(t, now)
	for _, id := range behind {
		g := segmentByID(&d.State, id)
		d.State.entryBySequence(g.Entry).Urgent = true
		g.Urgent = onTrain(g.Status)
	}
	return d
}

// TestExplorerFindsDeepSeededFaults runs findSeededFaults on the faults of the scheduled tier.
func TestExplorerFindsDeepSeededFaults(t *testing.T) {
	a := regularUnit("a")
	findSeededFaults(t, []seededFault{
		{"an urgent boarding that leaves a regular segment on the train", 1, scenario{
			units: []scenarioUnit{a, urgentUnit("b", PriorityHigh)}, budget: budget{budgetBreakage: 1}, round: urgentBesideRegular,
		}},
		{"two urgent segments on the train", 6, scenario{
			units:  []scenarioUnit{urgentUnit("a", PriorityRegular), urgentUnit("b", PriorityRegular)},
			budget: budget{budgetBreakage: 1}, round: urgentAnywhere,
		}},
		{"a rollback walk in recorded landing order that stops at any tip still present", 15, scenario{
			units:  []scenarioUnit{a, priorityUnit("b")},
			budget: budget{budgetBranchDeleted: 1, budgetTipPush: 1, budgetRollback: 1}, apply: recordOrder, ceiling: 237_529,
		}},
		{"a restarted rollback walk that forgets where the first began", 15, scenario{
			units:  []scenarioUnit{a, regularUnit("b", Dependency{Unit: "a", Step: DependencyLanded})},
			budget: budget{budgetRollback: 1, budgetExternalPush: 1}, apply: forgetFirst,
		}},
	})
}
