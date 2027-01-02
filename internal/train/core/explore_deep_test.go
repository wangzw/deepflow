//go:build deepcheck

package core

import (
	"cmp"
	"slices"
	"testing"
	"time"
)

// TestExploreDeep explores each rung of the scheduled tier exhaustively within its ceiling with every property
// checker, in one subtest per part.
func TestExploreDeep(t *testing.T) {
	for _, part := range deepParts {
		t.Run(part, func(t *testing.T) {
			t.Parallel()
			for _, q := range deepScenarios() {
				if q.part != part {
					continue
				}
				t.Run(q.name, func(t *testing.T) {
					t.Parallel()
					runScenario(t, namedScenario{q.name, q.scenario}, nil)
				})
			}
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

// TestExplorerFindsDeepSeededFaults runs findSeededFaults on the faults of the scheduled tier.
func TestExplorerFindsDeepSeededFaults(t *testing.T) {
	a := regularUnit("a")
	findSeededFaults(t, []seededFault{
		{"a rollback walk in recorded landing order that stops at any tip still present", 15, scenario{
			units:  []scenarioUnit{a, priorityUnit("b")},
			budget: budget{budgetBranchDeleted: 1, budgetTipPush: 1, budgetRollback: 1}, apply: recordOrder, ceiling: 237_740,
		}},
		{"a restarted rollback walk that forgets where the first began", 15, scenario{
			units:  []scenarioUnit{a, regularUnit("b", Dependency{Unit: "a", Step: DependencyLanded})},
			budget: budget{budgetRollback: 1, budgetExternalPush: 1}, apply: forgetFirst,
		}},
	})
}
