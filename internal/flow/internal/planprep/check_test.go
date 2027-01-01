package planprep_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

var checkAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func snapshotWithDepth(depth int) *core.Snapshot {
	s := coretest.NewSnapshot(testProject, checkAt)
	s.ProjectView.Policy.Sizes.DependencyDepth = depth
	return s
}

func rulesWith(t *testing.T, f core.ProposalFunc) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if f != nil {
		if err := r.SetProposals(f); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func keys(checks []core.ConstraintCheck) []string {
	var ks []string
	for _, c := range checks {
		ks = append(ks, c.Key)
	}
	return ks
}

// TestCheckRunsProposalsInOrder checks that the proposals are answered in the
// order the rules make them, each call seeing the answers of the earlier
// ones, and that copies already prepared stay.
func TestCheckRunsProposalsInOrder(t *testing.T) {
	order := []string{core.CheckResult, core.CheckBatch(4), core.CheckControl}
	var seen [][]string
	rules := rulesWith(t, func(_ *core.Snapshot, _ core.Input, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
		seen = append(seen, keys(done))
		if len(done) == len(order) {
			return core.ConstraintProposal{}, false
		}
		return core.ConstraintProposal{Key: order[len(done)]}, true
	})
	ledger := &porttest.Ledger{CheckCycleFunc: func(context.Context, *gorm.DB, port.CycleProposal) (port.CycleResult, error) {
		return port.CycleResult{}, nil
	}}
	in := architectInput(nil)
	in.Prepared = &core.Prepared{Copies: []core.PlanCopy{{Path: "plan.md"}}}

	got, err := newPrep(t, newFiles(nil), ledger, rules).Check(enterTenant(t), nil, snapshotWithDepth(5), in)
	if err != nil {
		t.Fatal(err)
	}
	if ks := keys(got.Prepared.Checks); !slices.Equal(ks, order) {
		t.Errorf("answered keys = %v, want %v", ks, order)
	}
	wantSeen := [][]string{nil, {order[0]}, {order[0], order[1]}, order}
	if len(seen) != len(wantSeen) {
		t.Fatalf("proposal function called %d times, want %d", len(seen), len(wantSeen))
	}
	for i := range wantSeen {
		if !slices.Equal(seen[i], wantSeen[i]) {
			t.Errorf("call %d saw %v, want %v", i, seen[i], wantSeen[i])
		}
	}
	if len(got.Prepared.Copies) != 1 || got.Prepared.Copies[0].Path != "plan.md" {
		t.Errorf("copies = %+v, want the earlier one kept", got.Prepared.Copies)
	}
	if err := got.Validate(); err != nil {
		t.Errorf("checked input does not validate: %v", err)
	}

	t.Run("no proposal function", func(t *testing.T) {
		got, err := newPrep(t, newFiles(nil), &porttest.Ledger{}, rulesWith(t, nil)).Check(enterTenant(t), nil, snapshotWithDepth(5), in)
		if err != nil {
			t.Fatal(err)
		}
		if got.Prepared != in.Prepared {
			t.Errorf("Prepared = %+v, want the input's", got.Prepared)
		}
	})
	t.Run("repeated key", func(t *testing.T) {
		rules := rulesWith(t, func(*core.Snapshot, core.Input, []core.ConstraintCheck) (core.ConstraintProposal, bool) {
			return core.ConstraintProposal{Key: core.CheckResult}, true
		})
		_, err := newPrep(t, newFiles(nil), ledger, rules).Check(enterTenant(t), nil, snapshotWithDepth(5), in)
		if !errors.Is(err, core.ErrInvalid) {
			t.Errorf("error = %v, want core.ErrInvalid", err)
		}
	})
}

// TestCheckReportsCycleAndMissing checks that the ledger's cycle answer and
// the counterparts it does not have reach the answer.
func TestCheckReportsCycleAndMissing(t *testing.T) {
	check := func(t *testing.T, prop core.ConstraintProposal, ledger *porttest.Ledger) core.ConstraintCheck {
		t.Helper()
		rules := rulesWith(t, func(_ *core.Snapshot, _ core.Input, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
			return prop, len(done) == 0
		})
		got, err := newPrep(t, newFiles(nil), ledger, rules).Check(enterTenant(t), nil, snapshotWithDepth(5), architectInput(nil))
		if err != nil {
			t.Fatal(err)
		}
		c, ok := got.Prepared.Check(prop.Key)
		if !ok {
			t.Fatalf("no answer for %q", prop.Key)
		}
		return c
	}
	cycle := port.CycleProposal{Constraints: []port.ProposedConstraint{{
		Kind: port.ConstraintKindDependency, Waiting: port.ItemRef{Ref: "new"}, Counterpart: port.ItemRef{ID: "unit-a"},
	}}}

	t.Run("cycle", func(t *testing.T) {
		var asked port.CycleProposal
		ledger := &porttest.Ledger{
			CheckCycleFunc: func(_ context.Context, _ *gorm.DB, p port.CycleProposal) (port.CycleResult, error) {
				asked = p
				return port.CycleResult{Cycle: true, Items: []ids.ItemID{"unit-a"}, Refs: []string{"new"}}, nil
			},
			ItemsFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
				return []port.ItemInfo{{ID: "unit-a"}}, nil
			},
		}
		c := check(t, core.ConstraintProposal{Key: core.CheckResult, Cycle: cycle, Counterparts: []ids.ItemID{"unit-a"}}, ledger)
		if !c.Cycle || !slices.Equal(c.CycleItems, []ids.ItemID{"unit-a"}) || !slices.Equal(c.CycleRefs, []string{"new"}) || len(c.Missing) != 0 {
			t.Errorf("answer = %+v, want a cycle through unit-a and new and nothing missing", c)
		}
		if len(asked.Constraints) != 1 {
			t.Errorf("CheckCycle asked %+v, want the proposal's constraints", asked)
		}
	})
	t.Run("missing", func(t *testing.T) {
		ledger := &porttest.Ledger{
			CheckCycleFunc: func(context.Context, *gorm.DB, port.CycleProposal) (port.CycleResult, error) {
				t.Error("CheckCycle called for a proposal with missing counterparts")
				return port.CycleResult{}, nil
			},
			ItemsFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
				var out []port.ItemInfo
				for _, id := range items {
					if id != "gone" {
						out = append(out, port.ItemInfo{ID: id})
					}
				}
				return out, nil
			},
		}
		c := check(t, core.ConstraintProposal{Key: core.CheckResult, Cycle: cycle, Counterparts: []ids.ItemID{"unit-a", "gone", "gone"}}, ledger)
		if c.Cycle || !slices.Equal(c.Missing, []ids.ItemID{"gone"}) {
			t.Errorf("answer = %+v, want only gone missing", c)
		}
	})
	t.Run("not found error", func(t *testing.T) {
		ledger := &porttest.Ledger{
			ItemsFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
				var out []port.ItemInfo
				for _, id := range items {
					if id == "gone" {
						return nil, &port.NotFoundError{Kind: port.RecordKindItem, ID: "gone"}
					}
					out = append(out, port.ItemInfo{ID: id})
				}
				return out, nil
			},
		}
		c := check(t, core.ConstraintProposal{Key: core.CheckControl, Counterparts: []ids.ItemID{"gone", "unit-a"}}, ledger)
		if !slices.Equal(c.Missing, []ids.ItemID{"gone"}) {
			t.Errorf("Missing = %v, want [gone]", c.Missing)
		}
	})
	t.Run("ledger error", func(t *testing.T) {
		ledger := &porttest.Ledger{
			ItemsFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]port.ItemInfo, error) {
				return nil, errors.New("query failed at " + leakyDetail)
			},
		}
		rules := rulesWith(t, func(_ *core.Snapshot, _ core.Input, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
			return core.ConstraintProposal{Key: core.CheckResult, Counterparts: []ids.ItemID{"unit-a"}}, len(done) == 0
		})
		_, err := newPrep(t, newFiles(nil), ledger, rules).Check(enterTenant(t), nil, snapshotWithDepth(5), architectInput(nil))
		if err == nil || strings.Contains(err.Error(), leakyDetail) {
			t.Errorf("error = %v, want one without the ledger's text", err)
		}
	})
}

// chainLedger answers Units with the dependencies of a chain of units, each
// waiting on the next, and counts the units it was asked for.
type chainLedger struct {
	porttest.Ledger
	mu    sync.Mutex
	asked []ids.ItemID
}

func newChainLedger(deps map[ids.ItemID][]ids.ItemID) *chainLedger {
	l := &chainLedger{}
	l.UnitsFunc = func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		var out []port.UnitValues
		for _, u := range units {
			l.asked = append(l.asked, u)
			v := port.UnitValues{ID: u}
			for _, d := range deps[u] {
				v.Dependencies = append(v.Dependencies, port.DependencyValue{
					Dependency:      port.Dependency{Kind: port.ConstraintKindDependency, Waiting: u, Counterpart: d},
					CounterpartKind: port.ItemKindUnit,
				})
			}
			// a task is not a unit and a wait is not a dependency
			v.Dependencies = append(v.Dependencies, port.DependencyValue{
				Dependency:      port.Dependency{Kind: port.ConstraintKindDependency, Waiting: u, Counterpart: "task-x"},
				CounterpartKind: port.ItemKindTask,
			}, port.DependencyValue{
				Dependency:      port.Dependency{Kind: port.ConstraintKindWait, Waiting: u, Counterpart: "waited-unit"},
				CounterpartKind: port.ItemKindUnit,
			})
			out = append(out, v)
		}
		return out, nil
	}
	return l
}

func depthOf(t *testing.T, ledger *chainLedger, limit int, roots []port.ItemRef, proposed []port.ProposedConstraint) map[string]int {
	t.Helper()
	rules := rulesWith(t, func(_ *core.Snapshot, _ core.Input, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
		return core.ConstraintProposal{
			Key: core.CheckResult, Cycle: port.CycleProposal{Constraints: proposed}, Depths: roots,
		}, len(done) == 0
	})
	ledger.CheckCycleFunc = func(context.Context, *gorm.DB, port.CycleProposal) (port.CycleResult, error) {
		return port.CycleResult{}, nil
	}
	got, err := newPrep(t, newFiles(nil), ledger, rules).Check(enterTenant(t), nil, snapshotWithDepth(limit), architectInput(nil))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := got.Prepared.Check(core.CheckResult)
	return c.Depths
}

// TestCheckComputesChainDepth checks that the depth of an item counts the
// ledger's unit dependencies followed transitively, joined with the proposed
// ones, and that the count stops once past the policy's limit.
func TestCheckComputesChainDepth(t *testing.T) {
	dep := func(waiting, counterpart port.ItemRef) port.ProposedConstraint {
		return port.ProposedConstraint{Kind: port.ConstraintKindDependency, Waiting: waiting, Counterpart: counterpart}
	}
	newRef := port.ItemRef{Ref: "new"}
	unit := func(id ids.ItemID) port.ItemRef { return port.ItemRef{ID: id} }
	ledgerDeps := map[ids.ItemID][]ids.ItemID{"u1": {"u2"}, "u2": {"u3"}, "u3": {"u4", "u5"}, "u4": {"u6"}, "u6": {"u7"}}

	t.Run("ledger chain plus proposed edges", func(t *testing.T) {
		got := depthOf(t, newChainLedger(ledgerDeps), 20,
			[]port.ItemRef{newRef, unit("u1"), unit("u5")},
			[]port.ProposedConstraint{dep(newRef, unit("u1"))})
		want := map[string]int{"new": 7, "u1": 6, "u5": 1}
		if len(got) != len(want) {
			t.Fatalf("depths = %v, want %v", got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("depth of %s = %d, want %d (all: %v)", k, got[k], v, got)
			}
		}
	})
	t.Run("proposed edge between proposed items", func(t *testing.T) {
		other := port.ItemRef{Ref: "other"}
		got := depthOf(t, newChainLedger(ledgerDeps), 20, []port.ItemRef{newRef},
			[]port.ProposedConstraint{dep(newRef, other), dep(other, unit("u3")), {Kind: port.ConstraintKindWait, Waiting: unit("u3"), Counterpart: newRef}})
		if got["new"] != 6 {
			t.Errorf("depth of new = %d, want 6 (new, other, u3, u4, u6, u7): %v", got["new"], got)
		}
	})
	t.Run("stops past the limit", func(t *testing.T) {
		ledger := newChainLedger(ledgerDeps)
		got := depthOf(t, ledger, 3, []port.ItemRef{newRef}, []port.ProposedConstraint{dep(newRef, unit("u1"))})
		if got["new"] != 4 {
			t.Errorf("depth of new = %d, want 4, one past the limit", got["new"])
		}
		if len(ledger.asked) > 2 {
			t.Errorf("asked the ledger for %v, want the chain cut at the limit", ledger.asked)
		}
	})
	t.Run("within the limit", func(t *testing.T) {
		got := depthOf(t, newChainLedger(ledgerDeps), 3, []port.ItemRef{unit("u3"), unit("u5")}, nil)
		if got["u3"] != 4 || got["u5"] != 1 {
			t.Errorf("depths = %v, want u3 at 4 past the limit and u5 at 1", got)
		}
	})
	t.Run("a cycle ends", func(t *testing.T) {
		got := depthOf(t, newChainLedger(map[ids.ItemID][]ids.ItemID{"u1": {"u2"}, "u2": {"u1"}}), 20, []port.ItemRef{unit("u1")}, nil)
		if got["u1"] < 2 {
			t.Errorf("depth of u1 = %d", got["u1"])
		}
	})
}
