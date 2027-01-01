package readstest

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// CycleQueries is the part of reads.Queries that CheckCycle asserts.
type CycleQueries interface {
	CheckCycle(ctx context.Context, tx *gorm.DB, p ledger.CycleProposal) (ledger.CycleResult, error)
}

// DependsOn returns the proposed dependency of waiting on counterpart that
// holds back waiting's start until counterpart has landed.
func DependsOn(waiting, counterpart ledger.ItemRef) ledger.ProposedConstraint {
	return ledger.ProposedConstraint{
		Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: counterpart,
		Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
	}
}

// Existing returns the reference to the existing item id.
func Existing(id ids.ItemID) ledger.ItemRef { return ledger.ItemRef{ID: id} }

// CheckCycle asserts the answers of CheckCycle over Fixture. ctx carries the
// tenant and q reads a ledger that holds Fixture.
func CheckCycle(t *testing.T, ctx context.Context, q CycleQueries) {
	t.Helper()
	newUnit := ledger.ItemRef{Ref: "new-unit"}
	for _, c := range []struct {
		name  string
		p     ledger.CycleProposal
		cycle bool
		items []ids.ItemID
		refs  []string
	}{
		{
			name:  "across projects",
			p:     ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{DependsOn(Existing(UnitStartedB), Existing(UnitBlocked))}},
			cycle: true, items: []ids.ItemID{UnitBlocked, UnitStartedB},
		},
		{
			name: "through a new unit",
			p: ledger.CycleProposal{
				Items: []ledger.ProposedItem{{Ref: newUnit.Ref, Kind: ledger.ItemUnit, Parent: Existing(TaskB)}},
				Constraints: []ledger.ProposedConstraint{
					DependsOn(newUnit, Existing(UnitBlocked)), DependsOn(Existing(UnitStartedB), newUnit),
				},
			},
			cycle: true, items: []ids.ItemID{UnitBlocked, UnitStartedB}, refs: []string{newUnit.Ref},
		},
		{
			name: "none closed",
			p:    ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{DependsOn(Existing(UnitStartableB), Existing(UnitBlocked))}},
		},
		{
			name: "ended counterpart",
			p:    ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{DependsOn(Existing(UnitLanded), Existing(UnitBlocked))}},
		},
	} {
		got, err := q.CheckCycle(ctx, nil, c.p)
		if err != nil {
			t.Errorf("CheckCycle(%s): %v", c.name, err)
			continue
		}
		items := slices.Sorted(slices.Values(got.Items))
		if got.Cycle != c.cycle || !slices.Equal(items, c.items) || !reflect.DeepEqual(got.Refs, c.refs) {
			t.Errorf("CheckCycle(%s) = %+v, want cycle %v with items %v and refs %v", c.name, got, c.cycle, c.items, c.refs)
		}
	}
	unknown := ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{DependsOn(Existing(UnitBlocked), Existing(UnknownItem))}}
	if _, err := q.CheckCycle(ctx, nil, unknown); !isNotFound(err, UnknownItem) {
		t.Errorf("CheckCycle(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
}
