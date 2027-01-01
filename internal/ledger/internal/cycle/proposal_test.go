package cycle_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
)

func byID(id string) ledger.ItemRef   { return ledger.ItemRef{ID: ids.ItemID(id)} }
func byRef(ref string) ledger.ItemRef { return ledger.ItemRef{Ref: ref} }

func proposedDep(waiting, on ledger.ItemRef, until ledger.Until, blocks ledger.Blocks) ledger.ProposedConstraint {
	return ledger.ProposedConstraint{Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: blocks}
}

func proposedWait(waiting, on ledger.ItemRef) ledger.ProposedConstraint {
	return ledger.ProposedConstraint{Kind: ledger.ConstraintWait, Waiting: waiting, Counterpart: on}
}

func newUnit(ref string, task ledger.ItemRef) ledger.ProposedItem {
	return ledger.ProposedItem{Ref: ref, Kind: ledger.ItemUnit, Parent: task}
}

func (f *fixture) propose(p ledger.CycleProposal) (ledger.CycleResult, error) {
	return cycle.CheckProposal(f.book, f.open, p)
}

// TestProposalSplitsItemsAndRefs checks that a refused proposal lists the
// existing items on the cycle in Items and the new ones in Refs, each in
// cycle order.
func TestProposalSplitsItemsAndRefs(t *testing.T) {
	cases := []struct {
		name  string
		f     *fixture
		p     ledger.CycleProposal
		items []ids.ItemID
		refs  []string
	}{
		{
			name: "two new units and one existing unit",
			f:    newFixture().task("t").unit("e", "t"),
			p: ledger.CycleProposal{
				Items: []ledger.ProposedItem{newUnit("n1", byID("t")), newUnit("n2", byID("t"))},
				Constraints: []ledger.ProposedConstraint{
					proposedDep(byID("e"), byRef("n2"), ledger.UntilLanded, ledger.BlocksStart),
					proposedDep(byRef("n2"), byRef("n1"), ledger.UntilLanded, ledger.BlocksStart),
					proposedDep(byRef("n1"), byID("e"), ledger.UntilLanded, ledger.BlocksStart),
				},
			},
			items: []ids.ItemID{"e"},
			refs:  []string{"n2", "n1"},
		},
		{
			name: "existing and new units alternating",
			f:    newFixture().task("t").unit("a", "t").unit("z", "t"),
			p: ledger.CycleProposal{
				Items: []ledger.ProposedItem{newUnit("x", byID("t")), newUnit("y", byID("t"))},
				Constraints: []ledger.ProposedConstraint{
					proposedDep(byID("z"), byRef("y"), ledger.UntilLanded, ledger.BlocksStart),
					proposedDep(byRef("y"), byID("a"), ledger.UntilLanded, ledger.BlocksStart),
					proposedDep(byID("a"), byRef("x"), ledger.UntilLanded, ledger.BlocksStart),
					proposedWait(byRef("x"), byID("z")),
				},
			},
			items: []ids.ItemID{"z", "a"},
			refs:  []string{"y", "x"},
		},
		{
			name: "new unit under an awaited task",
			f: newFixture().task("t").unit("u", "t").task("s").unit("a", "s").
				constrain(dep("a", "t", ledger.UntilCompleted, ledger.BlocksStart)),
			p: ledger.CycleProposal{
				Items:       []ledger.ProposedItem{newUnit("n", byID("t"))},
				Constraints: []ledger.ProposedConstraint{proposedDep(byRef("n"), byID("a"), ledger.UntilStarted, ledger.BlocksStart)},
			},
			items: []ids.ItemID{"a"},
			refs:  []string{"n"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res, err := c.f.propose(c.p)
			if err != nil {
				t.Fatalf("CheckProposal error = %v", err)
			}
			if !res.Cycle || !slices.Equal(res.Items, c.items) || !slices.Equal(res.Refs, c.refs) {
				t.Fatalf("CheckProposal = %+v, want a cycle through items %v and refs %v", res, c.items, c.refs)
			}
		})
	}
}

// TestProposalWithoutCycle checks that a proposal closing no cycle gives Cycle
// false with nil slices, also when it names an ended item.
func TestProposalWithoutCycle(t *testing.T) {
	cases := []struct {
		name string
		p    ledger.CycleProposal
	}{
		{"empty", ledger.CycleProposal{}},
		{"approval to start, landing to board", ledger.CycleProposal{
			Items: []ledger.ProposedItem{newUnit("n", byID("t"))},
			Constraints: []ledger.ProposedConstraint{
				proposedDep(byRef("n"), byID("u"), ledger.UntilApproved, ledger.BlocksStart),
				proposedDep(byID("u"), byRef("n"), ledger.UntilLanded, ledger.BlocksBoard),
			},
		}},
		{"new task, unit and work item", ledger.CycleProposal{
			Items: []ledger.ProposedItem{
				{Ref: "w", Kind: ledger.ItemWorkItem, Parent: byRef("n")},
				newUnit("n", byRef("nt")),
				{Ref: "nt", Kind: ledger.ItemTask},
			},
			Constraints: []ledger.ProposedConstraint{
				proposedDep(byRef("w"), byID("u"), ledger.UntilCompleted, ledger.BlocksStart),
				proposedDep(byID("u"), byRef("nt"), ledger.UntilCompleted, ledger.BlocksBoard),
			},
		}},
		{"through an ended item", ledger.CycleProposal{
			Constraints: []ledger.ProposedConstraint{
				proposedWait(byID("u"), byID("ended")),
				proposedDep(byID("ended"), byID("u"), ledger.UntilLanded, ledger.BlocksStart),
			},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture().task("t").unit("u", "t").unit("ended", "t").end("ended")
			res, err := f.propose(c.p)
			if err != nil || res.Cycle || res.Items != nil || res.Refs != nil {
				t.Fatalf("CheckProposal = %#v, %v, want no cycle with nil slices", res, err)
			}
		})
	}
}

// TestProposalErrors checks that every malformed form of a proposal wraps
// ErrInvalidQuery naming its entry, and that an unknown existing identifier is
// a *ledger.NotFoundError of kind item.
func TestProposalErrors(t *testing.T) {
	unitOn := func(on ledger.ItemRef) ledger.ProposedConstraint {
		return proposedDep(byID("u"), on, ledger.UntilStarted, ledger.BlocksStart)
	}
	invalid := []struct {
		name  string
		p     ledger.CycleProposal
		entry string
	}{
		{"empty ref", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("", byID("t"))}}, "proposed item 0: ref is empty"},
		{"repeated ref", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", byID("t")), newUnit("n", byID("t"))}}, "proposed item 1: ref"},
		{"invalid item kind", ledger.CycleProposal{Items: []ledger.ProposedItem{{Ref: "n", Kind: "epic"}}}, "proposed item 0: kind"},
		{"task with a parent", ledger.CycleProposal{Items: []ledger.ProposedItem{{Ref: "n", Kind: ledger.ItemTask, Parent: byID("t")}}}, "proposed item 0: a task"},
		{"unit under a unit", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", byID("u"))}}, "proposed item 0: parent is"},
		{"work item under a new task", ledger.CycleProposal{Items: []ledger.ProposedItem{
			{Ref: "nt", Kind: ledger.ItemTask},
			{Ref: "w", Kind: ledger.ItemWorkItem, Parent: byRef("nt")},
		}}, "proposed item 1: parent is"},
		{"parent by identifier and ref", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", ledger.ItemRef{ID: "t", Ref: "n"})}}, "proposed item 0: parent names both"},
		{"no parent", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", ledger.ItemRef{})}}, "proposed item 0: parent names no item"},
		{"parent ref of no item", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", byRef("x"))}}, "proposed item 0: parent ref"},
		{"invalid constraint kind", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			{Kind: "hold", Waiting: byID("u"), Counterpart: byID("v")},
		}}, "proposed constraint 0: kind"},
		{"waiting item by identifier and ref", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			proposedDep(ledger.ItemRef{ID: "u", Ref: "u"}, byID("v"), ledger.UntilStarted, ledger.BlocksStart),
		}}, "proposed constraint 0: waiting item names both"},
		{"no counterpart", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{unitOn(ledger.ItemRef{})}}, "proposed constraint 0: counterpart names no item"},
		{"counterpart ref of no item", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{unitOn(byRef("x"))}}, "proposed constraint 0: counterpart ref"},
		{"boarding of a work item", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			proposedDep(byID("u"), byID("w"), ledger.UntilBoarded, ledger.BlocksStart),
		}}, "proposed constraint 0: a dependency"},
		{"dependency of a new task", ledger.CycleProposal{
			Items:       []ledger.ProposedItem{{Ref: "nt", Kind: ledger.ItemTask}},
			Constraints: []ledger.ProposedConstraint{proposedDep(byRef("nt"), byID("u"), ledger.UntilStarted, ledger.BlocksStart)},
		}, "proposed constraint 0: a dependency"},
		{"wait for a task", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{proposedWait(byID("u"), byID("t"))}}, "proposed constraint 0: a wait"},
		{"wait with steps", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			{Kind: ledger.ConstraintWait, Waiting: byID("u"), Counterpart: byID("v"), Blocks: ledger.BlocksStart},
		}}, "proposed constraint 0: a wait"},
		{"second constraint", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			unitOn(byID("v")), proposedWait(byID("u"), byID("w")),
		}}, "proposed constraint 1: a wait"},
		{"refs before parents", ledger.CycleProposal{Items: []ledger.ProposedItem{
			newUnit("n", byID("u")), newUnit("", byID("t")),
		}}, "proposed item 1: ref is empty"},
		{"items before constraints", ledger.CycleProposal{
			Items:       []ledger.ProposedItem{newUnit("n", byID("u"))},
			Constraints: []ledger.ProposedConstraint{unitOn(byID("nobody"))},
		}, "proposed item 0: parent is"},
	}
	for _, c := range invalid {
		t.Run(c.name, func(t *testing.T) {
			res, err := newProposalFixture().propose(c.p)
			if !errors.Is(err, ledger.ErrInvalidQuery) || !strings.Contains(err.Error(), c.entry) {
				t.Fatalf("CheckProposal error = %v, want one wrapping ErrInvalidQuery naming %q", err, c.entry)
			}
			if errors.Is(err, ledger.ErrNotFound) || res.Cycle || res.Items != nil || res.Refs != nil {
				t.Errorf("CheckProposal = %#v, %v, want a zero result and no ErrNotFound", res, err)
			}
		})
	}
	unknown := []struct {
		name string
		p    ledger.CycleProposal
	}{
		{"parent", ledger.CycleProposal{Items: []ledger.ProposedItem{newUnit("n", byID("nobody"))}}},
		{"waiting item", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{
			proposedDep(byID("nobody"), byID("u"), ledger.UntilStarted, ledger.BlocksStart),
		}}},
		{"counterpart", ledger.CycleProposal{Constraints: []ledger.ProposedConstraint{unitOn(byID("nobody"))}}},
	}
	for _, c := range unknown {
		t.Run("unknown "+c.name, func(t *testing.T) {
			res, err := newProposalFixture().propose(c.p)
			nf, ok := errors.AsType[*ledger.NotFoundError](err)
			if !ok || nf.Kind != ledger.RecordKindItem || nf.ID != "nobody" {
				t.Fatalf("CheckProposal error = %v, want *ledger.NotFoundError for item %q", err, "nobody")
			}
			if errors.Is(err, ledger.ErrInvalidQuery) || res.Cycle {
				t.Errorf("CheckProposal = %#v, %v, want a zero result and no ErrInvalidQuery", res, err)
			}
		})
	}
}

func newProposalFixture() *fixture {
	return newFixture().task("t").unit("u", "t").unit("v", "t").workItem("w", "u")
}

// TestProposalKeysAvoidBookIdentifiers checks that the identifiers given to
// new items equal no identifier the book holds as an item, as a parent or as
// an end of a constraint, even where those are missing from its items.
func TestProposalKeysAvoidBookIdentifiers(t *testing.T) {
	f := newFixture().task("t").unit("\x000", "t").unit("y", "\x00\x00\x000").
		constrain(
			dep("\x000", "\x00\x001", ledger.UntilStarted, ledger.BlocksStart),
			dep("y", "\x000", ledger.UntilLanded, ledger.BlocksStart),
		)
	p := ledger.CycleProposal{
		Items: []ledger.ProposedItem{{Ref: "nt", Kind: ledger.ItemTask}, newUnit("n", byID("t"))},
		Constraints: []ledger.ProposedConstraint{
			proposedDep(byRef("n"), byID("\x000"), ledger.UntilLanded, ledger.BlocksStart),
			proposedDep(byID("\x000"), byRef("nt"), ledger.UntilCompleted, ledger.BlocksStart),
		},
	}
	res, err := f.propose(p)
	if err != nil || res.Cycle {
		t.Fatalf("CheckProposal = %+v, %v, want no cycle", res, err)
	}
}

// genItem is an item of a random proposal: existing, or new with its Ref and
// the identifier the equivalent addition gives it.
type genItem struct {
	id   ids.ItemID
	kind ledger.ItemKind
	ref  ledger.ItemRef
}

// randomKey returns a constraint of a form the ledger allows between two
// items drawn from items, which must hold a unit.
func randomKey(rng *rand.Rand, items []genItem) (ledger.ConstraintKey, genItem, genItem) {
	for {
		w, on := items[rng.IntN(len(items))], items[rng.IntN(len(items))]
		if w.kind == ledger.ItemTask {
			continue
		}
		if w.kind == ledger.ItemUnit && on.kind == ledger.ItemUnit && rng.IntN(4) == 0 {
			return ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: w.id, Counterpart: on.id}, w, on
		}
		untils := slices.DeleteFunc(ledger.Until("").Values(), func(u ledger.Until) bool { return !ledger.ValidUntil(on.kind, u) })
		blocks := slices.DeleteFunc(ledger.Blocks("").Values(), func(b ledger.Blocks) bool { return !ledger.ValidBlocks(w.kind, b) })
		k := ledger.ConstraintKey{
			Kind:        ledger.ConstraintDependency,
			Waiting:     w.id,
			Counterpart: on.id,
			Until:       untils[rng.IntN(len(untils))],
			Blocks:      blocks[rng.IntN(len(blocks))],
		}
		return k, w, on
	}
}

// randomProposal returns a small random book, a well-formed proposal over it
// and the equivalent addition, whose new items are named new-<j>.
func randomProposal(rng *rand.Rand) (*fixture, ledger.CycleProposal, cycle.Addition) {
	f := newFixture()
	var existing []genItem
	pick := func(items []genItem, kind ledger.ItemKind) genItem {
		var of []genItem
		for _, it := range items {
			if it.kind == kind {
				of = append(of, it)
			}
		}
		return of[rng.IntN(len(of))]
	}
	counts := []struct {
		kind ledger.ItemKind
		n    int
	}{{ledger.ItemTask, 1 + rng.IntN(2)}, {ledger.ItemUnit, 1 + rng.IntN(4)}, {ledger.ItemWorkItem, rng.IntN(4)}}
	for _, c := range counts {
		for i := range c.n {
			id := fmt.Sprintf("%s-%d", c.kind, i)
			parent := ""
			switch c.kind {
			case ledger.ItemUnit:
				parent = string(pick(existing, ledger.ItemTask).id)
			case ledger.ItemWorkItem:
				parent = string(pick(existing, ledger.ItemUnit).id)
			}
			f.item(c.kind, id, parent)
			if rng.IntN(8) == 0 {
				f.end(id)
			}
			existing = append(existing, genItem{id: ids.ItemID(id), kind: c.kind, ref: byID(id)})
		}
	}
	for range rng.IntN(5) {
		k, _, _ := randomKey(rng, existing)
		f.constrain(k)
	}
	kinds := ledger.ItemKind("").Values()
	all := slices.Clone(existing)
	var fresh []genItem
	for j := range rng.IntN(4) {
		it := genItem{id: ids.ItemID(fmt.Sprintf("new-%d", j)), kind: kinds[rng.IntN(len(kinds))], ref: byRef(fmt.Sprintf("r%d", j))}
		fresh = append(fresh, it)
		all = append(all, it)
	}
	var p ledger.CycleProposal
	var add cycle.Addition
	for _, it := range fresh {
		rec := ledger.ItemRecord{ID: it.id, Kind: it.kind}
		pi := ledger.ProposedItem{Ref: it.ref.Ref, Kind: it.kind}
		if it.kind != ledger.ItemTask {
			want := ledger.ItemTask
			if it.kind == ledger.ItemWorkItem {
				want = ledger.ItemUnit
			}
			parent := pick(all, want)
			rec.Parent, pi.Parent = parent.id, parent.ref
		}
		add.Items = append(add.Items, rec)
		p.Items = append(p.Items, pi)
	}
	for range 1 + rng.IntN(4) {
		k, w, on := randomKey(rng, all)
		add.Constraints = append(add.Constraints, k)
		p.Constraints = append(p.Constraints, ledger.ProposedConstraint{
			Kind: k.Kind, Waiting: w.ref, Counterpart: on.ref, Until: k.Until, Blocks: k.Blocks,
		})
	}
	return f, p, add
}

// TestProposalAgreesWithCheck checks on random proposals that CheckProposal
// gives the verdict and the cycle Check gives for the equivalent addition,
// with new identifiers mapped to their refs.
func TestProposalAgreesWithCheck(t *testing.T) {
	rng := rand.New(rand.NewPCG(45, 3))
	cycles := 0
	const n = 200
	for i := range n {
		f, p, add := randomProposal(rng)
		var want ledger.CycleResult
		if err := f.check(add); err != nil {
			ce, ok := errors.AsType[*ledger.CycleError](err)
			if !ok {
				t.Fatalf("proposal %d: Check = %v, want nil or a *ledger.CycleError", i, err)
			}
			want.Cycle = true
			for _, id := range ce.Items {
				if j, isNew := strings.CutPrefix(string(id), "new-"); isNew {
					want.Refs = append(want.Refs, "r"+j)
				} else {
					want.Items = append(want.Items, id)
				}
			}
			cycles++
		}
		got, err := f.propose(p)
		if err != nil {
			t.Fatalf("proposal %d: CheckProposal error = %v", i, err)
		}
		if got.Cycle != want.Cycle || !slices.Equal(got.Items, want.Items) || !slices.Equal(got.Refs, want.Refs) {
			t.Fatalf("proposal %d: CheckProposal = %+v, want %+v", i, got, want)
		}
	}
	t.Logf("%d proposals, %d refused", n, cycles)
	if cycles < n/10 || cycles > n-n/10 {
		t.Fatalf("%d of %d proposals refused, want between a tenth and nine tenths", cycles, n)
	}
}
