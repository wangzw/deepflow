package cycle_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

type fixture struct {
	book    *model.Book
	ended   map[ids.ItemID]bool
	project ids.ProjectID
}

func newFixture() *fixture {
	return &fixture{
		book:  &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{}},
		ended: map[ids.ItemID]bool{},
	}
}

// in makes the items added next belong to project p.
func (f *fixture) in(p string) *fixture {
	f.project = ids.ProjectID(p)
	return f
}

func (f *fixture) item(kind ledger.ItemKind, id, parent string) *fixture {
	rec := record(kind, id, parent)
	rec.Project = f.project
	f.book.Items[rec.ID] = rec
	return f
}

func (f *fixture) task(id string) *fixture           { return f.item(ledger.ItemTask, id, "") }
func (f *fixture) unit(id, task string) *fixture     { return f.item(ledger.ItemUnit, id, task) }
func (f *fixture) workItem(id, unit string) *fixture { return f.item(ledger.ItemWorkItem, id, unit) }

func (f *fixture) end(items ...string) *fixture {
	for _, id := range items {
		f.ended[ids.ItemID(id)] = true
	}
	return f
}

func (f *fixture) constrain(keys ...ledger.ConstraintKey) *fixture {
	for _, k := range keys {
		f.book.Constraints = append(f.book.Constraints, ledger.ConstraintRecord{Key: k})
	}
	return f
}

func (f *fixture) open(id ids.ItemID) bool { return !f.ended[id] }

func (f *fixture) check(add cycle.Addition) error { return cycle.Check(f.book, f.open, add) }

func record(kind ledger.ItemKind, id, parent string) ledger.ItemRecord {
	return ledger.ItemRecord{ID: ids.ItemID(id), Kind: kind, Parent: ids.ItemID(parent)}
}

func dep(waiting, on string, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintKey {
	return ledger.ConstraintKey{
		Kind:        ledger.ConstraintDependency,
		Waiting:     ids.ItemID(waiting),
		Counterpart: ids.ItemID(on),
		Until:       until,
		Blocks:      blocks,
	}
}

func wait(waiting, on string) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: ids.ItemID(waiting), Counterpart: ids.ItemID(on)}
}

func adding(keys ...ledger.ConstraintKey) cycle.Addition {
	return cycle.Addition{Constraints: keys}
}

func wantNoCycle(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Check = %v, want nil", err)
	}
}

func wantCycle(t *testing.T, err error, want ...string) {
	t.Helper()
	ce, ok := errors.AsType[*ledger.CycleError](err)
	if !ok {
		t.Fatalf("Check = %v, want a cycle through %v", err, want)
	}
	got := make([]string, len(ce.Items))
	for i, id := range ce.Items {
		got[i] = string(id)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("cycle through %v, want %v", got, want)
	}
}

// TestApproveVsLandIsNotCycle checks that the check goes by steps: waiting for
// an approval to start against waiting for a landing to board is no cycle,
// while waiting for a landing to start against waiting for an approval to
// board is one.
func TestApproveVsLandIsNotCycle(t *testing.T) {
	t.Run("approval to start, landing to board", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t").unit("v", "t").
			constrain(dep("v", "u", ledger.UntilApproved, ledger.BlocksStart))
		wantNoCycle(t, f.check(adding(dep("u", "v", ledger.UntilLanded, ledger.BlocksBoard))))
	})
	t.Run("both in one call", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t").unit("v", "t")
		wantNoCycle(t, f.check(adding(
			dep("v", "u", ledger.UntilApproved, ledger.BlocksStart),
			dep("u", "v", ledger.UntilLanded, ledger.BlocksBoard),
		)))
	})
	t.Run("landing to start, approval to board", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t").unit("v", "t").
			constrain(dep("u", "v", ledger.UntilApproved, ledger.BlocksBoard))
		wantCycle(t, f.check(adding(dep("v", "u", ledger.UntilLanded, ledger.BlocksStart))), "v", "u")
	})
}

// TestCrossProjectCycle checks that two projects each adding one dependency
// that together close a cycle get the second call refused with the items of
// both projects.
func TestCrossProjectCycle(t *testing.T) {
	f := newFixture().
		in("p1").task("t1").unit("a1", "t1").unit("a2", "t1").
		in("p2").task("t2").unit("b1", "t2").unit("b2", "t2").
		constrain(
			dep("a2", "a1", ledger.UntilLanded, ledger.BlocksStart),
			dep("b2", "b1", ledger.UntilLanded, ledger.BlocksStart),
		)
	first := dep("b1", "a2", ledger.UntilLanded, ledger.BlocksStart)
	wantNoCycle(t, f.check(adding(first)))
	f.constrain(first)
	err := f.check(adding(dep("a1", "b2", ledger.UntilLanded, ledger.BlocksStart)))
	wantCycle(t, err, "a1", "b2", "b1", "a2")
}

// TestWaitClosesCycle checks that a wait and a dependency together close a
// cycle, whichever of them the call adds.
func TestWaitClosesCycle(t *testing.T) {
	base := func() *fixture { return newFixture().task("t").unit("u", "t").unit("v", "t") }
	t.Run("wait added", func(t *testing.T) {
		f := base().constrain(dep("v", "u", ledger.UntilStarted, ledger.BlocksStart))
		wantCycle(t, f.check(adding(wait("u", "v"))), "u", "v")
	})
	t.Run("dependency added", func(t *testing.T) {
		f := base().constrain(wait("u", "v"))
		wantCycle(t, f.check(adding(dep("v", "u", ledger.UntilStarted, ledger.BlocksStart))), "v", "u")
	})
	t.Run("dependency in the same direction", func(t *testing.T) {
		f := base().constrain(dep("u", "v", ledger.UntilStarted, ledger.BlocksBoard))
		wantNoCycle(t, f.check(adding(wait("u", "v"))))
	})
}

// TestNewUnitUnderAwaitedTask checks that a unit registered under a task that
// another unit waits for is checked when it is registered.
func TestNewUnitUnderAwaitedTask(t *testing.T) {
	base := func() *fixture {
		return newFixture().task("t").unit("u1", "t").task("s").unit("a", "s").
			constrain(dep("a", "t", ledger.UntilCompleted, ledger.BlocksStart))
	}
	onA := dep("n", "a", ledger.UntilStarted, ledger.BlocksStart)
	t.Run("under the awaited task", func(t *testing.T) {
		add := cycle.Addition{Items: []ledger.ItemRecord{record(ledger.ItemUnit, "n", "t")}, Constraints: []ledger.ConstraintKey{onA}}
		wantCycle(t, base().check(add), "n", "a")
	})
	t.Run("under another task", func(t *testing.T) {
		add := cycle.Addition{Items: []ledger.ItemRecord{record(ledger.ItemUnit, "n", "s")}, Constraints: []ledger.ConstraintKey{onA}}
		wantNoCycle(t, base().check(add))
	})
	t.Run("without the dependency", func(t *testing.T) {
		add := cycle.Addition{Items: []ledger.ItemRecord{record(ledger.ItemUnit, "n", "t")}}
		wantNoCycle(t, base().check(add))
	})
}

// TestWorkItemOnOwnUnitApproval checks that a work item cannot wait, directly
// or through another unit, for the approval of its own unit.
func TestWorkItemOnOwnUnitApproval(t *testing.T) {
	base := func() *fixture { return newFixture().task("t").unit("u", "t").workItem("w", "u").unit("x", "t") }
	t.Run("directly", func(t *testing.T) {
		wantCycle(t, base().check(adding(dep("w", "u", ledger.UntilApproved, ledger.BlocksStart))), "w")
	})
	t.Run("through another unit", func(t *testing.T) {
		f := base().constrain(dep("x", "u", ledger.UntilApproved, ledger.BlocksStart))
		wantCycle(t, f.check(adding(dep("w", "x", ledger.UntilStarted, ledger.BlocksStart))), "w", "x")
	})
	t.Run("own unit started", func(t *testing.T) {
		wantNoCycle(t, base().check(adding(dep("w", "u", ledger.UntilStarted, ledger.BlocksStart))))
	})
}

// TestReplaceDependencyInOneCall checks that a dependency removed in the call
// that adds its replacement takes no part in the check.
func TestReplaceDependencyInOneCall(t *testing.T) {
	old := dep("b", "a", ledger.UntilLanded, ledger.BlocksStart)
	base := func() *fixture { return newFixture().task("t").unit("a", "t").unit("b", "t").constrain(old) }
	added := []ledger.ConstraintKey{
		dep("b", "a", ledger.UntilLanded, ledger.BlocksBoard),
		dep("a", "b", ledger.UntilStarted, ledger.BlocksStart),
	}
	t.Run("replaced", func(t *testing.T) {
		wantNoCycle(t, base().check(cycle.Addition{Constraints: added, Removed: []ledger.ConstraintKey{old}}))
	})
	t.Run("kept", func(t *testing.T) {
		wantCycle(t, base().check(cycle.Addition{Constraints: added}), "a", "b")
	})
}

// TestReaddedConstraintIsNotNew checks that adding again a live dependency or
// wait that lies on a cycle already in the book is accepted.
func TestReaddedConstraintIsNotNew(t *testing.T) {
	t.Run("dependency", func(t *testing.T) {
		again := dep("a", "b", ledger.UntilStarted, ledger.BlocksStart)
		f := newFixture().task("t").unit("a", "t").unit("b", "t").
			constrain(again, dep("b", "a", ledger.UntilStarted, ledger.BlocksStart))
		wantNoCycle(t, f.check(adding(again, again)))
	})
	t.Run("wait", func(t *testing.T) {
		f := newFixture().task("t").unit("a", "t").unit("b", "t").
			constrain(wait("a", "b"), dep("b", "a", ledger.UntilStarted, ledger.BlocksStart))
		wantNoCycle(t, f.check(adding(wait("a", "b"))))
	})
}

// TestExistingCycleNotReported checks that a cycle already in the book refuses
// only an addition whose own edge lies on a cycle.
func TestExistingCycleNotReported(t *testing.T) {
	base := func() *fixture {
		return newFixture().task("t").unit("a", "t").unit("b", "t").unit("c", "t").unit("d", "t").
			constrain(
				dep("a", "b", ledger.UntilStarted, ledger.BlocksStart),
				dep("b", "a", ledger.UntilStarted, ledger.BlocksStart),
			)
	}
	t.Run("unrelated", func(t *testing.T) {
		wantNoCycle(t, base().check(adding(dep("c", "d", ledger.UntilLanded, ledger.BlocksStart))))
	})
	t.Run("into the cycle", func(t *testing.T) {
		wantNoCycle(t, base().check(adding(dep("c", "a", ledger.UntilStarted, ledger.BlocksStart))))
	})
	t.Run("on the cycle", func(t *testing.T) {
		wantCycle(t, base().check(adding(dep("a", "b", ledger.UntilBoarded, ledger.BlocksStart))), "a", "b")
	})
}

// TestCycleItemsDeterministic checks that the reported cycle does not depend on
// the order in which the book's items were inserted, when two paths of equal
// length close it.
func TestCycleItemsDeterministic(t *testing.T) {
	items := []ledger.ItemRecord{
		record(ledger.ItemTask, "t", ""),
		record(ledger.ItemUnit, "u", "t"),
		record(ledger.ItemWorkItem, "w-b", "u"),
		record(ledger.ItemWorkItem, "w-a", "u"),
		record(ledger.ItemUnit, "x", "t"),
		record(ledger.ItemUnit, "y", "t"),
		record(ledger.ItemUnit, "z", "t"),
		record(ledger.ItemWorkItem, "z-1", "z"),
	}
	constraints := []ledger.ConstraintKey{
		dep("w-b", "x", ledger.UntilStarted, ledger.BlocksStart),
		dep("w-a", "x", ledger.UntilStarted, ledger.BlocksStart),
		dep("y", "u", ledger.UntilLanded, ledger.BlocksBoard),
		dep("z-1", "y", ledger.UntilLanded, ledger.BlocksStart),
	}
	add := adding(dep("x", "u", ledger.UntilApproved, ledger.BlocksStart))
	want := []ids.ItemID{"x", "w-a"}
	rng := rand.New(rand.NewPCG(45, 2))
	for i := range 50 {
		f := newFixture().end("z")
		for _, j := range rng.Perm(len(items)) {
			f.book.Items[items[j].ID] = items[j]
		}
		f.constrain(constraints...)
		err := f.check(add)
		if ce, ok := errors.AsType[*ledger.CycleError](err); !ok || !slices.Equal(ce.Items, want) {
			t.Fatalf("shuffle %d: Check = %v, want a cycle through %v", i, err, want)
		}
	}
}

// TestCheckRejectsMalformedAddition checks that an addition naming an unknown
// item or using a form the ledger does not allow is a non-recoverable error
// of the right class.
func TestCheckRejectsMalformedAddition(t *testing.T) {
	cases := []struct {
		name string
		add  cycle.Addition
		want error
	}{
		{"unknown waiting item", adding(dep("nobody", "u", ledger.UntilStarted, ledger.BlocksStart)), ledger.ErrNotFound},
		{"unknown counterpart", adding(dep("u", "nobody", ledger.UntilStarted, ledger.BlocksStart)), ledger.ErrNotFound},
		{"unknown counterpart of a wait", adding(wait("u", "nobody")), ledger.ErrNotFound},
		{"boarding of a work item", adding(dep("u", "w", ledger.UntilBoarded, ledger.BlocksStart)), ledger.ErrForm},
		{"start of a task", adding(dep("u", "t", ledger.UntilStarted, ledger.BlocksStart)), ledger.ErrForm},
		{"plan of a work item held back", adding(dep("w", "u", ledger.UntilStarted, ledger.BlocksPlan)), ledger.ErrForm},
		{"dependency of a task", adding(dep("t", "u", ledger.UntilStarted, ledger.BlocksStart)), ledger.ErrForm},
		{"wait for a task", adding(wait("u", "t")), ledger.ErrForm},
		{"wait of a work item", adding(wait("w", "v")), ledger.ErrForm},
		{"wait with steps", adding(ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: "u", Counterpart: "v", Until: ledger.UntilLanded}), ledger.ErrForm},
		{"unknown constraint kind", adding(ledger.ConstraintKey{Kind: "hold", Waiting: "u", Counterpart: "v"}), ledger.ErrForm},
		{"wait for an ended work item", adding(wait("u", "ended")), ledger.ErrForm},
		{"new item already on the ledger", cycle.Addition{Items: []ledger.ItemRecord{record(ledger.ItemUnit, "u", "t")}}, ledger.ErrForm},
		{"new item given twice", cycle.Addition{Items: []ledger.ItemRecord{record(ledger.ItemUnit, "n", "t"), record(ledger.ItemUnit, "n", "t")}}, ledger.ErrForm},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture().task("t").unit("u", "t").unit("v", "t").workItem("w", "u").workItem("ended", "v").end("ended")
			err := f.check(c.add)
			if !errors.Is(err, c.want) {
				t.Fatalf("Check = %v, want an error wrapping %v", err, c.want)
			}
			if ledger.IsRecoverable(err) {
				t.Errorf("IsRecoverable(%v) = true, want false", err)
			}
			if _, ok := errors.AsType[*ledger.CycleError](err); ok {
				t.Errorf("Check = %v, want no *CycleError", err)
			}
		})
	}
}

// TestCycleErrorIsRecoverable checks that a refusal is an unwrapped
// *ledger.CycleError that the ledger counts as recoverable.
func TestCycleErrorIsRecoverable(t *testing.T) {
	f := newFixture().task("t").unit("a", "t").unit("b", "t").
		constrain(dep("b", "a", ledger.UntilStarted, ledger.BlocksStart))
	err := f.check(adding(dep("a", "b", ledger.UntilStarted, ledger.BlocksStart)))
	if _, ok := errors.AsType[*ledger.CycleError](err); !ok || errors.Unwrap(err) != nil {
		t.Fatalf("Check = %#v, want an unwrapped *ledger.CycleError", err)
	}
	if !ledger.IsRecoverable(err) {
		t.Errorf("IsRecoverable(%v) = false, want true", err)
	}
}

// TestLongChainCycle checks that a cycle through every unit of a long chain of
// dependencies is found and lists every unit in cycle order.
func TestLongChainCycle(t *testing.T) {
	const n = 2000
	name := func(i int) string { return fmt.Sprintf("u%04d", i) }
	f := newFixture().task("t")
	for i := range n {
		f.unit(name(i), "t")
		if i > 0 {
			f.constrain(dep(name(i), name(i-1), ledger.UntilLanded, ledger.BlocksStart))
		}
	}
	want := []string{name(0)}
	for i := n - 1; i > 0; i-- {
		want = append(want, name(i))
	}
	wantCycle(t, f.check(adding(dep(name(0), name(n-1), ledger.UntilLanded, ledger.BlocksStart))), want...)
}

// TestCheckOddInputs checks Check on a nil book, a nil open predicate,
// dependencies of an item on itself, and items of an unknown kind or under a
// parent of the wrong kind.
func TestCheckOddInputs(t *testing.T) {
	t.Run("nil book and nil open", func(t *testing.T) {
		wantNoCycle(t, cycle.Check(nil, nil, cycle.Addition{}))
	})
	t.Run("nil book with new items", func(t *testing.T) {
		add := cycle.Addition{
			Items: []ledger.ItemRecord{record(ledger.ItemTask, "t", ""), record(ledger.ItemUnit, "a", "t"), record(ledger.ItemUnit, "b", "t")},
			Constraints: []ledger.ConstraintKey{
				dep("a", "b", ledger.UntilStarted, ledger.BlocksStart),
				dep("b", "a", ledger.UntilLanded, ledger.BlocksStart),
			},
		}
		wantCycle(t, cycle.Check(nil, nil, add), "a", "b")
	})
	t.Run("nil open takes every item as open", func(t *testing.T) {
		f := newFixture().task("t").unit("a", "t").unit("b", "t").end("b").
			constrain(dep("b", "a", ledger.UntilStarted, ledger.BlocksStart))
		add := adding(dep("a", "b", ledger.UntilStarted, ledger.BlocksStart))
		wantNoCycle(t, f.check(add))
		wantCycle(t, cycle.Check(f.book, nil, add), "a", "b")
	})
	t.Run("own start before own start", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t")
		wantCycle(t, f.check(adding(dep("u", "u", ledger.UntilStarted, ledger.BlocksStart))), "u")
	})
	t.Run("own start before own boarding", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t")
		wantNoCycle(t, f.check(adding(dep("u", "u", ledger.UntilStarted, ledger.BlocksBoard))))
	})
	t.Run("items outside the hierarchy", func(t *testing.T) {
		f := newFixture().task("t").unit("u", "t").item("odd", "x", "u").workItem("w", "t").unit("v", "w").
			constrain(dep("v", "u", ledger.UntilLanded, ledger.BlocksStart))
		wantNoCycle(t, f.check(adding(
			dep("u", "w", ledger.UntilStarted, ledger.BlocksStart),
			dep("v", "t", ledger.UntilCompleted, ledger.BlocksStart),
		)))
	})
}
