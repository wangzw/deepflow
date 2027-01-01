package modelcheck_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// toy is a configuration of the toy systems: a point on a grid, or a node of
// a listed graph in x.
type toy struct{ x, y int }

type toyLabel string

func (l toyLabel) String() string { return string(l) }

type (
	toySystem     = modelcheck.System[toy, toyLabel]
	toyTransition = modelcheck.Transition[toy, toyLabel]
)

type toyEdge struct {
	from, to int
	kind     modelcheck.Kind
}

func toyKey(c toy, buf []byte) []byte { return fmt.Appendf(buf, "%d,%d", c.x, c.y) }

// grid moves right or up on a w by h grid, right first.
func grid(w, h int) *toySystem {
	return &toySystem{
		Next: func(c toy, emit func(toyTransition)) error {
			if c.x+1 < w {
				emit(toyTransition{Label: "right", To: toy{c.x + 1, c.y}})
			}
			if c.y+1 < h {
				emit(toyTransition{Label: "up", To: toy{c.x, c.y + 1}})
			}
			return nil
		},
		Key:     toyKey,
		Ceiling: w * h,
	}
}

// listed has the listed edges from node 0; marks gives the mark bits of a
// node.
func listed(marks map[int]uint64, edges ...toyEdge) *toySystem {
	return &toySystem{
		Next: func(c toy, emit func(toyTransition)) error {
			for _, e := range edges {
				if e.from == c.x {
					emit(toyTransition{Kind: e.kind, Label: toyLabel(fmt.Sprintf("%d->%d", e.from, e.to)), To: toy{x: e.to}})
				}
			}
			return nil
		},
		Key:     toyKey,
		Marks:   func(c toy) uint64 { return marks[c.x] },
		Ceiling: 100,
	}
}

func wantTrace(t *testing.T, err error, want ...string) {
	t.Helper()
	var v *modelcheck.Violation
	if !errors.As(err, &v) {
		t.Fatalf("want a violation with a trace, got %v", err)
	}
	if !slices.Equal(v.Trace, want) {
		t.Fatalf("trace %q, want %q", v.Trace, want)
	}
}

func mustExplore(t *testing.T, sys *toySystem) *modelcheck.Graph[toy, toyLabel] {
	t.Helper()
	g, err := modelcheck.Explore(sys)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestExplorerOnToyModels checks the explorer on toy systems with known
// answers: the state count, the shortest trace of a violation, a
// configuration that cannot reach the goal, a cycle within a set of kinds,
// and the ceiling.
func TestExplorerOnToyModels(t *testing.T) {
	t.Run("state count", func(t *testing.T) {
		g := mustExplore(t, grid(4, 3))
		if s := g.Stats(); s.States != 12 || s.Edges != 3*3+4*2 || s.Depth != 5 {
			t.Fatalf("got %v, want 12 states, 17 edges, depth 5", s)
		}
	})
	t.Run("state violation", func(t *testing.T) {
		sys := grid(5, 5)
		bad := errors.New("reached (2,1)")
		sys.State = func(c toy) error {
			if c == (toy{2, 1}) {
				return bad
			}
			return nil
		}
		_, err := modelcheck.Explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "right", "right", "up")
	})
	t.Run("step violation", func(t *testing.T) {
		sys := grid(5, 5)
		bad := errors.New("up from the third row")
		sys.Step = func(from toy, tr toyTransition) error {
			if from.y == 2 && tr.Label == "up" {
				return bad
			}
			return nil
		}
		_, err := modelcheck.Explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "up", "up", "up")
	})
	t.Run("no defined transitions", func(t *testing.T) {
		sys := grid(5, 5)
		next := sys.Next
		bad := errors.New("no rule at (1,1)")
		sys.Next = func(c toy, emit func(toyTransition)) error {
			if c == (toy{1, 1}) {
				return bad
			}
			return next(c, emit)
		}
		_, err := modelcheck.Explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "right", "up")
	})
	t.Run("kind out of range", func(t *testing.T) {
		_, err := modelcheck.Explore(listed(nil, toyEdge{0, 1, 64}))
		if err == nil || !strings.Contains(err.Error(), "kind 64") {
			t.Fatalf("got %v, want kind 64 refused", err)
		}
	})
	t.Run("cannot reach the goal", func(t *testing.T) {
		const a, b modelcheck.Kind = 0, 1
		marks := map[int]uint64{3: 1 << 0, 1: 1 << 1, 5: 1 << 2}
		g := mustExplore(t, listed(marks,
			toyEdge{0, 1, a}, toyEdge{1, 2, a}, toyEdge{2, 3, a}, toyEdge{0, 4, a}, toyEdge{4, 5, a}, toyEdge{5, 4, a},
			toyEdge{5, 3, b}))
		if err := g.CannotReach(-1, 0, modelcheck.KindsOf(a, b), "goal"); err != nil {
			t.Fatalf("with both kinds every node reaches the goal: %v", err)
		}
		wantTrace(t, g.CannotReach(-1, 0, modelcheck.KindsOf(a), "goal"), "0->4")
		if err := g.CannotReach(1, 0, modelcheck.KindsOf(a), "goal"); err != nil {
			t.Fatalf("the node marked 1 reaches the goal: %v", err)
		}
		wantTrace(t, g.CannotReach(2, 0, modelcheck.KindsOf(a), "goal"), "0->4", "4->5")
		if err := g.CannotReach(-1, 64, modelcheck.KindsOf(a), "goal"); err == nil {
			t.Fatal("mark 64 accepted")
		}
	})
	t.Run("cycle", func(t *testing.T) {
		const a, b modelcheck.Kind = 0, 1
		g := mustExplore(t, listed(nil,
			toyEdge{0, 0, a}, toyEdge{0, 1, a}, toyEdge{1, 2, a}, toyEdge{2, 1, b}, toyEdge{2, 3, a}, toyEdge{3, 3, a}))
		if e := g.Stats().Edges; e != 6 {
			t.Fatalf("edges %d, want 6 with the self-loops", e)
		}
		if err := g.Cycle(modelcheck.KindsOf(a), "loop"); err != nil {
			t.Fatalf("self-loops and a cycle that needs kind b reported: %v", err)
		}
		wantTrace(t, g.Cycle(modelcheck.KindsOf(a, b), "loop"), "0->1", "1->2", "2->1")
	})
	t.Run("ceiling", func(t *testing.T) {
		sys := grid(10, 10)
		sys.Ceiling = 50
		g, err := modelcheck.Explore(sys)
		if !errors.Is(err, modelcheck.ErrCeiling) || !strings.Contains(err.Error(), "more than 50 states") {
			t.Fatalf("got %v, want the ceiling of 50 passed", err)
		}
		if s := g.Stats().States; s != 50 {
			t.Fatalf("%d states reached, want 50", s)
		}
		if g.Cycle(modelcheck.KindsOf(0), "loop") == nil || g.CannotReach(-1, 0, modelcheck.KindsOf(0), "goal") == nil {
			t.Fatal("a check of an unfinished search passed")
		}
	})
}

// TestExploreIsReproducible checks that two searches of one system reach the
// same configurations in the same order, and that the digest tells another
// system apart.
func TestExploreIsReproducible(t *testing.T) {
	first, second := mustExplore(t, grid(6, 5)).Stats(), mustExplore(t, grid(6, 5)).Stats()
	t.Logf("grid 6x5: %v", first)
	if first.States != second.States || first.Edges != second.Edges || first.Digest != second.Digest {
		t.Fatalf("first search %v, second %v", first, second)
	}
	if other := mustExplore(t, grid(5, 6)).Stats(); other.Digest == first.Digest {
		t.Fatalf("grid 5x6 has the digest of grid 6x5: %v", other)
	}
}
