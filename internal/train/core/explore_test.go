package core

import (
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// edgeKind is the kind of a transition; reachability checks select transitions by a set of kinds.
type edgeKind uint8

// kindSet is a set of edge kinds.
type kindSet uint64

func kindsOf(ks ...edgeKind) kindSet {
	var s kindSet
	for _, k := range ks {
		s |= 1 << k
	}
	return s
}

func (s kindSet) has(k edgeKind) bool { return s&(1<<k) != 0 }

// transition is one step out of a configuration. label is what a trace prints for it.
type transition[C, L any] struct {
	kind  edgeKind
	label L
	to    C
}

// system is a finite transition system that explore searches breadth first.
type system[C any, L fmt.Stringer] struct {
	initial C
	// next emits every transition out of c, in an order that depends only on c. An error means the system has
	// no defined way on from c.
	next func(c C, emit func(transition[C, L])) error
	// key appends to buf the canonical key of c: two configurations with equal keys behave alike from then on.
	key func(c C, buf []byte) []byte
	// invariant checks a state property on every configuration reached; nil checks none.
	invariant func(c C) error
	// step checks a transition property on every transition explored; nil checks none.
	step func(from C, t transition[C, L]) error
	// loop checks a transition property on every transition explored that leads back to its own configuration,
	// after step; nil checks none.
	loop func(c C, t transition[C, L]) error
	// marks returns the predicates reachability checks refer to, one bit each; nil marks nothing.
	marks func(c C) uint64
	// ceiling is how many configurations the search may reach; passing it fails the search.
	ceiling int
	// limit, when positive, is how many configurations the search reaches before it stops: a transition to one more
	// ends the search without an error and marks the exploration truncated. It is checked before the ceiling.
	limit int
}

var (
	// errCeiling is wrapped by the error of a search that passed its ceiling.
	errCeiling = errors.New("state ceiling passed")
	// errTruncated is wrapped by the error of a reachability check asked of a truncated exploration.
	errTruncated = errors.New("exploration truncated")
)

// exploration is the graph a search built: every configuration reached, its breadth-first parent, and every
// transition between two different configurations. Self-loops are counted but not stored. seen holds the 128-bit
// FNV-1a hash of each key, not the key: two configurations merge if their keys are equal or their hashes collide.
// The hash takes no seed, so every search of a system reaches the same configurations in the same order. In a
// truncated exploration the configurations not yet searched have no transitions.
type exploration[C any, L fmt.Stringer] struct {
	sys    *system[C, L]
	hasher hash.Hash
	buf    []byte
	seen   map[[16]byte]int32
	digest hash.Hash
	parent []int32
	via    []uint16
	depth  []int32
	marks  []uint64
	first  []int32
	to     []int32
	kind   []edgeKind
	stats  exploreStats
}

// exploreStats are the measurements of one search. edges counts every transition explored, self-loops and
// transitions to configurations already reached included. peakHeap is sampled from the whole process. digest is
// a hash of the visited set in the order the configurations were reached. truncated tells that the search stopped
// at its limit.
type exploreStats struct {
	states    int
	edges     int
	depth     int
	wall      time.Duration
	peakHeap  uint64
	digest    [16]byte
	truncated bool
}

func (s exploreStats) perSecond() float64 { return float64(s.states) / s.wall.Seconds() }

func (s exploreStats) String() string {
	line := fmt.Sprintf("states=%d edges=%d depth=%d wall=%.2fs states/s=%.0f peak_heap=%.1fMiB digest=%x",
		s.states, s.edges, s.depth, s.wall.Seconds(), s.perSecond(), float64(s.peakHeap)/(1<<20), s.digest)
	if s.truncated {
		line += " truncated"
	}
	return line
}

// violation is a failed check with the shortest trace from the initial configuration to where it failed.
type violation struct {
	err   error
	trace []string
}

func (v *violation) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v\nshortest trace, %d steps:", v.err, len(v.trace))
	for i, s := range v.trace {
		fmt.Fprintf(&b, "\n%4d. %s", i+1, s)
	}
	return b.String()
}

func (v *violation) Unwrap() error { return v.err }

const heapSampleEvery = 4096

// explore searches sys breadth first from its initial configuration. It stops at the first failed check, at a
// configuration the system cannot continue from, or when the ceiling is passed; the exploration it returns then
// covers what was reached so far. It also stops, without an error, at the limit.
func explore[C any, L fmt.Stringer](sys *system[C, L]) (*exploration[C, L], error) {
	g := &exploration[C, L]{
		sys:    sys,
		hasher: fnv.New128a(),
		seen:   map[[16]byte]int32{},
		digest: fnv.New128a(),
	}
	start := time.Now()
	defer func() {
		g.stats.states = len(g.parent)
		g.stats.wall = time.Since(start)
		g.digest.Sum(g.stats.digest[:0])
		g.sampleHeap()
	}()
	queue := []C{sys.initial}
	g.add(g.hash(sys.initial), -1, 0, sys.initial)
	if err := g.checkState(0, sys.initial); err != nil {
		return g, err
	}
	for n := int32(0); int(n) < len(g.parent); n++ {
		c := queue[0]
		var zero C
		queue[0] = zero
		queue = queue[1:]
		g.first = append(g.first, int32(len(g.to)))
		var count int
		var failed error
		err := sys.next(c, func(t transition[C, L]) {
			if failed != nil || g.stats.truncated {
				return
			}
			i := count
			count++
			g.stats.edges++
			if i > math.MaxUint16 {
				failed = fmt.Errorf("more than %d transitions out of one configuration", math.MaxUint16+1)
				return
			}
			if sys.step != nil {
				if err := sys.step(c, t); err != nil {
					failed = g.violation(n, []int{i}, err)
					return
				}
			}
			k := g.hash(t.to)
			id, ok := g.seen[k]
			if !ok {
				if sys.limit > 0 && len(g.parent) >= sys.limit {
					g.stats.truncated = true
					return
				}
				if len(g.parent) >= sys.ceiling {
					failed = fmt.Errorf("%w: more than %d states, at depth %d", errCeiling, sys.ceiling, g.depth[n]+1)
					return
				}
				id = g.add(k, n, uint16(i), t.to)
				queue = append(queue, t.to)
				if err := g.checkState(id, t.to); err != nil {
					failed = err
					return
				}
			}
			if id == n {
				if sys.loop != nil {
					if err := sys.loop(c, t); err != nil {
						failed = g.violation(n, []int{i}, err)
					}
				}
				return
			}
			g.to = append(g.to, id)
			g.kind = append(g.kind, t.kind)
		})
		if failed != nil {
			return g, failed
		}
		if err != nil {
			return g, g.violation(n, nil, fmt.Errorf("no defined transitions: %w", err))
		}
		if g.stats.truncated {
			for len(g.first) <= len(g.parent) {
				g.first = append(g.first, int32(len(g.to)))
			}
			return g, nil
		}
		if n%heapSampleEvery == 0 {
			g.sampleHeap()
		}
	}
	g.first = append(g.first, int32(len(g.to)))
	return g, nil
}

func (g *exploration[C, L]) hash(c C) [16]byte {
	g.buf = g.sys.key(c, g.buf[:0])
	g.hasher.Reset()
	g.hasher.Write(g.buf)
	var k [16]byte
	g.hasher.Sum(k[:0])
	return k
}

func (g *exploration[C, L]) add(k [16]byte, parent int32, via uint16, c C) int32 {
	id := int32(len(g.parent))
	g.seen[k] = id
	g.digest.Write(k[:])
	g.parent = append(g.parent, parent)
	g.via = append(g.via, via)
	depth := int32(0)
	if parent >= 0 {
		depth = g.depth[parent] + 1
	}
	g.depth = append(g.depth, depth)
	g.stats.depth = max(g.stats.depth, int(depth))
	var m uint64
	if g.sys.marks != nil {
		m = g.sys.marks(c)
	}
	g.marks = append(g.marks, m)
	return id
}

func (g *exploration[C, L]) checkState(id int32, c C) error {
	if g.sys.invariant == nil {
		return nil
	}
	if err := g.sys.invariant(c); err != nil {
		return g.violation(id, nil, err)
	}
	return nil
}

func (g *exploration[C, L]) sampleHeap() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	g.stats.peakHeap = max(g.stats.peakHeap, m.HeapAlloc)
}

// path returns the transition indexes that lead from the initial configuration to node n along the breadth-first
// tree, which is a shortest path.
func (g *exploration[C, L]) path(n int32) []int {
	var p []int
	for ; g.parent[n] >= 0; n = g.parent[n] {
		p = append(p, int(g.via[n]))
	}
	slices.Reverse(p)
	return p
}

// transitionAt returns the i-th transition out of c.
func (g *exploration[C, L]) transitionAt(c C, i int) (transition[C, L], error) {
	var got transition[C, L]
	j, found := 0, false
	err := g.sys.next(c, func(t transition[C, L]) {
		if j == i {
			got, found = t, true
		}
		j++
	})
	if err == nil && !found {
		err = fmt.Errorf("configuration has %d transitions, no transition %d", j, i)
	}
	return got, err
}

// replay follows the transition indexes from the initial configuration and returns what each step prints and
// the configuration reached.
func (g *exploration[C, L]) replay(path []int) ([]string, C, error) {
	c := g.sys.initial
	trace := make([]string, 0, len(path))
	for _, i := range path {
		t, err := g.transitionAt(c, i)
		if err != nil {
			return trace, c, fmt.Errorf("replaying the trace: %w", err)
		}
		trace = append(trace, t.label.String())
		c = t.to
	}
	return trace, c, nil
}

// violation wraps err with the shortest trace to node n followed by the transitions extra out of it.
func (g *exploration[C, L]) violation(n int32, extra []int, err error) error {
	trace, _, rerr := g.replay(append(g.path(n), extra...))
	if rerr != nil {
		return errors.Join(err, rerr)
	}
	return &violation{err: err, trace: trace}
}

func (g *exploration[C, L]) edges(n int32) (to []int32, kind []edgeKind) {
	return g.to[g.first[n]:g.first[n+1]], g.kind[g.first[n]:g.first[n+1]]
}

// components numbers the strongly connected components of the graph of the transitions whose kinds are in ks.
func (g *exploration[C, L]) components(ks kindSet) (comp []int32, size []int32) {
	n := len(g.parent)
	index, low := make([]int32, n), make([]int32, n)
	comp = make([]int32, n)
	onStack := make([]bool, n)
	var stack []int32
	type frame struct{ v, e int32 }
	var calls []frame
	next := int32(1)
	visit := func(v int32) {
		index[v], low[v] = next, next
		next++
		stack = append(stack, v)
		onStack[v] = true
		calls = append(calls, frame{v, g.first[v]})
	}
	for s := range int32(n) {
		if index[s] != 0 {
			continue
		}
		visit(s)
		for len(calls) > 0 {
			f := &calls[len(calls)-1]
			v := f.v
			if f.e < g.first[v+1] {
				e := f.e
				f.e++
				if !ks.has(g.kind[e]) {
					continue
				}
				switch w := g.to[e]; {
				case index[w] == 0:
					visit(w)
				case onStack[w]:
					low[v] = min(low[v], index[w])
				}
				continue
			}
			calls = calls[:len(calls)-1]
			if len(calls) > 0 {
				p := calls[len(calls)-1].v
				low[p] = min(low[p], low[v])
			}
			if low[v] != index[v] {
				continue
			}
			id := int32(len(size))
			size = append(size, 0)
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp[w] = id
				size[id]++
				if w == v {
					break
				}
			}
		}
	}
	return comp, size
}

// refuseTruncated returns an error wrapping errTruncated when the search behind g stopped at its limit: a
// reachability check on part of the graph could miss what it looks for.
func (g *exploration[C, L]) refuseTruncated(what string) error {
	if g.stats.truncated {
		return fmt.Errorf("%s: %w at %d states", what, errTruncated, len(g.parent))
	}
	return nil
}

// cycle returns a violation when the transitions whose kinds are in ks form a cycle through two or more
// configurations; self-loops do not count. The trace leads to the shallowest configuration on such a cycle and
// then once around it. It refuses a truncated exploration.
func (g *exploration[C, L]) cycle(ks kindSet, what string) error {
	if err := g.refuseTruncated(what); err != nil {
		return err
	}
	comp, size := g.components(ks)
	start := int32(-1)
	for v := range int32(len(g.parent)) {
		if size[comp[v]] > 1 {
			start = v
			break
		}
	}
	if start < 0 {
		return nil
	}
	// Breadth first within the component, back to start: the shortest loop through it.
	prev := map[int32]int32{start: -1}
	queue := []int32{start}
	last := int32(-1)
	for len(queue) > 0 && last < 0 {
		v := queue[0]
		queue = queue[1:]
		to, kind := g.edges(v)
		for i, w := range to {
			if !ks.has(kind[i]) || comp[w] != comp[start] {
				continue
			}
			if w == start {
				last = v
				break
			}
			if _, ok := prev[w]; !ok {
				prev[w] = v
				queue = append(queue, w)
			}
		}
	}
	loop := []int32{start}
	for v := last; v != start; v = prev[v] {
		loop = append(loop, v)
	}
	slices.Reverse(loop[1:])
	loop = append(loop, start)
	err := fmt.Errorf("%s: a cycle through %d configurations", what, len(loop)-1)
	trace, c, rerr := g.replay(g.path(start))
	if rerr != nil {
		return errors.Join(err, rerr)
	}
	for _, w := range loop[1:] {
		t, ferr := g.edgeTo(c, w, ks)
		if ferr != nil {
			return errors.Join(err, ferr)
		}
		trace = append(trace, t.label.String())
		c = t.to
	}
	return &violation{err: err, trace: trace}
}

// edgeTo returns the first transition out of c whose kind is in ks and that leads to node w.
func (g *exploration[C, L]) edgeTo(c C, w int32, ks kindSet) (transition[C, L], error) {
	var got transition[C, L]
	found := false
	err := g.sys.next(c, func(t transition[C, L]) {
		if !found && ks.has(t.kind) && g.seen[g.hash(t.to)] == w {
			got, found = t, true
		}
	})
	if err == nil && !found {
		err = fmt.Errorf("no transition to configuration %d", w)
	}
	return got, err
}

// cannotReach returns a violation when a configuration marked with bit from (every configuration when from is
// negative) has no path of transitions whose kinds are in ks to a configuration marked with bit goal. The trace
// leads to the shallowest such configuration. It refuses a truncated exploration.
func (g *exploration[C, L]) cannotReach(from, goal int, ks kindSet, what string) error {
	if err := g.refuseTruncated(what); err != nil {
		return err
	}
	n := len(g.parent)
	rfirst := make([]int32, n+1)
	for v := range int32(n) {
		to, kind := g.edges(v)
		for i, w := range to {
			if ks.has(kind[i]) {
				rfirst[w+1]++
			}
		}
	}
	for v := range n {
		rfirst[v+1] += rfirst[v]
	}
	rsrc := make([]int32, rfirst[n])
	fill := slices.Clone(rfirst[:n])
	for v := range int32(n) {
		to, kind := g.edges(v)
		for i, w := range to {
			if ks.has(kind[i]) {
				rsrc[fill[w]] = v
				fill[w]++
			}
		}
	}
	reached := make([]bool, n)
	var queue []int32
	for v := range int32(n) {
		if g.marks[v]&(1<<goal) != 0 {
			reached[v] = true
			queue = append(queue, v)
		}
	}
	for len(queue) > 0 {
		w := queue[0]
		queue = queue[1:]
		for _, v := range rsrc[rfirst[w]:rfirst[w+1]] {
			if !reached[v] {
				reached[v] = true
				queue = append(queue, v)
			}
		}
	}
	for v := range int32(n) {
		if !reached[v] && (from < 0 || g.marks[v]&(1<<from) != 0) {
			return g.violation(v, nil, fmt.Errorf("%s: configuration %d cannot reach the goal", what, v))
		}
	}
	return nil
}

// toy is a configuration of the toy systems: a point on a grid, or a node of a listed graph in x.
type toy struct{ x, y int }

type toyLabel string

func (l toyLabel) String() string { return string(l) }

type toyEdge struct {
	from, to int
	kind     edgeKind
}

func toyKey(c toy, buf []byte) []byte { return fmt.Appendf(buf, "%d,%d", c.x, c.y) }

// grid moves right or up on a w by h grid, right first.
func grid(w, h int) *system[toy, toyLabel] {
	return &system[toy, toyLabel]{
		next: func(c toy, emit func(transition[toy, toyLabel])) error {
			if c.x+1 < w {
				emit(transition[toy, toyLabel]{label: "right", to: toy{c.x + 1, c.y}})
			}
			if c.y+1 < h {
				emit(transition[toy, toyLabel]{label: "up", to: toy{c.x, c.y + 1}})
			}
			return nil
		},
		key:     toyKey,
		ceiling: w * h,
	}
}

// listed has the listed edges; node goal has mark bit 0.
func listed(goal int, edges ...toyEdge) *system[toy, toyLabel] {
	return &system[toy, toyLabel]{
		next: func(c toy, emit func(transition[toy, toyLabel])) error {
			for _, e := range edges {
				if e.from == c.x {
					emit(transition[toy, toyLabel]{kind: e.kind, label: toyLabel(fmt.Sprintf("%d->%d", e.from, e.to)), to: toy{x: e.to}})
				}
			}
			return nil
		},
		key: toyKey,
		marks: func(c toy) uint64 {
			if c.x == goal {
				return 1
			}
			return 0
		},
		ceiling: 100,
	}
}

func wantTrace(t *testing.T, err error, want ...string) {
	t.Helper()
	var v *violation
	if !errors.As(err, &v) {
		t.Fatalf("want a violation with a trace, got %v", err)
	}
	if !slices.Equal(v.trace, want) {
		t.Fatalf("trace %q, want %q", v.trace, want)
	}
}

func mustExplore[C any, L fmt.Stringer](t *testing.T, sys *system[C, L]) *exploration[C, L] {
	t.Helper()
	g, err := explore(sys)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestExplorerOnToyModels checks the explorer on toy systems with known answers: the state count, the shortest
// trace of a violation, a self-loop that fails its check, a configuration that cannot reach the goal, a cycle within
// a set of kinds, the ceiling, and the limit.
func TestExplorerOnToyModels(t *testing.T) {
	t.Run("state count", func(t *testing.T) {
		g := mustExplore(t, grid(4, 3))
		if s := g.stats; s.states != 12 || s.edges != 3*3+4*2 || s.depth != 5 {
			t.Fatalf("got %v, want 12 states, 17 edges, depth 5", s)
		}
	})
	t.Run("invariant violation", func(t *testing.T) {
		sys := grid(5, 5)
		bad := errors.New("reached (2,1)")
		sys.invariant = func(c toy) error {
			if c == (toy{2, 1}) {
				return bad
			}
			return nil
		}
		_, err := explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "right", "right", "up")
	})
	t.Run("transition violation", func(t *testing.T) {
		sys := grid(5, 5)
		bad := errors.New("up from the third row")
		sys.step = func(from toy, tr transition[toy, toyLabel]) error {
			if from.y == 2 && tr.label == "up" {
				return bad
			}
			return nil
		}
		_, err := explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "up", "up", "up")
	})
	t.Run("self-loop violation", func(t *testing.T) {
		// Nodes 0 to 2 in a row; each stays put, with a label only at node 2.
		sys := &system[toy, toyLabel]{
			next: func(c toy, emit func(transition[toy, toyLabel])) error {
				if c.x < 2 {
					emit(transition[toy, toyLabel]{label: "on", to: toy{x: c.x + 1}})
				}
				stay := toyLabel("")
				if c.x == 2 {
					stay = "stay"
				}
				emit(transition[toy, toyLabel]{label: stay, to: c})
				return nil
			},
			key:     toyKey,
			ceiling: 3,
		}
		bad := errors.New("a labelled self-loop")
		var checked []toy
		sys.loop = func(c toy, tr transition[toy, toyLabel]) error {
			checked = append(checked, c)
			if tr.label != "" {
				return bad
			}
			return nil
		}
		_, err := explore(sys)
		if !errors.Is(err, bad) {
			t.Fatalf("got %v, want %v", err, bad)
		}
		wantTrace(t, err, "on", "on", "stay")
		if want := []toy{{x: 0}, {x: 1}, {x: 2}}; !slices.Equal(checked, want) {
			t.Fatalf("self-loop check called at %v, want only the self-loops at %v", checked, want)
		}
	})
	t.Run("cannot reach the goal", func(t *testing.T) {
		const a, b edgeKind = 0, 1
		g := mustExplore(t, listed(3,
			toyEdge{0, 1, a}, toyEdge{1, 2, a}, toyEdge{2, 3, a}, toyEdge{0, 4, a}, toyEdge{4, 5, a}, toyEdge{5, 4, a},
			toyEdge{5, 3, b}))
		if err := g.cannotReach(-1, 0, kindsOf(a, b), "goal"); err != nil {
			t.Fatalf("with both kinds every node reaches the goal: %v", err)
		}
		wantTrace(t, g.cannotReach(-1, 0, kindsOf(a), "goal"), "0->4")
	})
	t.Run("cycle", func(t *testing.T) {
		const a, b edgeKind = 0, 1
		g := mustExplore(t, listed(-1,
			toyEdge{0, 0, a}, toyEdge{0, 1, a}, toyEdge{1, 2, a}, toyEdge{2, 1, b}, toyEdge{2, 3, a}, toyEdge{3, 3, a}))
		if g.stats.edges != 6 {
			t.Fatalf("edges %d, want 6 with the self-loops", g.stats.edges)
		}
		if err := g.cycle(kindsOf(a), "loop"); err != nil {
			t.Fatalf("self-loops and a cycle that needs kind b reported: %v", err)
		}
		wantTrace(t, g.cycle(kindsOf(a, b), "loop"), "0->1", "1->2", "2->1")
	})
	t.Run("ceiling", func(t *testing.T) {
		sys := grid(10, 10)
		sys.ceiling = 50
		_, err := explore(sys)
		if !errors.Is(err, errCeiling) || !strings.Contains(err.Error(), "more than 50 states") {
			t.Fatalf("got %v, want the ceiling of 50 passed", err)
		}
	})
	t.Run("limit", func(t *testing.T) {
		sys := grid(10, 10)
		sys.limit = 50
		g := mustExplore(t, sys)
		if !g.stats.truncated || g.stats.states != 50 || !strings.HasSuffix(g.stats.String(), " truncated") {
			t.Fatalf("got %v, want the search stopped at 50 states and marked truncated", g.stats)
		}
		if err := g.cycle(kindsOf(0), "loop"); !errors.Is(err, errTruncated) {
			t.Fatalf("cycle on a truncated exploration: got %v, want it refused", err)
		}
		if err := g.cannotReach(-1, 0, kindsOf(0), "goal"); !errors.Is(err, errTruncated) {
			t.Fatalf("cannotReach on a truncated exploration: got %v, want it refused", err)
		}
		exact := grid(4, 3)
		exact.limit = 12
		if g := mustExplore(t, exact); g.stats.truncated || g.stats.states != 12 {
			t.Fatalf("got %v, want all 12 states and no truncation when no 13th exists", g.stats)
		}
		low := grid(10, 10)
		low.limit, low.ceiling = 50, 50
		if g := mustExplore(t, low); !g.stats.truncated {
			t.Fatalf("got %v, want the limit to stop the search before the equal ceiling fails it", g.stats)
		}
	})
}
