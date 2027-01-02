package modelcheck

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"math/bits"
	"slices"
	"strings"
	"time"
)

// Kind is the kind of a transition, below 64. The cycle and reachability
// checks select transitions by a set of kinds.
type Kind uint8

// kindLimit bounds Kind and the mark bits: both are bits of a uint64.
const kindLimit = 64

// Kinds is a set of transition kinds.
type Kinds uint64

// KindsOf returns the set of ks; a kind of 64 or more is not representable
// and is left out.
func KindsOf(ks ...Kind) Kinds {
	var s Kinds
	for _, k := range ks {
		if k < kindLimit {
			s |= 1 << k
		}
	}
	return s
}

// Has reports whether k is in s.
func (s Kinds) Has(k Kind) bool { return k < kindLimit && s&(1<<k) != 0 }

// Transition is one step out of a configuration. Label is what a trace
// prints for it.
type Transition[C any, L fmt.Stringer] struct {
	Kind  Kind
	Label L
	To    C
}

// System is a finite transition system that Explore searches breadth first.
// Next and Key are required; State, Step and Marks may be nil.
type System[C any, L fmt.Stringer] struct {
	// Initial is the configuration the search starts from.
	Initial C
	// Next emits every transition out of c, in an order that depends only on
	// c. An error means the system has no defined way on from c and fails the
	// search.
	Next func(c C, emit func(Transition[C, L])) error
	// Key appends to buf the canonical key of c: two configurations with
	// equal keys behave alike from then on.
	Key func(c C, buf []byte) []byte
	// State checks every configuration the first time it is reached.
	State func(c C) error
	// Step checks every transition explored.
	Step func(from C, t Transition[C, L]) error
	// Marks returns the predicates of c that CannotReach refers to, one bit
	// each.
	Marks func(c C) uint64
	// Ceiling, at least 1, is how many configurations the search may reach,
	// the initial one included; reaching one more fails the search with
	// ErrCeiling.
	Ceiling int
}

// ErrCeiling is wrapped by the error of a search that passed its ceiling.
var ErrCeiling = errors.New("state ceiling passed")

// Stats are the measurements of one search. Edges counts every transition
// explored, self-loops and transitions to configurations already reached
// included. Wall is for logs only. Digest is a hash of the reached
// configurations' keys in the order they were reached.
type Stats struct {
	States int
	Edges  int
	Depth  int
	Wall   time.Duration
	Digest [16]byte
}

// String prints the statistics on one line.
func (s Stats) String() string {
	return fmt.Sprintf("states=%d edges=%d depth=%d wall=%.2fs states/s=%.0f digest=%x",
		s.States, s.Edges, s.Depth, s.Wall.Seconds(), float64(s.States)/s.Wall.Seconds(), s.Digest)
}

// Violation is a failed check with the shortest trace from the initial
// configuration to where it failed, one label per transition.
type Violation struct {
	Err   error
	Trace []string
}

// Error prints the failed check and the numbered trace.
func (v *Violation) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v\nshortest trace, %d steps:", v.Err, len(v.Trace))
	for i, s := range v.Trace {
		fmt.Fprintf(&b, "\n%4d. %s", i+1, s)
	}
	return b.String()
}

// Unwrap returns the failed check.
func (v *Violation) Unwrap() error { return v.Err }

// Graph is what a search reached: every configuration's breadth-first parent
// and every transition between two different configurations. It keeps the
// 128-bit FNV-1a hash of each key, not the configuration: two configurations
// whose keys are equal or whose hashes collide are one. The hash takes no
// seed, so every search of a system reaches the same configurations in the
// same order.
type Graph[C any, L fmt.Stringer] struct {
	sys      *System[C, L]
	digest   hash.Hash
	buf      []byte
	seen     map[[16]byte]int
	parent   []int
	via      []int
	depth    []int
	marks    []uint64
	first    []int
	to       []int
	kind     []Kind
	stats    Stats
	complete bool
}

// Explore searches sys breadth first from its initial configuration and
// returns the graph it reached with a nil error, or a *Violation for a failed
// State or Step check or a configuration Next cannot continue from, or an
// error wrapping ErrCeiling. After an error the graph covers what was reached
// so far; only its Stats are meaningful.
func Explore[C any, L fmt.Stringer](sys *System[C, L]) (*Graph[C, L], error) {
	g := &Graph[C, L]{sys: sys, digest: fnv.New128a(), seen: map[[16]byte]int{}}
	start := time.Now()
	defer func() {
		g.stats.States = len(g.parent)
		g.stats.Wall = time.Since(start)
		g.digest.Sum(g.stats.Digest[:0])
	}()
	queue := []C{sys.Initial}
	g.add(g.hash(sys.Initial), -1, 0, sys.Initial)
	if err := g.checkState(0, sys.Initial); err != nil {
		return g, err
	}
	for n := 0; n < len(g.parent); n++ {
		c := queue[0]
		var zero C
		queue[0] = zero
		queue = queue[1:]
		g.first = append(g.first, len(g.to))
		var count int
		var failed error
		err := sys.Next(c, func(t Transition[C, L]) {
			if failed != nil {
				return
			}
			i := count
			count++
			g.stats.Edges++
			if t.Kind >= kindLimit {
				failed = fmt.Errorf("transition %q has kind %d, want below %d", t.Label.String(), t.Kind, kindLimit)
				return
			}
			if sys.Step != nil {
				if err := sys.Step(c, t); err != nil {
					failed = g.violation(n, []int{i}, err)
					return
				}
			}
			k := g.hash(t.To)
			id, ok := g.seen[k]
			if !ok {
				if len(g.parent) >= sys.Ceiling {
					failed = fmt.Errorf("%w: more than %d states, at depth %d", ErrCeiling, sys.Ceiling, g.depth[n]+1)
					return
				}
				id = g.add(k, n, i, t.To)
				queue = append(queue, t.To)
				if err := g.checkState(id, t.To); err != nil {
					failed = err
					return
				}
			}
			if id != n {
				g.to = append(g.to, id)
				g.kind = append(g.kind, t.Kind)
			}
		})
		if failed != nil {
			return g, failed
		}
		if err != nil {
			return g, g.violation(n, nil, fmt.Errorf("no defined transitions: %w", err))
		}
	}
	g.first = append(g.first, len(g.to))
	g.complete = true
	return g, nil
}

// Stats returns the measurements of the search.
func (g *Graph[C, L]) Stats() Stats { return g.stats }

func (g *Graph[C, L]) hash(c C) [16]byte {
	g.buf = g.sys.Key(c, g.buf[:0])
	return fnv128a(g.buf)
}

// fnv128a returns the 128-bit FNV-1a hash of b, the sum hash/fnv's New128a
// gives. It keeps the state in local variables and reads b eight bytes at a
// time, which the race detector checks once each.
func fnv128a(b []byte) [16]byte {
	hi, lo := uint64(0x6c62272e07bb0142), uint64(0x62b821756295c58d)
	for ; len(b) >= 8; b = b[8:] {
		for _, c := range [8]byte(b) {
			hi, lo = fnvStep(hi, lo, c)
		}
	}
	for _, c := range b {
		hi, lo = fnvStep(hi, lo, c)
	}
	var k [16]byte
	binary.BigEndian.PutUint64(k[:8], hi)
	binary.BigEndian.PutUint64(k[8:], lo)
	return k
}

// fnvStep takes c into the state hi, lo of a 128-bit FNV-1a hash.
func fnvStep(hi, lo uint64, c byte) (uint64, uint64) {
	lo ^= uint64(c)
	h, l := bits.Mul64(0x13b, lo)
	return h + lo<<24 + 0x13b*hi, l
}

func (g *Graph[C, L]) add(k [16]byte, parent, via int, c C) int {
	id := len(g.parent)
	g.seen[k] = id
	g.digest.Write(k[:])
	g.parent = append(g.parent, parent)
	g.via = append(g.via, via)
	depth := 0
	if parent >= 0 {
		depth = g.depth[parent] + 1
	}
	g.depth = append(g.depth, depth)
	g.stats.Depth = max(g.stats.Depth, depth)
	var m uint64
	if g.sys.Marks != nil {
		m = g.sys.Marks(c)
	}
	g.marks = append(g.marks, m)
	return id
}

func (g *Graph[C, L]) checkState(id int, c C) error {
	if g.sys.State == nil {
		return nil
	}
	if err := g.sys.State(c); err != nil {
		return g.violation(id, nil, err)
	}
	return nil
}

// path returns the transition indexes that lead from the initial
// configuration to node n along the breadth-first tree, a shortest path.
func (g *Graph[C, L]) path(n int) []int {
	var p []int
	for ; g.parent[n] >= 0; n = g.parent[n] {
		p = append(p, g.via[n])
	}
	slices.Reverse(p)
	return p
}

// transitionAt returns the i-th transition out of c.
func (g *Graph[C, L]) transitionAt(c C, i int) (Transition[C, L], error) {
	var got Transition[C, L]
	j, found := 0, false
	err := g.sys.Next(c, func(t Transition[C, L]) {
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

// replay follows the transition indexes from the initial configuration and
// returns the label of each step and the configuration reached.
func (g *Graph[C, L]) replay(path []int) ([]string, C, error) {
	c := g.sys.Initial
	trace := make([]string, 0, len(path))
	for _, i := range path {
		t, err := g.transitionAt(c, i)
		if err != nil {
			return trace, c, fmt.Errorf("replaying the trace: %w", err)
		}
		trace = append(trace, t.Label.String())
		c = t.To
	}
	return trace, c, nil
}

// violation wraps err with the shortest trace to node n followed by the
// transitions extra out of it.
func (g *Graph[C, L]) violation(n int, extra []int, err error) error {
	trace, _, rerr := g.replay(append(g.path(n), extra...))
	if rerr != nil {
		return errors.Join(err, rerr)
	}
	return &Violation{Err: err, Trace: trace}
}

func (g *Graph[C, L]) edges(n int) (to []int, kind []Kind) {
	return g.to[g.first[n]:g.first[n+1]], g.kind[g.first[n]:g.first[n+1]]
}

func (g *Graph[C, L]) requireComplete(what string) error {
	if !g.complete {
		return fmt.Errorf("%s: the search did not finish", what)
	}
	return nil
}

// components numbers the strongly connected components of the graph of the
// transitions whose kinds are in ks, by Tarjan's algorithm with an explicit
// call stack: a node is the root of a component when no node reachable from
// it is lower on the stack, and the component is the nodes above it. Linear
// in nodes and transitions.
func (g *Graph[C, L]) components(ks Kinds) (comp, size []int) {
	n := len(g.parent)
	index, low := make([]int, n), make([]int, n)
	comp = make([]int, n)
	onStack := make([]bool, n)
	var stack []int
	type frame struct{ v, e int }
	var calls []frame
	next := 1
	visit := func(v int) {
		index[v], low[v] = next, next
		next++
		stack = append(stack, v)
		onStack[v] = true
		calls = append(calls, frame{v, g.first[v]})
	}
	for s := range n {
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
				if !ks.Has(g.kind[e]) {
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
			id := len(size)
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

// Cycle returns a *Violation when the transitions whose kinds are in ks form
// a cycle through two or more configurations; self-loops do not count. The
// trace leads to the shallowest configuration on such a cycle and then once
// around the shortest cycle through it. what names the check in the error.
// It returns an error without a trace when the search did not finish.
func (g *Graph[C, L]) Cycle(ks Kinds, what string) error {
	if err := g.requireComplete(what); err != nil {
		return err
	}
	comp, size := g.components(ks)
	start := slices.IndexFunc(comp, func(c int) bool { return size[c] > 1 })
	if start < 0 {
		return nil
	}
	prev := map[int]int{start: -1}
	queue := []int{start}
	last := -1
	for len(queue) > 0 && last < 0 {
		v := queue[0]
		queue = queue[1:]
		to, kind := g.edges(v)
		for i, w := range to {
			if !ks.Has(kind[i]) || comp[w] != comp[start] {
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
	loop := []int{start}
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
		trace = append(trace, t.Label.String())
		c = t.To
	}
	return &Violation{Err: err, Trace: trace}
}

// edgeTo returns the first transition out of c whose kind is in ks and that
// leads to node w.
func (g *Graph[C, L]) edgeTo(c C, w int, ks Kinds) (Transition[C, L], error) {
	var got Transition[C, L]
	found := false
	err := g.sys.Next(c, func(t Transition[C, L]) {
		if found || !ks.Has(t.Kind) {
			return
		}
		if id, ok := g.seen[g.hash(t.To)]; ok && id == w {
			got, found = t, true
		}
	})
	if err == nil && !found {
		err = fmt.Errorf("no transition to configuration %d", w)
	}
	return got, err
}

// CannotReach returns a *Violation when a configuration marked with bit from
// (every configuration when from is negative) has no path of transitions
// whose kinds are in ks to a configuration marked with bit goal; the trace
// leads to the shallowest such configuration. what names the check in the
// error. It returns an error without a trace when a bit is 64 or more, or
// the search did not finish. The check walks the reversed transitions
// breadth first from every goal configuration, linear in nodes and
// transitions.
func (g *Graph[C, L]) CannotReach(from, goal int, ks Kinds, what string) error {
	if err := g.requireComplete(what); err != nil {
		return err
	}
	if from >= kindLimit || goal < 0 || goal >= kindLimit {
		return fmt.Errorf("%s: mark bits %d and %d, want below %d", what, from, goal, kindLimit)
	}
	n := len(g.parent)
	rfirst := make([]int, n+1)
	for v := range n {
		to, kind := g.edges(v)
		for i, w := range to {
			if ks.Has(kind[i]) {
				rfirst[w+1]++
			}
		}
	}
	for v := range n {
		rfirst[v+1] += rfirst[v]
	}
	rsrc := make([]int, rfirst[n])
	fill := slices.Clone(rfirst[:n])
	for v := range n {
		to, kind := g.edges(v)
		for i, w := range to {
			if ks.Has(kind[i]) {
				rsrc[fill[w]] = v
				fill[w]++
			}
		}
	}
	reached := make([]bool, n)
	var queue []int
	for v := range n {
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
	for v := range n {
		if !reached[v] && (from < 0 || g.marks[v]&(1<<from) != 0) {
			return g.violation(v, nil, fmt.Errorf("%s: configuration %d cannot reach the goal", what, v))
		}
	}
	return nil
}
