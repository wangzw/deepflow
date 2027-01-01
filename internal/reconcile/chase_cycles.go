package reconcile

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// findCycles returns one wait-cycle anomaly for each cycle of g that has an
// item on it and no item for which exempt is true, sorted by key. now is the
// anomaly's Since. A nil exempt exempts nothing. An error matches
// ErrInvalidCauseKey, and no anomaly is returned with it.
func findCycles(g *waitGraph, now time.Time, exempt func(Object) bool) ([]Anomaly, error) {
	var out []Anomaly
	for _, comp := range g.cycles() {
		a, ok, err := g.cycleAnomaly(comp, now, exempt)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b Anomaly) int { return cmp.Compare(a.Key, b.Key) })
	// Two components with the same items give the same anomaly.
	return slices.CompactFunc(out, func(a, b Anomaly) bool { return a.Key == b.Key }), nil
}

// cycles returns the strongly connected components of g that are cycles:
// two or more nodes, or one node with an edge to itself.
func (g *waitGraph) cycles() [][]int {
	var out [][]int
	for _, comp := range g.components() {
		v := comp[0]
		if len(comp) > 1 || slices.ContainsFunc(g.nodes[v].edges, func(e waitEdge) bool { return e.to == v }) {
			out = append(out, comp)
		}
	}
	return out
}

// components returns the strongly connected components of g by Tarjan's
// algorithm, with an explicit stack instead of recursion.
func (g *waitGraph) components() [][]int {
	type frame struct{ v, next int }
	n := len(g.nodes)
	index, low := make([]int, n), make([]int, n)
	onStack := make([]bool, n)
	var stack []int
	var comps [][]int
	counter := 0
	visit := func(v int) frame {
		counter++
		index[v], low[v] = counter, counter
		stack = append(stack, v)
		onStack[v] = true
		return frame{v: v}
	}
	for root := range g.nodes {
		if index[root] != 0 {
			continue
		}
		calls := []frame{visit(root)}
		for len(calls) > 0 {
			top := &calls[len(calls)-1]
			if edges := g.nodes[top.v].edges; top.next < len(edges) {
				w := edges[top.next].to
				top.next++
				switch {
				case index[w] == 0:
					calls = append(calls, visit(w))
				case onStack[w]:
					low[top.v] = min(low[top.v], index[w])
				}
				continue
			}
			v := top.v
			calls = calls[:len(calls)-1]
			if low[v] == index[v] {
				i := len(stack) - 1
				for stack[i] != v {
					i--
				}
				comp := slices.Clone(stack[i:])
				for _, w := range comp {
					onStack[w] = false
				}
				stack = stack[:i]
				comps = append(comps, comp)
			}
			if len(calls) > 0 {
				u := calls[len(calls)-1].v
				low[u] = min(low[u], low[v])
			}
		}
	}
	return comps
}

// cycleAnomaly gives the anomaly of one cycle, false when the cycle has no
// item or an exempt one. A unit's second node counts as the unit.
func (g *waitGraph) cycleAnomaly(comp []int, now time.Time, exempt func(Object) bool) (Anomaly, bool, error) {
	var affected []Affected
	for _, i := range comp {
		if n := g.nodes[i]; n.object.Kind == ObjectItem {
			affected = append(affected, Affected{Object: n.object, Waiting: n.waits})
		}
	}
	slices.SortFunc(affected, func(a, b Affected) int { return cmp.Compare(a.Object.ID, b.Object.ID) })
	affected = slices.CompactFunc(affected, func(a, b Affected) bool { return a.Object.ID == b.Object.ID })
	if len(affected) == 0 {
		return Anomaly{}, false, nil
	}
	items := make([]ids.ItemID, len(affected))
	for i := range affected {
		a := &affected[i]
		if exempt != nil && exempt(a.Object) {
			return Anomaly{}, false, nil
		}
		items[i] = ids.ItemID(a.Object.ID)
		a.Waiting = slices.Clone(a.Waiting)
		a.Since = earliestSince(a.Waiting)
	}
	key, err := WaitCycleKey(items)
	if err != nil {
		return Anomaly{}, false, fmt.Errorf("wait cycle: %w", err)
	}
	return Anomaly{Key: key, Source: SourceReconcile, Affected: affected, Since: now}, true, nil
}

// earliestSince returns the earliest Since of waits that is not zero, zero
// when all are.
func earliestSince(waits []WaitFact) time.Time {
	var t time.Time
	for _, f := range waits {
		if compareSince(f.Since, t) < 0 {
			t = f.Since
		}
	}
	return t
}
