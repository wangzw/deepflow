package cycle

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Check reports whether add closes a cycle in the graph of steps of
// design-ledger "检查成环". The items of b for which open is true take part,
// with the new items of add; a nil open treats every item of b as open.
// Removed constraints of b and those in add.Removed take no part. Check
// returns nil when no cycle passes through an edge add brings, and otherwise
// an unwrapped *ledger.CycleError with the items of one such cycle in cycle
// order, each once, starting where the first edge on a cycle starts: edges of
// added constraints in input order, then of new items in input order. An added
// constraint naming an item neither b nor add holds is an error wrapping
// ledger.ErrNotFound; a new item b holds or add repeats, or a constraint of a
// form the ledger does not allow, is one wrapping ledger.ErrForm; neither is
// recoverable. The result does not depend on map iteration order.
func Check(b *model.Book, open func(ids.ItemID) bool, add Addition) error {
	items, err := find(b, open, add)
	if err != nil || items == nil {
		return err
	}
	return &ledger.CycleError{Items: items}
}

// find returns the items Check reports for add, or nil when add closes no
// cycle, and the malformed-input errors Check returns.
func find(b *model.Book, open func(ids.ItemID) bool, add Addition) ([]ids.ItemID, error) {
	if open == nil {
		open = func(ids.ItemID) bool { return true }
	}
	g, err := build(b, open, add)
	if err != nil {
		return nil, err
	}
	comp := components(g)
	e := firstNewOnCycle(g, comp)
	if e < 0 {
		return nil, nil
	}
	tail, head := g.edges[e].from, g.edges[e].to
	around := append([]int{tail}, pathWithin(g, comp, head, tail)...)
	return cycleItems(g, around[:len(around)-1]), nil
}

// components returns the strongly connected component of each node of g. It
// is Tarjan's algorithm with an explicit stack of frames instead of recursion,
// so a long chain of steps cannot exhaust the goroutine stack; each node and
// edge is visited once.
func components(g *graph) []int {
	n := len(g.nodes)
	index := make([]int, n)
	low := make([]int, n)
	onStack := make([]bool, n)
	comp := make([]int, n)
	var stack []int
	type frame struct{ v, next int }
	var frames []frame
	visited, count := 0, 0
	enter := func(v int) {
		visited++
		index[v], low[v] = visited, visited
		stack = append(stack, v)
		onStack[v] = true
		frames = append(frames, frame{v: v})
	}
	for root := range n {
		if index[root] != 0 {
			continue
		}
		enter(root)
		for len(frames) > 0 {
			f := &frames[len(frames)-1]
			v := f.v
			if f.next < len(g.out[v]) {
				w := g.edges[g.out[v][f.next]].to
				f.next++
				if index[w] == 0 {
					enter(w)
				} else if onStack[w] {
					low[v] = min(low[v], index[w])
				}
				continue
			}
			if low[v] == index[v] {
				for {
					w := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					onStack[w] = false
					comp[w] = count
					if w == v {
						break
					}
				}
				count++
			}
			frames = frames[:len(frames)-1]
			if len(frames) > 0 {
				u := frames[len(frames)-1].v
				low[u] = min(low[u], low[v])
			}
		}
	}
	return comp
}

// firstNewOnCycle returns the index of the new edge whose two ends share a
// component, taking the least origin and then the least index, or -1 when
// there is none.
func firstNewOnCycle(g *graph, comp []int) int {
	first := -1
	for i, e := range g.edges {
		if e.origin == noOrigin || comp[e.from] != comp[e.to] {
			continue
		}
		if first < 0 || e.origin < g.edges[first].origin {
			first = i
		}
	}
	return first
}

// pathWithin returns a shortest path from node from to node to, both ends
// included, that stays in their common component, found breadth first with
// each node's edges in graph order.
func pathWithin(g *graph, comp []int, from, to int) []int {
	if from == to {
		return []int{from}
	}
	prev := map[int]int{from: from}
	queue := []int{from}
	for len(queue) > 0 {
		v := queue[0]
		queue = queue[1:]
		for _, ei := range g.out[v] {
			w := g.edges[ei].to
			if _, seen := prev[w]; seen || comp[w] != comp[from] {
				continue
			}
			prev[w] = v
			if w == to {
				path := []int{to}
				for x := to; x != from; {
					x = prev[x]
					path = append(path, x)
				}
				slices.Reverse(path)
				return path
			}
			queue = append(queue, w)
		}
	}
	return nil
}

// cycleItems returns the items of the nodes on a cycle in their order, each
// once, leaving out join nodes.
func cycleItems(g *graph, nodes []int) []ids.ItemID {
	seen := map[ids.ItemID]bool{}
	var items []ids.ItemID
	for _, n := range nodes {
		nd := g.nodes[n]
		if nd.step == stepJoin || seen[nd.item] {
			continue
		}
		seen[nd.item] = true
		items = append(items, nd.item)
	}
	return items
}
