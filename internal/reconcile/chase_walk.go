package reconcile

import (
	"cmp"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DeadEndReason says why a walk from a waiting unit stopped without reaching
// an end. The zero value is DeadEndReasonUnknown, which nothing produces.
type DeadEndReason int

// The reasons of a dead end.
const (
	DeadEndReasonUnknown DeadEndReason = iota
	// DeadEndNoWaits is a node reached on the walk that has no wait it can
	// follow: an object with no wait fact, or a unit reached back from its
	// own train entry or merge segment whose only waits are own-entry ones.
	DeadEndNoWaits
	// DeadEndMissingTarget is an edge to an object that has no facts.
	DeadEndMissingTarget
	// DeadEndObjectCycle is a cycle with no item on it, entered by the walk,
	// from which no end can be reached.
	DeadEndObjectCycle
)

var deadEndReasonNames = [...]string{
	DeadEndReasonUnknown: "unknown",
	DeadEndNoWaits:       "no-waits",
	DeadEndMissingTarget: "missing-target",
	DeadEndObjectCycle:   "object-cycle",
}

// String returns the stable text of the reason.
func (r DeadEndReason) String() string { return enumName(deadEndReasonNames[:], int(r)) }

// Valid reports whether r is a reason other than the zero value.
func (r DeadEndReason) Valid() bool {
	return r > DeadEndReasonUnknown && int(r) < len(deadEndReasonNames)
}

// DeadEnd is a place where the walk from a waiting unit cannot tell what the
// unit waits for.
type DeadEnd struct {
	// Unit is the waiting unit the walk started from.
	Unit Object
	// Node is the object reached with no wait it can follow, the missing
	// target of an edge, or, for DeadEndObjectCycle, the object of the cycle
	// that is first by kind, then id.
	Node   Object
	Reason DeadEndReason
}

// walkToEnds walks from each waiting unit of g along every edge, visiting a
// node once per walk, and returns one WaitingUnit per unit in the order of
// g.units and the dead ends met, sorted by unit, then node.
func walkToEnds(g *waitGraph) ([]WaitingUnit, []DeadEnd) {
	stuck := g.stuckCycles()
	seen := make([]int, len(g.nodes))
	var units []WaitingUnit
	var dead []DeadEnd
	for i, start := range g.units {
		u, d := g.walk(start, i+1, seen, stuck)
		units = append(units, u)
		dead = append(dead, d...)
	}
	return units, dead
}

// stuckCycles gives each node on a cycle that has no item and reaches no end
// the node of that cycle to report, and every other node -1.
func (g *waitGraph) stuckCycles() []int {
	comps := g.components()
	compOf := make([]int, len(g.nodes))
	for c, comp := range comps {
		for _, v := range comp {
			compOf[v] = c
		}
	}
	// Tarjan's algorithm emits a component only after every component it
	// reaches, so one pass in emitted order settles which reach an end.
	reaches := make([]bool, len(comps))
	stuck := make([]int, len(g.nodes))
	for c, comp := range comps {
		cycle, items, first := len(comp) > 1, false, comp[0]
		for _, v := range comp {
			n := &g.nodes[v]
			reaches[c] = reaches[c] || len(n.ends) > 0
			for _, e := range n.edges {
				cycle = cycle || e.to == v
				reaches[c] = reaches[c] || reaches[compOf[e.to]]
			}
			items = items || n.object.Kind == ObjectItem
			if compareObjects(n.object, g.nodes[first].object) < 0 {
				first = v
			}
		}
		if !cycle || items || reaches[c] {
			first = -1
		}
		for _, v := range comp {
			stuck[v] = first
		}
	}
	return stuck
}

// walk walks from the node start, marking the nodes it visits in seen with
// stamp, so that walks do not clear seen between them.
func (g *waitGraph) walk(start, stamp int, seen, stuck []int) (WaitingUnit, []DeadEnd) {
	unit := g.nodes[start].object
	u := WaitingUnit{Unit: unit, Direct: slices.Clone(g.nodes[start].waits)}
	var dead []DeadEnd
	deadEnd := func(node Object, r DeadEndReason) {
		dead = append(dead, DeadEnd{Unit: unit, Node: node, Reason: r})
	}
	seen[start] = stamp
	todo := []int{start}
	for len(todo) > 0 {
		v := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		n := &g.nodes[v]
		if n.object.Kind == ObjectItem && n.object.ID != unit.ID {
			u.Via = append(u.Via, ids.ItemID(n.object.ID))
		}
		if len(n.edges)+len(n.ends)+len(n.missing) == 0 {
			deadEnd(n.object, DeadEndNoWaits)
		}
		if c := stuck[v]; c >= 0 {
			deadEnd(g.nodes[c].object, DeadEndObjectCycle)
		}
		for _, f := range n.missing {
			deadEnd(f.Target.Object, DeadEndMissingTarget)
		}
		for _, f := range n.ends {
			u.Ends = append(u.Ends, endOf(f))
		}
		for _, e := range n.edges {
			if seen[e.to] != stamp {
				seen[e.to] = stamp
				todo = append(todo, e.to)
			}
		}
	}
	slices.Sort(u.Via)
	u.Via = slices.Compact(u.Via)
	slices.SortFunc(u.Ends, compareEnds)
	u.Ends = slices.CompactFunc(u.Ends, func(a, b End) bool {
		return a.Kind == b.Kind && keyOf(a.Object) == keyOf(b.Object) &&
			a.Pending == b.Pending && a.Until.Equal(b.Until)
	})
	slices.SortFunc(dead, func(a, b DeadEnd) int {
		return cmp.Or(cmp.Compare(a.Node.Kind, b.Node.Kind), cmp.Compare(a.Node.ID, b.Node.ID),
			cmp.Compare(a.Reason, b.Reason), cmp.Compare(a.Node.Project, b.Node.Project))
	})
	return u, slices.CompactFunc(dead, func(a, b DeadEnd) bool { return keyOf(a.Node) == keyOf(b.Node) })
}

func endOf(f WaitFact) End {
	k := f.Target.Kind.End()
	return End{
		Class:   k.Class(),
		Kind:    k,
		Object:  f.Target.Object,
		Pending: f.Target.Pending,
		Until:   f.Target.Until,
		Since:   f.Since,
	}
}

// compareEnds orders ends so that the ends that count as one are adjacent,
// the one with the earliest Since that is not zero first.
func compareEnds(a, b End) int {
	return cmp.Or(
		cmp.Compare(a.Kind, b.Kind),
		cmp.Compare(a.Object.Kind, b.Object.Kind),
		cmp.Compare(a.Object.ID, b.Object.ID),
		cmp.Compare(a.Pending, b.Pending),
		a.Until.Compare(b.Until),
		compareSince(a.Since, b.Since),
		cmp.Compare(a.Object.Project, b.Object.Project),
	)
}

// compareSince orders times with the zero time, an unknown start, after all
// others.
func compareSince(a, b time.Time) int {
	if a.IsZero() != b.IsZero() {
		if a.IsZero() {
			return 1
		}
		return -1
	}
	return a.Compare(b)
}
