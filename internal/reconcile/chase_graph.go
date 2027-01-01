package reconcile

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
)

type objectKey struct {
	kind ObjectKind
	id   string
}

func keyOf(o Object) objectKey { return objectKey{kind: o.Kind, id: o.ID} }

type waitNodeKey struct {
	objectKey
	second bool
}

type waitEdge struct {
	fact WaitFact
	to   int
}

type waitNode struct {
	object Object
	second bool
	// waits are all of the object's direct waits, sorted; a unit's second
	// node shares them with the unit's node.
	waits   []WaitFact
	edges   []waitEdge
	ends    []WaitFact
	missing []WaitFact
}

// waitGraph is what the chase walks and searches for cycles. It has a node
// for every object of the Snapshot and every object a wait leads to; units
// are the nodes of the units that wait for something, sorted by id.
type waitGraph struct {
	nodes []waitNode
	index map[waitNodeKey]int
	units []int
}

type resolvedObject struct {
	object  Object
	waits   []WaitFact
	present bool
}

type waitGraphBuilder struct {
	direct   func(Object) []WaitFact
	known    map[objectKey]Object
	resolved map[objectKey]resolvedObject
	g        *waitGraph
	errs     []error
}

// buildWaitGraph builds the graph from every item, session, train entry and
// merge segment that s has a fact of, calling direct once for each of them
// and for each object a wait leads to. An edge target is missing when s has
// no fact of it and direct gives it no wait. The error joins one error per
// wait fact whose target kind is not valid, each matching ErrInvalidCauseKey;
// the graph is then nil.
func buildWaitGraph(s Snapshot, direct func(Object) []WaitFact) (*waitGraph, error) {
	b := &waitGraphBuilder{
		direct:   direct,
		known:    knownObjects(s),
		resolved: map[objectKey]resolvedObject{},
		g:        &waitGraph{index: map[waitNodeKey]int{}},
	}
	units := map[objectKey]bool{}
	for _, it := range s.Flow.Items {
		if it.Kind == ItemUnit {
			units[keyOf(it.Object)] = true
		}
	}
	for _, o := range slices.SortedFunc(maps.Values(b.known), compareObjects) {
		r := b.resolve(o)
		i := b.add(waitNodeKey{objectKey: keyOf(o)}, r)
		if units[keyOf(o)] && len(r.waits) > 0 {
			b.g.units = append(b.g.units, i)
		}
	}
	for i := 0; i < len(b.g.nodes); i++ {
		b.expand(i)
	}
	if err := errors.Join(b.errs...); err != nil {
		return nil, err
	}
	return b.g, nil
}

func knownObjects(s Snapshot) map[objectKey]Object {
	known := map[objectKey]Object{}
	add := func(o Object) {
		if prev, ok := known[keyOf(o)]; !ok || o.Project < prev.Project {
			known[keyOf(o)] = o
		}
	}
	for _, f := range s.Flow.Items {
		add(f.Object)
	}
	for _, f := range s.Ledger.Open {
		add(f.Object)
	}
	for _, f := range s.Agent.Sessions {
		add(f.Object)
	}
	for _, f := range s.Train.Entries {
		add(f.Object)
	}
	for _, f := range s.Train.Segments {
		add(f.Object)
	}
	return known
}

func (b *waitGraphBuilder) resolve(ref Object) resolvedObject {
	k := keyOf(ref)
	if r, ok := b.resolved[k]; ok {
		return r
	}
	o, present := b.known[k]
	if !present {
		o = ref
	}
	given := slices.Clone(b.direct(o))
	slices.SortFunc(given, compareWaitFacts)
	var waits []WaitFact
	for _, f := range given {
		if !f.Target.Kind.Valid() {
			b.errs = append(b.errs, fmt.Errorf("wait of %s %q: %w", o.Kind, o.ID,
				invalidKey("wait target kind %d is unknown", int(f.Target.Kind))))
			continue
		}
		waits = append(waits, f)
	}
	r := resolvedObject{object: o, waits: waits, present: present || waits != nil}
	b.resolved[k] = r
	return r
}

func (b *waitGraphBuilder) add(k waitNodeKey, r resolvedObject) int {
	i := len(b.g.nodes)
	b.g.nodes = append(b.g.nodes, waitNode{object: r.object, second: k.second, waits: r.waits})
	b.g.index[k] = i
	return i
}

func (b *waitGraphBuilder) expand(i int) {
	second := b.g.nodes[i].second
	var edges []waitEdge
	var ends, missing []WaitFact
	for _, f := range b.g.nodes[i].waits {
		switch {
		case !f.Target.Kind.IsEdge():
			ends = append(ends, f)
		case second && f.Target.Kind == WaitOwnEntry:
		default:
			if to, ok := b.target(f); ok {
				edges = append(edges, waitEdge{fact: f, to: to})
			} else {
				missing = append(missing, f)
			}
		}
	}
	n := &b.g.nodes[i]
	n.edges, n.ends, n.missing = edges, ends, missing
}

func (b *waitGraphBuilder) target(f WaitFact) (int, bool) {
	// An owner-unit edge goes to a second node of the unit that has all of
	// the unit's waits except its own-entry edges, so a chain coming back
	// from the unit's own entry or segment does not lead to that entry again.
	k := waitNodeKey{objectKey: keyOf(f.Target.Object), second: f.Target.Kind == WaitOwnerUnit}
	if i, ok := b.g.index[k]; ok {
		return i, true
	}
	r := b.resolve(f.Target.Object)
	if !r.present {
		return 0, false
	}
	return b.add(k, r), true
}

func compareObjects(a, b Object) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID), cmp.Compare(a.Project, b.Project))
}

func compareWaitFacts(a, b WaitFact) int {
	return cmp.Or(
		cmp.Compare(a.Target.Kind, b.Target.Kind),
		compareObjects(a.Target.Object, b.Target.Object),
		cmp.Compare(a.Target.Pending, b.Target.Pending),
		a.Target.Until.Compare(b.Target.Until),
		a.Since.Compare(b.Since),
		cmp.Compare(a.Detail, b.Detail),
	)
}
