package cycle

import (
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// step is what a node stands for: a step of a unit or work item, or the join
// node of a unit or an awaited task. A unit's four nodes are consecutive in
// this order.
type step uint8

const (
	stepPlan step = iota
	stepStart
	stepBoard
	stepJoin
)

// noOrigin is the origin of an edge that the graph holds without the addition.
const noOrigin = -1

type node struct {
	item ids.ItemID
	step step
}

// edge says that the step at from cannot happen before the step at to. origin
// is noOrigin, or i for an edge that Addition.Constraints[i] brings, or
// len(Addition.Constraints)+j for one that Addition.Items[j] brings: its own
// structure, or a join node's edge to one of its nodes.
type edge struct {
	from, to int
	origin   int
}

// graph holds nodes and edges in a deterministic order: items that take part
// sorted by identifier and then the new items in input order, structural edges
// item by item, then constraint edges in book order and then in input order,
// with a task's join node and its edges where a constraint first names it.
// out lists the indices of the edges leaving each node, in edge order.
type graph struct {
	nodes []node
	edges []edge
	out   [][]int
}

func (g *graph) addNode(n node) int {
	g.nodes = append(g.nodes, n)
	g.out = append(g.out, nil)
	return len(g.nodes) - 1
}

func (g *graph) addEdge(from, to, origin int) {
	g.out[from] = append(g.out[from], len(g.edges))
	g.edges = append(g.edges, edge{from: from, to: to, origin: origin})
}

// member is an item that takes part. first is the index of its first node, or
// -1 when its kind has no node.
type member struct {
	id     ids.ItemID
	rec    ledger.ItemRecord
	origin int
	first  int
}

func (m *member) node(s step) int {
	if m.rec.Kind == ledger.ItemWorkItem {
		return m.first
	}
	return m.first + int(s)
}

type builder struct {
	book      *model.Book
	add       Addition
	g         *graph
	members   map[ids.ItemID]*member
	order     []*member
	units     map[ids.ItemID][]*member
	taskJoins map[ids.ItemID]int
}

// build returns the step graph of one call over the open items of b and the
// new items of add. An added constraint that names an item neither b nor add
// holds is an error wrapping ledger.ErrNotFound. A repeated new identifier, an
// added constraint whose form the ledger does not allow, or such a stored one
// between items that take part, is one wrapping ledger.ErrForm. open is called
// once for each item of b, in identifier order.
func build(b *model.Book, open func(ids.ItemID) bool, add Addition) (*graph, error) {
	if b == nil {
		b = &model.Book{}
	}
	bl := &builder{
		book:      b,
		add:       add,
		g:         &graph{},
		members:   map[ids.ItemID]*member{},
		units:     map[ids.ItemID][]*member{},
		taskJoins: map[ids.ItemID]int{},
	}
	if err := bl.collect(open); err != nil {
		return nil, err
	}
	bl.structure()
	if err := bl.constraints(); err != nil {
		return nil, err
	}
	return bl.g, nil
}

func (bl *builder) collect(open func(ids.ItemID) bool) error {
	for _, id := range slices.Sorted(maps.Keys(bl.book.Items)) {
		if open(id) {
			bl.enlist(id, bl.book.Items[id], noOrigin)
		}
	}
	for j, rec := range bl.add.Items {
		if _, ok := bl.book.Items[rec.ID]; ok {
			return fmt.Errorf("cycle: new item %s is already on the ledger: %w", rec.ID, ledger.ErrForm)
		}
		if _, ok := bl.members[rec.ID]; ok {
			return fmt.Errorf("cycle: new item %s is given twice: %w", rec.ID, ledger.ErrForm)
		}
		bl.enlist(rec.ID, rec, len(bl.add.Constraints)+j)
	}
	for _, m := range bl.order {
		if p := bl.parent(m); p != nil && m.rec.Kind == ledger.ItemUnit {
			bl.units[p.id] = append(bl.units[p.id], m)
		}
	}
	return nil
}

func (bl *builder) enlist(id ids.ItemID, rec ledger.ItemRecord, origin int) {
	m := &member{id: id, rec: rec, origin: origin, first: -1}
	bl.members[id] = m
	bl.order = append(bl.order, m)
}

// parent returns the parent of m when it takes part and has the kind m's kind
// requires: a task for a unit, a unit for a work item.
func (bl *builder) parent(m *member) *member {
	var want ledger.ItemKind
	switch m.rec.Kind {
	case ledger.ItemUnit:
		want = ledger.ItemTask
	case ledger.ItemWorkItem:
		want = ledger.ItemUnit
	default:
		return nil
	}
	if p := bl.members[m.rec.Parent]; p != nil && p.rec.Kind == want {
		return p
	}
	return nil
}

func (bl *builder) structure() {
	g := bl.g
	for _, m := range bl.order {
		switch m.rec.Kind {
		case ledger.ItemUnit:
			m.first = g.addNode(node{item: m.id, step: stepPlan})
			g.addNode(node{item: m.id, step: stepStart})
			g.addNode(node{item: m.id, step: stepBoard})
			g.addNode(node{item: m.id, step: stepJoin})
		case ledger.ItemWorkItem:
			m.first = g.addNode(node{item: m.id, step: stepStart})
		}
	}
	for _, m := range bl.order {
		switch m.rec.Kind {
		case ledger.ItemUnit:
			g.addEdge(m.node(stepStart), m.node(stepPlan), m.origin)
			g.addEdge(m.node(stepBoard), m.node(stepJoin), m.origin)
			g.addEdge(m.node(stepJoin), m.node(stepStart), m.origin)
		case ledger.ItemWorkItem:
			if p := bl.parent(m); p != nil {
				g.addEdge(m.node(stepStart), p.node(stepStart), m.origin)
				g.addEdge(p.node(stepJoin), m.node(stepStart), m.origin)
			}
		}
	}
}

func (bl *builder) constraints() error {
	removed := make(map[ledger.ConstraintKey]bool, len(bl.add.Removed))
	for _, k := range bl.add.Removed {
		removed[k] = true
	}
	live := map[ledger.ConstraintKey]bool{}
	for _, c := range bl.book.Constraints {
		k := c.Key
		if c.Removed != nil || removed[k] || live[k] {
			continue
		}
		live[k] = true
		w, on := bl.members[k.Waiting], bl.members[k.Counterpart]
		if w == nil || on == nil {
			continue
		}
		if !allowed(k, w.rec.Kind, on.rec.Kind) {
			return fmt.Errorf("cycle: stored %s is not an allowed form: %w", describe(k), ledger.ErrForm)
		}
		bl.link(k, w, on, noOrigin)
	}
	for i, k := range bl.add.Constraints {
		if live[k] {
			continue
		}
		live[k] = true
		wk, err := bl.kind(k, k.Waiting)
		if err != nil {
			return err
		}
		onk, err := bl.kind(k, k.Counterpart)
		if err != nil {
			return err
		}
		if !allowed(k, wk, onk) {
			return fmt.Errorf("cycle: added %s is not an allowed form: %w", describe(k), ledger.ErrForm)
		}
		w, on := bl.members[k.Waiting], bl.members[k.Counterpart]
		if w != nil && on != nil {
			bl.link(k, w, on, i)
		}
	}
	return nil
}

// kind returns the kind of item id, named by the added constraint k.
func (bl *builder) kind(k ledger.ConstraintKey, id ids.ItemID) (ledger.ItemKind, error) {
	if m := bl.members[id]; m != nil {
		return m.rec.Kind, nil
	}
	if rec, ok := bl.book.Items[id]; ok {
		return rec.Kind, nil
	}
	return "", fmt.Errorf("cycle: added %s names unknown item %s: %w", describe(k), id, ledger.ErrNotFound)
}

// allowed reports whether k has a form the ledger allows between a waiting
// item of kind w and a counterpart of kind on: a dependency with steps both
// kinds admit, or a wait between two units without steps.
func allowed(k ledger.ConstraintKey, w, on ledger.ItemKind) bool {
	switch k.Kind {
	case ledger.ConstraintDependency:
		return ledger.ValidBlocks(w, k.Blocks) && ledger.ValidUntil(on, k.Until)
	case ledger.ConstraintWait:
		return w == ledger.ItemUnit && on == ledger.ItemUnit && k.Until == "" && k.Blocks == ""
	default:
		return false
	}
}

func describe(k ledger.ConstraintKey) string {
	return fmt.Sprintf("%q constraint of %s on %s (until %q, blocks %q)", k.Kind, k.Waiting, k.Counterpart, k.Until, k.Blocks)
}

// link adds the edge of constraint k, whose form allowed accepts, from the
// step it holds back on w to the node its row names on on.
func (bl *builder) link(k ledger.ConstraintKey, w, on *member, origin int) {
	from := w.node(stepStart)
	if k.Kind == ledger.ConstraintDependency {
		switch k.Blocks {
		case ledger.BlocksPlan:
			from = w.node(stepPlan)
		case ledger.BlocksBoard:
			from = w.node(stepBoard)
		}
	}
	bl.g.addEdge(from, bl.target(k, on), origin)
}

func (bl *builder) target(k ledger.ConstraintKey, on *member) int {
	if k.Kind == ledger.ConstraintWait {
		return on.node(stepBoard)
	}
	switch on.rec.Kind {
	case ledger.ItemTask:
		return bl.taskJoin(on)
	case ledger.ItemWorkItem:
		return on.node(stepStart)
	}
	switch k.Until {
	case ledger.UntilStarted:
		return on.node(stepStart)
	case ledger.UntilBoarded, ledger.UntilLanded:
		return on.node(stepBoard)
	default:
		return on.node(stepJoin)
	}
}

// taskJoin returns the join node of task t, adding it with its edges to the
// boarding of each unit of t that takes part when no constraint named it yet.
func (bl *builder) taskJoin(t *member) int {
	if n, ok := bl.taskJoins[t.id]; ok {
		return n
	}
	n := bl.g.addNode(node{item: t.id, step: stepJoin})
	bl.taskJoins[t.id] = n
	for _, u := range bl.units[t.id] {
		bl.g.addEdge(n, u.node(stepBoard), u.origin)
	}
	return n
}
