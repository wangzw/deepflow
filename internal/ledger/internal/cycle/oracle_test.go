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

// Steps of an item, numbered so that a node is item*3 + step.
const (
	stepPlan = iota
	stepStart
	stepBoard
	stepCount
)

// oracleEdge says that the step from cannot happen before the step to. fresh
// is set when the call brings the edge: it comes from an added constraint, or
// one of its two steps belongs to a new item.
type oracleEdge struct {
	from, to int
	fresh    bool
}

// oracle is the graph of design-ledger "检查成环" with every row of the table
// expanded literally, written from the table and not from the package. Nodes
// are integers; seen is the visit stamp of the depth-first searches.
type oracle struct {
	ids   []ids.ItemID
	edges []oracleEdge
	out   [][]int
	seen  []int
	stamp int
}

// buildOracle expands the table over the open items of the book and the new
// items. ended marks the book's items that take no part.
func buildOracle(book *model.Book, ended map[ids.ItemID]bool, add cycle.Addition) *oracle {
	o := &oracle{}
	for id := range book.Items {
		if !ended[id] {
			o.ids = append(o.ids, id)
		}
	}
	for _, rec := range add.Items {
		o.ids = append(o.ids, rec.ID)
	}
	slices.Sort(o.ids)
	type shape struct {
		kind   ledger.ItemKind
		parent ids.ItemID
		fresh  bool
	}
	index := make(map[ids.ItemID]int, len(o.ids))
	recs := make([]shape, len(o.ids))
	for n, id := range o.ids {
		index[id] = n
		rec := book.Items[id]
		recs[n] = shape{kind: rec.Kind, parent: rec.Parent}
	}
	for _, rec := range add.Items {
		recs[index[rec.ID]] = shape{kind: rec.Kind, parent: rec.Parent, fresh: true}
	}
	units := make([][]int, len(o.ids))
	workItems := make([][]int, len(o.ids))
	for n, rec := range recs {
		p, ok := index[rec.parent]
		switch {
		case !ok:
		case rec.kind == ledger.ItemUnit:
			units[p] = append(units[p], n)
		case rec.kind == ledger.ItemWorkItem:
			workItems[p] = append(workItems[p], n)
		}
	}
	o.out = make([][]int, len(o.ids)*stepCount)
	o.seen = make([]int, len(o.out))

	put := func(from, to int, byCall bool) {
		f := byCall || recs[from/stepCount].fresh || recs[to/stepCount].fresh
		o.edges = append(o.edges, oracleEdge{from: from, to: to, fresh: f})
		o.out[from] = append(o.out[from], to)
	}

	for n, rec := range recs {
		switch rec.kind {
		case ledger.ItemUnit:
			put(n*stepCount+stepStart, n*stepCount+stepPlan, false)
			put(n*stepCount+stepBoard, n*stepCount+stepStart, false)
			for _, w := range workItems[n] {
				put(n*stepCount+stepBoard, w*stepCount+stepStart, false)
			}
		case ledger.ItemWorkItem:
			if p, ok := index[rec.parent]; ok && recs[p].kind == ledger.ItemUnit {
				put(n*stepCount+stepStart, p*stepCount+stepStart, false)
			}
		}
	}

	expand := func(k ledger.ConstraintKey, byCall bool) {
		wi, okw := index[k.Waiting]
		oi, oko := index[k.Counterpart]
		if !okw || !oko {
			return
		}
		w, on := recs[wi], recs[oi]
		from := wi*stepCount + stepStart
		var to []int
		switch k.Kind {
		case ledger.ConstraintWait:
			to = []int{oi*stepCount + stepBoard}
		default:
			if w.kind == ledger.ItemUnit {
				switch k.Blocks {
				case ledger.BlocksPlan:
					from = wi*stepCount + stepPlan
				case ledger.BlocksBoard:
					from = wi*stepCount + stepBoard
				}
			}
			switch on.kind {
			case ledger.ItemTask:
				for _, u := range units[oi] {
					to = append(to, u*stepCount+stepBoard)
				}
			case ledger.ItemWorkItem:
				to = []int{oi*stepCount + stepStart}
			case ledger.ItemUnit:
				switch k.Until {
				case ledger.UntilBoarded, ledger.UntilLanded:
					to = []int{oi*stepCount + stepBoard}
				case ledger.UntilStarted:
					to = []int{oi*stepCount + stepStart}
				default:
					to = []int{oi*stepCount + stepStart}
					for _, x := range workItems[oi] {
						to = append(to, x*stepCount+stepStart)
					}
				}
			}
		}
		for _, t := range to {
			put(from, t, byCall)
		}
	}

	removed := map[ledger.ConstraintKey]bool{}
	for _, k := range add.Removed {
		removed[k] = true
	}
	live := map[ledger.ConstraintKey]bool{}
	for _, c := range book.Constraints {
		if c.Removed == nil && !removed[c.Key] && !live[c.Key] {
			live[c.Key] = true
			expand(c.Key, false)
		}
	}
	for _, k := range add.Constraints {
		if !live[k] {
			live[k] = true
			expand(k, true)
		}
	}
	return o
}

func mapKeys[K comparable, V any](m map[K]V) func(yield func(K) bool) {
	return func(yield func(K) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// reaches reports whether to can be reached from from by a path of any length,
// the empty path included, by depth-first search.
func (o *oracle) reaches(from, to int) bool {
	o.stamp++
	stack := []int{from}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n == to {
			return true
		}
		if o.seen[n] == o.stamp {
			continue
		}
		o.seen[n] = o.stamp
		stack = append(stack, o.out[n]...)
	}
	return false
}

// cyclic reports whether an edge the call brings lies on a cycle.
func (o *oracle) cyclic() bool {
	for _, e := range o.edges {
		if e.fresh && o.reaches(e.to, e.from) {
			return true
		}
	}
	return false
}

// around reports whether an edge the call brings leaves a step of items[0] and
// lies on a cycle through every item of items: each item has a step that the
// edge's head reaches and that reaches the edge's tail.
func (o *oracle) around(items []ids.ItemID) bool {
	onCycle := func(e oracleEdge, id ids.ItemID) bool {
		n, ok := slices.BinarySearch(o.ids, id)
		for x := n * stepCount; ok && x < (n+1)*stepCount; x++ {
			if o.reaches(e.to, x) && o.reaches(x, e.from) {
				return true
			}
		}
		return false
	}
	for _, e := range o.edges {
		if !e.fresh || o.ids[e.from/stepCount] != items[0] || !o.reaches(e.to, e.from) {
			continue
		}
		all := true
		for _, id := range items {
			if all = onCycle(e, id); !all {
				break
			}
		}
		if all {
			return true
		}
	}
	return false
}

// linked reports whether some step of item b is reached from a step of item a
// by at least one edge, passing only through steps of the listed items.
func (o *oracle) linked(a, b ids.ItemID, listed map[ids.ItemID]bool) bool {
	mine := func(n int) bool { return listed[o.ids[n/stepCount]] }
	target := func(n int) bool { return o.ids[n/stepCount] == b }
	start, ok := slices.BinarySearch(o.ids, a)
	if !ok {
		return false
	}
	o.stamp++
	var stack []int
	for step := 0; step < stepCount; step++ {
		stack = append(stack, o.out[start*stepCount+step]...)
	}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if !mine(n) || o.seen[n] == o.stamp {
			continue
		}
		if target(n) {
			return true
		}
		o.seen[n] = o.stamp
		stack = append(stack, o.out[n]...)
	}
	return false
}

// checker is the signature of cycle.Check.
type checker func(*model.Book, func(ids.ItemID) bool, cycle.Addition) error

// compare runs check and the oracle on one call and returns a description of
// the first disagreement, or "" and whether the call was refused. A refusal
// must list each item once; a new edge that leaves a step of the first item
// must lie on a cycle through a step of every listed item; and between every
// two consecutive items, the last and the first included, the oracle graph
// must have a path that passes only through steps of listed items.
func compare(check checker, book *model.Book, ended map[ids.ItemID]bool, add cycle.Addition) (string, bool) {
	open := func(id ids.ItemID) bool { return !ended[id] }
	o := buildOracle(book, ended, add)
	cyclic := o.cyclic()
	err := check(book, open, add)
	ce, refused := errors.AsType[*ledger.CycleError](err)
	switch {
	case err != nil && !refused:
		return fmt.Sprintf("Check failed: %v", err), false
	case refused != cyclic:
		return fmt.Sprintf("Check refused = %v, the oracle finds a cycle through a new edge = %v", refused, cyclic), refused
	case !refused:
		return "", false
	}
	known := map[ids.ItemID]bool{}
	for _, rec := range add.Items {
		known[rec.ID] = true
	}
	for id := range book.Items {
		known[id] = !ended[id]
	}
	listed := map[ids.ItemID]bool{}
	for _, id := range ce.Items {
		if !known[id] {
			return fmt.Sprintf("cycle %v names %s, which takes no part", ce.Items, id), true
		}
		if listed[id] {
			return fmt.Sprintf("cycle %v lists %s twice", ce.Items, id), true
		}
		listed[id] = true
	}
	if len(ce.Items) == 0 || !o.around(ce.Items) {
		return fmt.Sprintf("cycle %v: no new edge leaving its first item lies on a cycle through every listed item", ce.Items), true
	}
	for i, id := range ce.Items {
		next := ce.Items[(i+1)%len(ce.Items)]
		if !o.linked(id, next, listed) {
			return fmt.Sprintf("cycle %v: no path from %s to %s through listed items", ce.Items, id, next), true
		}
	}
	return "", true
}

// TestCompareRejectsItemOffCycle checks that compare refuses a listing whose
// items are linked pair by pair but not all on one cycle: a has a new
// self-loop at its start, a's boarding reaches b's and b's start reaches a's,
// but no step of b lies on a cycle.
func TestCompareRejectsItemOffCycle(t *testing.T) {
	book := &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{
		"t": record(ledger.ItemTask, "t", ""),
		"a": record(ledger.ItemUnit, "a", "t"),
		"b": record(ledger.ItemUnit, "b", "t"),
	}}
	book.Constraints = []ledger.ConstraintRecord{
		{Key: dep("a", "b", ledger.UntilBoarded, ledger.BlocksBoard)},
		{Key: dep("b", "a", ledger.UntilStarted, ledger.BlocksStart)},
	}
	add := adding(dep("a", "a", ledger.UntilStarted, ledger.BlocksStart))
	if msg, refused := compare(cycle.Check, book, nil, add); msg != "" || !refused {
		t.Fatalf("compare with Check = %q, refused %v; want an accepted refusal", msg, refused)
	}
	listsB := func(*model.Book, func(ids.ItemID) bool, cycle.Addition) error {
		return &ledger.CycleError{Items: []ids.ItemID{"a", "b"}}
	}
	if msg, _ := compare(listsB, book, nil, add); msg == "" {
		t.Fatal("compare accepts cycle [a b], though no step of b lies on a cycle")
	}
}

// TestEveryConstraintPairMatchesBruteForce runs every ordered pair of
// constraint forms over two tasks with one unit and one work item each, one
// form in the book and one added, and compares the verdict with the oracle's.
func TestEveryConstraintPairMatchesBruteForce(t *testing.T) {
	kinds := map[string]ledger.ItemKind{
		"t1": ledger.ItemTask, "u1": ledger.ItemUnit, "w1": ledger.ItemWorkItem,
		"t2": ledger.ItemTask, "u2": ledger.ItemUnit, "w2": ledger.ItemWorkItem,
	}
	parents := map[string]string{"u1": "t1", "w1": "u1", "u2": "t2", "w2": "u2"}
	names := slices.Sorted(mapKeys(kinds))

	var forms []ledger.ConstraintKey
	for _, w := range names {
		for _, on := range names {
			for _, u := range ledger.Until("").Values() {
				for _, b := range ledger.Blocks("").Values() {
					if ledger.ValidBlocks(kinds[w], b) && ledger.ValidUntil(kinds[on], u) {
						forms = append(forms, dep(w, on, u, b))
					}
				}
			}
			if kinds[w] == ledger.ItemUnit && kinds[on] == ledger.ItemUnit {
				forms = append(forms, wait(w, on))
			}
		}
	}

	book := &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{}}
	for _, n := range names {
		book.Items[ids.ItemID(n)] = record(kinds[n], n, parents[n])
	}
	additions := make([]cycle.Addition, len(forms))
	for j, f := range forms {
		additions[j] = adding(f)
	}
	pairs, refused := 0, 0
	for i, inBook := range forms {
		book.Constraints = []ledger.ConstraintRecord{{Key: inBook}}
		for j := range forms {
			msg, r := compare(cycle.Check, book, nil, additions[j])
			if msg != "" {
				t.Fatalf("book form %d %+v, added form %d %+v: %s", i, inBook, j, forms[j], msg)
			}
			pairs++
			if r {
				refused++
			}
		}
	}
	if refused == 0 || refused == pairs {
		t.Fatalf("%d of %d pairs refused: the test cannot tell the verdicts apart", refused, pairs)
	}
	t.Logf("%d constraint forms, %d ordered pairs, %d refused", len(forms), pairs, refused)
}

// untilsOf and blocksOf list the values each kind of counterpart or waiting
// item allows.
var untilsOf, blocksOf = func() (map[ledger.ItemKind][]ledger.Until, map[ledger.ItemKind][]ledger.Blocks) {
	untils := map[ledger.ItemKind][]ledger.Until{}
	blocks := map[ledger.ItemKind][]ledger.Blocks{}
	for _, kind := range []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit, ledger.ItemWorkItem} {
		untils[kind] = slices.DeleteFunc(ledger.Until("").Values(), func(u ledger.Until) bool { return !ledger.ValidUntil(kind, u) })
		blocks[kind] = slices.DeleteFunc(ledger.Blocks("").Values(), func(b ledger.Blocks) bool { return !ledger.ValidBlocks(kind, b) })
	}
	return untils, blocks
}()

// oldNames and newNames are the identifiers of the book's items and of the
// call's new items; oldNames sort in the order of their numbers.
var oldNames, newNames = func() ([]ids.ItemID, []ids.ItemID) {
	var old, added []ids.ItemID
	for n := 0; n < 40; n++ {
		old = append(old, ids.ItemID(fmt.Sprintf("i%02d", n)))
		added = append(added, ids.ItemID(fmt.Sprintf("n%d", n)))
	}
	return old, added
}()

// randomCall returns a random book, the items that are ended and a random
// addition over it.
func randomCall(rng *rand.Rand) (*model.Book, map[ids.ItemID]bool, cycle.Addition) {
	book := &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{}}
	ended := map[ids.ItemID]bool{}
	var tasks, units, all []ids.ItemID
	total := 3 + rng.IntN(28)
	for n := 0; n < total; n++ {
		id := oldNames[n]
		var rec ledger.ItemRecord
		switch {
		case len(tasks) == 0 || rng.IntN(6) == 0:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemTask}
			tasks = append(tasks, id)
		case len(units) == 0 || rng.IntN(3) == 0:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemUnit, Parent: tasks[rng.IntN(len(tasks))]}
			units = append(units, id)
		default:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemWorkItem, Parent: units[rng.IntN(len(units))]}
		}
		book.Items[id] = rec
		all = append(all, id)
		if rng.IntN(10) == 0 {
			ended[id] = true
		}
	}

	pool := func(items map[ids.ItemID]ledger.ItemRecord, order []ids.ItemID) func() (ledger.ConstraintKey, bool) {
		var waiting []ids.ItemID
		for _, id := range order {
			if items[id].Kind != ledger.ItemTask {
				waiting = append(waiting, id)
			}
		}
		return func() (ledger.ConstraintKey, bool) {
			if len(waiting) == 0 {
				return ledger.ConstraintKey{}, false
			}
			w, on := items[waiting[rng.IntN(len(waiting))]], items[order[rng.IntN(len(order))]]
			if w.Kind == ledger.ItemUnit && on.Kind == ledger.ItemUnit && rng.IntN(4) == 0 {
				return wait(string(w.ID), string(on.ID)), true
			}
			untils, blocks := untilsOf[on.Kind], blocksOf[w.Kind]
			return dep(string(w.ID), string(on.ID), untils[rng.IntN(len(untils))], blocks[rng.IntN(len(blocks))]), true
		}
	}
	existing := pool(book.Items, all)
	var live []ledger.ConstraintKey
	for n := rng.IntN(61); n > 0; n-- {
		k, ok := existing()
		if !ok {
			break
		}
		rec := ledger.ConstraintRecord{Key: k}
		if rng.IntN(12) == 0 {
			rec.Removed = &ledger.Removal{}
		} else {
			live = append(live, k)
		}
		book.Constraints = append(book.Constraints, rec)
	}

	var add cycle.Addition
	items := maps(book.Items)
	order := slices.Clone(all)
	for n := rng.IntN(4); n > 0; n-- {
		id := newNames[len(add.Items)]
		var rec ledger.ItemRecord
		switch rng.IntN(4) {
		case 0:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemTask}
		case 1, 2:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemUnit, Parent: pick(rng, items, order, ledger.ItemTask)}
		default:
			rec = ledger.ItemRecord{ID: id, Kind: ledger.ItemWorkItem, Parent: pick(rng, items, order, ledger.ItemUnit)}
		}
		if rec.Kind != ledger.ItemTask && rec.Parent == "" {
			rec.Kind, rec.Parent = ledger.ItemTask, ""
		}
		add.Items = append(add.Items, rec)
		items[id] = rec
		order = append(order, id)
	}
	added := pool(items, order)
	for n := rng.IntN(6); n > 0; n-- {
		if len(live) > 0 && rng.IntN(5) == 0 {
			add.Constraints = append(add.Constraints, live[rng.IntN(len(live))])
			continue
		}
		if k, ok := added(); ok {
			add.Constraints = append(add.Constraints, k)
		}
	}
	for n := rng.IntN(3); n > 0 && len(live) > 0; n-- {
		k := live[rng.IntN(len(live))]
		add.Removed = append(add.Removed, k)
		if rng.IntN(2) == 0 {
			add.Constraints = append(add.Constraints, k)
		}
	}
	return book, ended, add
}

func maps(m map[ids.ItemID]ledger.ItemRecord) map[ids.ItemID]ledger.ItemRecord {
	c := make(map[ids.ItemID]ledger.ItemRecord, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// pick returns an item of the given kind, the book's or a new one, or "" when
// there is none. An item of the book may be ended.
func pick(rng *rand.Rand, items map[ids.ItemID]ledger.ItemRecord, order []ids.ItemID, kind ledger.ItemKind) ids.ItemID {
	var of []ids.ItemID
	for _, id := range order {
		if items[id].Kind == kind {
			of = append(of, id)
		}
	}
	if len(of) == 0 {
		return ""
	}
	return of[rng.IntN(len(of))]
}

// TestCycleMatchesBruteForce compares the verdict and the reported cycle with
// the oracle's on random books and calls.
func TestCycleMatchesBruteForce(t *testing.T) {
	const seeds, perSeed = 8, 250
	refused := 0
	for seed := uint64(1); seed <= seeds; seed++ {
		rng := rand.New(rand.NewPCG(seed, 45))
		for n := 0; n < perSeed; n++ {
			book, ended, add := randomCall(rng)
			msg, r := compare(cycle.Check, book, ended, add)
			if msg != "" {
				t.Fatalf("seed %d, graph %d: %s\nitems %+v\nconstraints %+v\nended %v\nadd %+v", seed, n, msg, book.Items, book.Constraints, ended, add)
			}
			if r {
				refused++
			}
		}
	}
	total := seeds * perSeed
	if refused < total/20 || refused > total-total/20 {
		t.Fatalf("%d of %d graphs refused: the test cannot tell the verdicts apart", refused, total)
	}
	t.Logf("%d graphs, %d refused", total, refused)
}
