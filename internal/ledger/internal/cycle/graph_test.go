package cycle

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

type fixture struct {
	book  *model.Book
	ended map[ids.ItemID]bool
}

func newFixture() *fixture {
	return &fixture{
		book:  &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{}},
		ended: map[ids.ItemID]bool{},
	}
}

func (f *fixture) item(kind ledger.ItemKind, id, parent string) *fixture {
	f.book.Items[ids.ItemID(id)] = ledger.ItemRecord{ID: ids.ItemID(id), Kind: kind, Parent: ids.ItemID(parent)}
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

func (f *fixture) build(t *testing.T, add Addition) *graph {
	t.Helper()
	g, err := build(f.book, f.open, add)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	return g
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

var stepNames = map[step]string{stepPlan: "plan", stepStart: "start", stepBoard: "board", stepJoin: "join"}

func label(g *graph, n int) string {
	return string(g.nodes[n].item) + "." + stepNames[g.nodes[n].step]
}

// reach returns the labels of the nodes other than join nodes that node n
// reaches through join nodes only, sorted.
func reach(g *graph, n int) []string {
	var got []string
	seen := map[int]bool{}
	queue := []int{n}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, e := range g.out[cur] {
			to := g.edges[e].to
			if seen[to] {
				continue
			}
			seen[to] = true
			if g.nodes[to].step == stepJoin {
				queue = append(queue, to)
			} else {
				got = append(got, label(g, to))
			}
		}
	}
	slices.Sort(got)
	return got
}

func reachOf(t *testing.T, g *graph, name string) []string {
	t.Helper()
	for n := range g.nodes {
		if label(g, n) == name {
			return reach(g, n)
		}
	}
	t.Fatalf("no node %s", name)
	return nil
}

func reachAll(g *graph) map[string][]string {
	all := map[string][]string{}
	for n, nd := range g.nodes {
		if nd.step != stepJoin {
			all[label(g, n)] = reach(g, n)
		}
	}
	return all
}

// reachedBy returns the labels of the nodes whose reach contains name, sorted.
func reachedBy(g *graph, name string) []string {
	var got []string
	for from, to := range reachAll(g) {
		if slices.Contains(to, name) {
			got = append(got, from)
		}
	}
	slices.Sort(got)
	return got
}

func nodesOf(g *graph, item string) []string {
	var got []string
	for n, nd := range g.nodes {
		if nd.item == ids.ItemID(item) {
			got = append(got, label(g, n))
		}
	}
	return got
}

func newEdges(g *graph) []string {
	var got []string
	for _, e := range g.edges {
		if e.origin != noOrigin {
			got = append(got, fmt.Sprintf("%d %s -> %s", e.origin, label(g, e.from), label(g, e.to)))
		}
	}
	slices.Sort(got)
	return got
}

func sortedUnion(a, b []string) []string {
	u := slices.Concat(a, b)
	slices.Sort(u)
	return slices.Compact(u)
}

func tableFixture() *fixture {
	return newFixture().
		task("t1").
		unit("u", "t1").workItem("u-w1", "u").workItem("u-w2", "u").
		unit("u2", "t1").workItem("u2-w", "u2").
		unit("u3", "t1").
		task("t2").
		unit("v", "t2").workItem("v-w", "v").
		end("u-w2", "u3")
}

var waitingSteps = []struct {
	item   string
	blocks ledger.Blocks
}{
	{"v", ledger.BlocksPlan},
	{"v", ledger.BlocksStart},
	{"v", ledger.BlocksBoard},
	{"v-w", ledger.BlocksStart},
}

// checkRow asserts that constraint k, in the book or added, makes node from
// reach exactly want besides what it reached before, and changes the reach of
// no other node.
func checkRow(t *testing.T, k ledger.ConstraintKey, from string, want []string) {
	t.Helper()
	base := reachAll(tableFixture().build(t, Addition{}))
	expect := maps.Clone(base)
	expect[from] = sortedUnion(base[from], want)
	graphs := []struct {
		name string
		g    *graph
	}{
		{"in the book", tableFixture().constrain(k).build(t, Addition{})},
		{"added", tableFixture().build(t, Addition{Constraints: []ledger.ConstraintKey{k}})},
	}
	for _, c := range graphs {
		if got := reachAll(c.g); !maps.EqualFunc(got, expect, slices.Equal) {
			t.Errorf("%s, %s: reach = %v, want %v", describe(k), c.name, got, expect)
		}
	}
}

func checkDependencyRow(t *testing.T, on string, untils []ledger.Until, want []string) {
	t.Helper()
	for _, u := range untils {
		for _, w := range waitingSteps {
			checkRow(t, dep(w.item, on, u, w.blocks), w.item+"."+string(w.blocks), want)
		}
	}
}

// TestEdgesTable checks that each row of the table of design-ledger "检查成环"
// connects its step to exactly the steps the row names, join nodes included.
func TestEdgesTable(t *testing.T) {
	base := reachAll(tableFixture().build(t, Addition{}))
	structural := []struct {
		name, from string
		want       []string
	}{
		{"unit plans before it starts", "u.start", []string{"u.plan"}},
		{"unit's work items are done before it is submitted", "u.board", []string{"u-w1.start", "u.start"}},
		{"work item starts after its unit", "u-w1.start", []string{"u.start"}},
	}
	for _, c := range structural {
		t.Run(c.name, func(t *testing.T) {
			if got := base[c.from]; !slices.Equal(got, c.want) {
				t.Errorf("reach(%s) = %v, want %v", c.from, got, c.want)
			}
		})
	}
	t.Run("waits for a unit's start", func(t *testing.T) {
		checkDependencyRow(t, "u", []ledger.Until{ledger.UntilStarted}, []string{"u.start"})
	})
	t.Run("waits for a unit's submission, approval or completion", func(t *testing.T) {
		untils := []ledger.Until{ledger.UntilSubmitted, ledger.UntilApproved, ledger.UntilCompleted}
		checkDependencyRow(t, "u", untils, []string{"u-w1.start", "u.start"})
	})
	t.Run("waits for a unit's boarding or landing", func(t *testing.T) {
		checkDependencyRow(t, "u", []ledger.Until{ledger.UntilBoarded, ledger.UntilLanded}, []string{"u.board"})
	})
	t.Run("waits for a work item's start or completion", func(t *testing.T) {
		untils := []ledger.Until{ledger.UntilStarted, ledger.UntilCompleted}
		checkDependencyRow(t, "u-w1", untils, []string{"u-w1.start"})
	})
	t.Run("waits for a task's completion", func(t *testing.T) {
		checkDependencyRow(t, "t1", []ledger.Until{ledger.UntilCompleted}, []string{"u.board", "u2.board"})
	})
	t.Run("wait", func(t *testing.T) {
		checkRow(t, wait("v", "u"), "v.start", []string{"u.board"})
	})
}

// TestEndedItemsTakeNoPart checks that ended items get no node and that
// structure and constraints reaching them add no edge.
func TestEndedItemsTakeNoPart(t *testing.T) {
	f := newFixture().
		task("t1").unit("u", "t1").workItem("u-open", "u").workItem("u-ended", "u").
		task("t2").unit("v", "t2").workItem("v-w", "v").
		task("t3").unit("x", "t3").unit("y", "t3").
		end("u-ended", "v", "y").
		constrain(
			dep("x", "y", ledger.UntilLanded, ledger.BlocksStart),
			dep("y", "x", ledger.UntilStarted, ledger.BlocksStart),
			dep("x", "u", ledger.UntilApproved, ledger.BlocksBoard),
		)
	g := f.build(t, Addition{Constraints: []ledger.ConstraintKey{
		dep("x", "y", ledger.UntilBoarded, ledger.BlocksPlan),
		wait("y", "x"),
	}})
	for _, item := range []string{"u-ended", "v", "y"} {
		if got := nodesOf(g, item); got != nil {
			t.Errorf("nodes of ended %s = %v, want none", item, got)
		}
	}
	if got := newEdges(g); got != nil {
		t.Errorf("new edges = %v, want none", got)
	}
	t.Run("ended counterpart", func(t *testing.T) {
		if got, want := reachOf(t, g, "x.start"), []string{"x.plan"}; !slices.Equal(got, want) {
			t.Errorf("reach(x.start) = %v, want %v", got, want)
		}
		if got := reachOf(t, g, "x.plan"); got != nil {
			t.Errorf("reach(x.plan) = %v, want none", got)
		}
	})
	t.Run("ended waiting item", func(t *testing.T) {
		if got, want := reachedBy(g, "x.start"), []string{"x.board"}; !slices.Equal(got, want) {
			t.Errorf("reached x.start: %v, want %v", got, want)
		}
		if got := reachedBy(g, "x.board"); got != nil {
			t.Errorf("reached x.board: %v, want none", got)
		}
	})
	t.Run("ended work item under an open unit", func(t *testing.T) {
		if got, want := reachOf(t, g, "u.board"), []string{"u-open.start", "u.start"}; !slices.Equal(got, want) {
			t.Errorf("reach(u.board) = %v, want %v", got, want)
		}
		if got, want := reachOf(t, g, "x.board"), []string{"u-open.start", "u.start", "x.start"}; !slices.Equal(got, want) {
			t.Errorf("reach(x.board) = %v, want %v", got, want)
		}
	})
	t.Run("open work item under an ended unit", func(t *testing.T) {
		if got, want := nodesOf(g, "v-w"), []string{"v-w.start"}; !slices.Equal(got, want) {
			t.Fatalf("nodes of v-w = %v, want %v", got, want)
		}
		if got := reachOf(t, g, "v-w.start"); got != nil {
			t.Errorf("reach(v-w.start) = %v, want none", got)
		}
		if got := reachedBy(g, "v-w.start"); got != nil {
			t.Errorf("reached v-w.start: %v, want none", got)
		}
	})
}

// TestRemovedConstraintsTakeNoPart checks that a removed constraint of the
// book and one the same call removes add no edge, while the call's
// replacement does.
func TestRemovedConstraintsTakeNoPart(t *testing.T) {
	f := newFixture().task("t1").unit("u", "t1").workItem("u-w", "u").task("t2").unit("v", "t2")
	f.book.Constraints = append(f.book.Constraints, ledger.ConstraintRecord{
		Key:     dep("v", "u", ledger.UntilBoarded, ledger.BlocksStart),
		Removed: &ledger.Removal{Reason: "no longer needed"},
	})
	f.constrain(dep("v", "u", ledger.UntilApproved, ledger.BlocksBoard))
	g := f.build(t, Addition{
		Constraints: []ledger.ConstraintKey{dep("v", "u", ledger.UntilLanded, ledger.BlocksBoard)},
		Removed:     []ledger.ConstraintKey{dep("v", "u", ledger.UntilApproved, ledger.BlocksBoard)},
	})
	t.Run("removed record of the book", func(t *testing.T) {
		if got, want := reachOf(t, g, "v.start"), []string{"v.plan"}; !slices.Equal(got, want) {
			t.Errorf("reach(v.start) = %v, want %v", got, want)
		}
	})
	t.Run("dependency replaced in the same call", func(t *testing.T) {
		if got, want := reachOf(t, g, "v.board"), []string{"u.board", "v.start"}; !slices.Equal(got, want) {
			t.Errorf("reach(v.board) = %v, want %v", got, want)
		}
		if got, want := newEdges(g), []string{"0 v.board -> u.board"}; !slices.Equal(got, want) {
			t.Errorf("new edges = %v, want %v", got, want)
		}
	})
}

// TestGraphSizeLinear checks that constraints on a task with many units and on
// a unit with work items keep the edge count within a constant times the
// nodes plus the constraints.
func TestGraphSizeLinear(t *testing.T) {
	const units, workItemsPerUnit = 200, 5
	f := newFixture().task("t").task("s")
	for i := range units {
		u := fmt.Sprintf("t-u%03d", i)
		f.unit(u, "t").unit(fmt.Sprintf("s-u%03d", i), "s")
		for j := range workItemsPerUnit {
			f.workItem(fmt.Sprintf("%s-w%d", u, j), u)
		}
	}
	for i := range units {
		v := fmt.Sprintf("s-u%03d", i)
		f.constrain(
			dep(v, "t", ledger.UntilCompleted, ledger.BlocksStart),
			dep(v, "t-u000", ledger.UntilApproved, ledger.BlocksBoard),
		)
	}
	g := f.build(t, Addition{})

	allUnits, allWorkItems, constraints := 2*units, units*workItemsPerUnit, 2*units
	nodes := 3*allUnits + allWorkItems
	bound := 3 * (nodes + constraints)
	literal := allUnits + (allUnits + allWorkItems) + allWorkItems + units*units + units*(1+workItemsPerUnit)
	if literal <= bound {
		t.Fatalf("literal expansion has %d edges, within the bound %d: the fixture is too small", literal, bound)
	}
	if len(g.edges) > bound {
		t.Errorf("edges = %d, want at most %d", len(g.edges), bound)
	}
	if got := reachOf(t, g, "s-u000.start"); len(got) != units+1 {
		t.Errorf("reach(s-u000.start) has %d nodes, want %d", len(got), units+1)
	}
}

// TestNewEdges checks which edges carry an origin: those of added constraints
// that are not live already, the structure of new items and the join edges to
// them.
func TestNewEdges(t *testing.T) {
	f := newFixture().
		task("t1").unit("u1", "t1").workItem("u1-w", "u1").
		task("t2").unit("v", "t2").
		constrain(dep("v", "t1", ledger.UntilCompleted, ledger.BlocksStart))
	g := f.build(t, Addition{
		Items: []ledger.ItemRecord{
			{ID: "u2", Kind: ledger.ItemUnit, Parent: "t1"},
			{ID: "u1-w2", Kind: ledger.ItemWorkItem, Parent: "u1"},
		},
		Constraints: []ledger.ConstraintKey{
			dep("v", "t1", ledger.UntilCompleted, ledger.BlocksStart),
			dep("u2", "v", ledger.UntilStarted, ledger.BlocksBoard),
		},
	})
	want := []string{
		"1 u2.board -> v.start",
		"2 t1.join -> u2.board",
		"2 u2.board -> u2.join",
		"2 u2.join -> u2.start",
		"2 u2.start -> u2.plan",
		"3 u1-w2.start -> u1.start",
		"3 u1.join -> u1-w2.start",
	}
	if got := newEdges(g); !slices.Equal(got, want) {
		t.Errorf("new edges = %v, want %v", got, want)
	}
}

// TestBuildRejectsMalformed checks that unknown items in an added constraint,
// forms the ledger does not allow and repeated new identifiers are refused
// with the stated error.
func TestBuildRejectsMalformed(t *testing.T) {
	unitRec := func(id string) ledger.ItemRecord {
		return ledger.ItemRecord{ID: ids.ItemID(id), Kind: ledger.ItemUnit, Parent: "t1"}
	}
	cases := []struct {
		name   string
		stored []ledger.ConstraintKey
		add    Addition
		want   error
	}{
		{name: "unknown counterpart", add: Addition{Constraints: []ledger.ConstraintKey{
			dep("v", "nobody", ledger.UntilStarted, ledger.BlocksStart),
		}}, want: ledger.ErrNotFound},
		{name: "unknown waiting item", add: Addition{Constraints: []ledger.ConstraintKey{
			dep("nobody", "u", ledger.UntilStarted, ledger.BlocksStart),
		}}, want: ledger.ErrNotFound},
		{name: "step a task does not have", add: Addition{Constraints: []ledger.ConstraintKey{
			dep("v", "t1", ledger.UntilStarted, ledger.BlocksStart),
		}}, want: ledger.ErrForm},
		{name: "step a work item does not hold back", add: Addition{Constraints: []ledger.ConstraintKey{
			dep("u-w", "v", ledger.UntilStarted, ledger.BlocksBoard),
		}}, want: ledger.ErrForm},
		{name: "dependency of a task", add: Addition{Constraints: []ledger.ConstraintKey{
			dep("t1", "v", ledger.UntilStarted, ledger.BlocksStart),
		}}, want: ledger.ErrForm},
		{name: "wait for a task", add: Addition{Constraints: []ledger.ConstraintKey{
			wait("v", "t1"),
		}}, want: ledger.ErrForm},
		{name: "wait of a work item", add: Addition{Constraints: []ledger.ConstraintKey{
			wait("u-w", "v"),
		}}, want: ledger.ErrForm},
		{name: "wait with steps", add: Addition{Constraints: []ledger.ConstraintKey{
			{Kind: ledger.ConstraintWait, Waiting: "v", Counterpart: "u", Until: ledger.UntilLanded},
		}}, want: ledger.ErrForm},
		{name: "unknown constraint kind", add: Addition{Constraints: []ledger.ConstraintKey{
			{Kind: "hold", Waiting: "v", Counterpart: "u"},
		}}, want: ledger.ErrForm},
		{name: "stored form not allowed", stored: []ledger.ConstraintKey{wait("v", "t1")}, want: ledger.ErrForm},
		{name: "new item already on the ledger", add: Addition{Items: []ledger.ItemRecord{unitRec("u")}}, want: ledger.ErrForm},
		{name: "new item given twice", add: Addition{Items: []ledger.ItemRecord{unitRec("n"), unitRec("n")}}, want: ledger.ErrForm},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture().task("t1").unit("u", "t1").workItem("u-w", "u").task("t2").unit("v", "t2").constrain(c.stored...)
			_, err := build(f.book, f.open, c.add)
			if !errors.Is(err, c.want) {
				t.Errorf("build = %v, want an error wrapping %v", err, c.want)
			}
		})
	}
}
