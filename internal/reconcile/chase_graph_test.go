package reconcile

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var testSince = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

func waitFor(kind WaitTargetKind, o Object) WaitFact {
	return WaitFact{Target: WaitTarget{Kind: kind, Object: o}, Since: testSince}
}

func shuffled[T any](r *rand.Rand, s []T) []T {
	c := slices.Clone(s)
	r.Shuffle(len(c), func(i, j int) { c[i], c[j] = c[j], c[i] })
	return c
}

// testGraph builds the wait graph of snap and fails the test on an error.
func testGraph(t *testing.T, snap Snapshot, direct func(Object) []WaitFact) *waitGraph {
	t.Helper()
	g, err := buildWaitGraph(snap, direct)
	if err != nil {
		t.Fatalf("buildWaitGraph: %v", err)
	}
	return g
}

func describeWaitGraph(g *waitGraph) map[string]string {
	label := func(n waitNode) string {
		l := n.object.Kind.String() + ":" + n.object.ID
		if n.second {
			l += "'"
		}
		return l
	}
	out := map[string]string{}
	for _, n := range g.nodes {
		var parts []string
		for _, e := range n.edges {
			parts = append(parts, e.fact.Target.Kind.String()+">"+label(g.nodes[e.to]))
		}
		for _, f := range n.ends {
			parts = append(parts, "end "+f.Target.Kind.String())
		}
		for _, f := range n.missing {
			parts = append(parts, "missing "+f.Target.Object.ID)
		}
		out[label(n)] = strings.Join(parts, ", ")
	}
	return out
}

// TestBuildWaitGraph checks that every edge kind reaches the right node, that
// owner-unit edges reach the unit's second node without its own-entry edges,
// that ends are attached and missing targets recorded, that a reference in
// another project reaches the same node, and that fact order does not matter.
func TestBuildWaitGraph(t *testing.T) {
	const p, other ids.ProjectID = "p1", "p2"
	item := func(project ids.ProjectID, id string) Object {
		return Object{Project: project, Kind: ObjectItem, ID: id}
	}
	u1, u2, u3, task, ghost := item(p, "u1"), item(p, "u2"), item(p, "u3"), item(p, "t1"), item(p, "ghost")
	s1 := Object{Project: p, Kind: ObjectSession, ID: "s1"}
	e1 := Object{Project: p, Kind: ObjectTrainEntry, ID: "e1"}
	g1 := Object{Project: p, Kind: ObjectMergeSegment, ID: "g1"}
	g2 := Object{Project: p, Kind: ObjectMergeSegment, ID: "g2"}
	answer := WaitFact{Target: WaitTarget{Kind: WaitUserAnswer, Pending: "pending-1"}, Since: testSince}
	waits := map[Object][]WaitFact{
		u1: {
			waitFor(WaitOwnEntry, e1), answer, waitFor(WaitDependency, ghost),
			waitFor(WaitSessionQueue, s1), waitFor(WaitTrainOrder, u3),
			waitFor(WaitHoldCounterpart, u3), waitFor(WaitDependency, item(other, "u2")),
		},
		u2:   {waitFor(WaitDependency, task)},
		task: {waitFor(WaitChildItem, u1)},
		s1:   {waitFor(WaitRun, Object{Project: p, Kind: ObjectRun, ID: "r1"})},
		e1:   {waitFor(WaitTrainSegment, g1), waitFor(WaitOwnerUnit, item(other, "u1"))},
		g1:   {waitFor(WaitOwnerUnit, u1), waitFor(WaitTrainSegment, g2)},
		g2:   {waitFor(WaitCheckCapacity, Object{}), waitFor(WaitMergeSegment, g2)},
	}
	snap := Snapshot{
		Flow: FlowFacts{Items: []FlowItem{
			{Object: u1, Kind: ItemUnit}, {Object: u2, Kind: ItemUnit}, {Object: task, Kind: ItemTask},
		}},
		Ledger: LedgerFacts{Open: []OpenItemFact{{Object: u3}}},
		Agent:  AgentFacts{Sessions: []SessionFact{{Object: s1}}},
		Train: TrainFacts{
			Entries:  []TrainEntryFact{{Object: e1}},
			Segments: []SegmentFact{{Object: g1}, {Object: g2}},
		},
	}
	calls := map[objectKey]int{}
	g := testGraph(t, snap, func(o Object) []WaitFact {
		calls[keyOf(o)]++
		return waits[o]
	})

	want := map[string]string{
		"item:u1": "dependency>item:u2, hold-counterpart>item:u3, train-order>item:u3, " +
			"session-queue>session:s1, own-entry>train-entry:e1, end user-answer, missing ghost",
		"item:u1'": "dependency>item:u2, hold-counterpart>item:u3, train-order>item:u3, " +
			"session-queue>session:s1, end user-answer, missing ghost",
		"item:u2":          "dependency>item:t1",
		"item:u3":          "",
		"item:t1":          "child-item>item:u1",
		"session:s1":       "end run",
		"train-entry:e1":   "owner-unit>item:u1', train-segment>merge-segment:g1",
		"merge-segment:g1": "owner-unit>item:u1', train-segment>merge-segment:g2",
		"merge-segment:g2": "end merge-segment, end check-capacity",
	}
	if got := describeWaitGraph(g); len(g.nodes) != len(want) || !reflect.DeepEqual(got, want) {
		t.Fatalf("graph of %d nodes:\n got %v\nwant %v", len(g.nodes), got, want)
	}
	var units []Object
	for _, i := range g.units {
		units = append(units, g.nodes[i].object)
	}
	if !reflect.DeepEqual(units, []Object{u1, u2}) {
		t.Errorf("units = %v, want [u1 u2]", units)
	}
	for _, k := range []waitNodeKey{{objectKey: keyOf(u2)}, {objectKey: keyOf(u1), second: true}} {
		if n := g.nodes[g.index[k]]; n.object.Project != p {
			t.Errorf("node %v has project %q, want the snapshot's %q", k, n.object.Project, p)
		}
	}
	for k, n := range calls {
		if n != 1 {
			t.Errorf("direct called %d times for %v", n, k)
		}
	}

	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 0))
		s := snap
		s.Flow.Items = shuffled(r, snap.Flow.Items)
		s.Agent.Sessions = shuffled(r, snap.Agent.Sessions)
		s.Train.Segments = shuffled(r, snap.Train.Segments)
		got := testGraph(t, s, func(o Object) []WaitFact { return shuffled(r, waits[o]) })
		if !reflect.DeepEqual(got, g) {
			t.Fatalf("seed %d: shuffled input gives a different graph:\n got %v\nwant %v",
				seed, describeWaitGraph(got), describeWaitGraph(g))
		}
	}
}
