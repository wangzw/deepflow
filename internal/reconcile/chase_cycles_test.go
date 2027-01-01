package reconcile

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const testProject ids.ProjectID = "p"

var testNow = testSince.Add(time.Hour)

func testObject(kind ObjectKind, id string) Object {
	return Object{Project: testProject, Kind: kind, ID: id}
}

// unitsSnapshot is a snapshot at testNow whose flow items are the given
// units.
func unitsSnapshot(units ...Object) Snapshot {
	items := make([]FlowItem, len(units))
	for i, u := range units {
		items[i] = FlowItem{Object: u, Kind: ItemUnit}
	}
	return Snapshot{Now: testNow, Flow: FlowFacts{Items: items}}
}

func directOf(waits map[Object][]WaitFact) func(Object) []WaitFact {
	return func(o Object) []WaitFact { return waits[o] }
}

func nodeLabel(o Object, second bool) string {
	l := o.Kind.String() + ":" + o.ID
	if second {
		l += "'"
	}
	return l
}

// describeCycles lists each cycle of g as its sorted node labels joined by
// commas, the list sorted.
func describeCycles(g *waitGraph) []string {
	var out []string
	for _, comp := range g.cycles() {
		labels := make([]string, len(comp))
		for i, v := range comp {
			labels[i] = nodeLabel(g.nodes[v].object, g.nodes[v].second)
		}
		slices.Sort(labels)
		out = append(out, strings.Join(labels, ","))
	}
	slices.Sort(out)
	return out
}

func cycleKeys(t *testing.T, anomalies []Anomaly) []CauseKey {
	t.Helper()
	keys := make([]CauseKey, len(anomalies))
	for i, a := range anomalies {
		keys[i] = a.Key
		items := make([]ids.ItemID, len(a.Affected))
		for j, af := range a.Affected {
			items[j] = ids.ItemID(af.Object.ID)
		}
		if k, err := WaitCycleKey(items); err != nil || k != a.Key {
			t.Fatalf("anomaly %s lists items %v with key %s, error %v", a.Key, items, k, err)
		}
	}
	return keys
}

// randomWaits makes a snapshot of at most a dozen objects of the four kinds
// and the waits of each. Some items other than the first are known only as
// open items of the ledger. Some train entries belong to a unit, with the
// own-entry and owner-unit edges between them; every other wait has a random
// kind and, for an edge, a random target of the kind the edge names, or a
// missing one.
func randomWaits(r *rand.Rand) (Snapshot, map[Object][]WaitFact) {
	pools := map[ObjectKind][]Object{}
	snap := Snapshot{Now: testNow}
	add := func(kind ObjectKind, prefix string, n int) {
		for i := range n {
			o := testObject(kind, fmt.Sprintf("%s%d", prefix, i))
			pools[kind] = append(pools[kind], o)
			switch kind {
			case ObjectItem:
				if i > 0 && r.IntN(5) == 0 {
					snap.Ledger.Open = append(snap.Ledger.Open, OpenItemFact{Object: o})
					continue
				}
				itemKind := []ItemKind{ItemUnit, ItemUnit, ItemTask, ItemWorkItem}[r.IntN(4)]
				if i == 0 {
					itemKind = ItemUnit
				}
				snap.Flow.Items = append(snap.Flow.Items, FlowItem{Object: o, Kind: itemKind})
			case ObjectSession:
				snap.Agent.Sessions = append(snap.Agent.Sessions, SessionFact{Object: o})
			case ObjectTrainEntry:
				snap.Train.Entries = append(snap.Train.Entries, TrainEntryFact{Object: o})
			case ObjectMergeSegment:
				snap.Train.Segments = append(snap.Train.Segments, SegmentFact{Object: o})
			}
		}
	}
	add(ObjectItem, "i", 1+r.IntN(5))
	add(ObjectSession, "s", r.IntN(3))
	add(ObjectTrainEntry, "e", r.IntN(3))
	add(ObjectMergeSegment, "g", r.IntN(3))

	waits := map[Object][]WaitFact{}
	for _, e := range pools[ObjectTrainEntry] {
		if r.IntN(2) == 0 {
			unit := pools[ObjectItem][r.IntN(len(pools[ObjectItem]))]
			waits[unit] = append(waits[unit], waitFor(WaitOwnEntry, e))
			waits[e] = append(waits[e], waitFor(WaitOwnerUnit, unit))
		}
	}
	targetKind := map[WaitTargetKind]ObjectKind{
		WaitDependency: ObjectItem, WaitHoldCounterpart: ObjectItem, WaitTrainOrder: ObjectItem,
		WaitChildItem: ObjectItem, WaitOwnerUnit: ObjectItem, WaitSessionQueue: ObjectSession,
		WaitOwnEntry: ObjectTrainEntry, WaitTrainSegment: ObjectMergeSegment,
	}
	var edgeKinds, endKinds []WaitTargetKind
	for k := WaitTargetUnknown + 1; k.Valid(); k++ {
		if k.IsEdge() {
			edgeKinds = append(edgeKinds, k)
		} else {
			endKinds = append(endKinds, k)
		}
	}
	for _, kind := range []ObjectKind{ObjectItem, ObjectSession, ObjectTrainEntry, ObjectMergeSegment} {
		for _, o := range pools[kind] {
			for range r.IntN(4) {
				if r.IntN(4) == 0 {
					waits[o] = append(waits[o], WaitFact{
						Target: WaitTarget{Kind: endKinds[r.IntN(len(endKinds))]}, Since: testSince,
					})
					continue
				}
				k := edgeKinds[r.IntN(len(edgeKinds))]
				pool := pools[targetKind[k]]
				target := testObject(targetKind[k], "ghost")
				if len(pool) > 0 && r.IntN(10) > 0 {
					target = pool[r.IntN(len(pool))]
				}
				waits[o] = append(waits[o], waitFor(k, target))
			}
		}
	}
	return snap, waits
}

// snapshotObjects lists the items, sessions, train entries and merge
// segments that snap has a fact of.
func snapshotObjects(snap Snapshot) []Object {
	var out []Object
	for _, f := range snap.Flow.Items {
		out = append(out, f.Object)
	}
	for _, f := range snap.Ledger.Open {
		out = append(out, f.Object)
	}
	for _, f := range snap.Agent.Sessions {
		out = append(out, f.Object)
	}
	for _, f := range snap.Train.Entries {
		out = append(out, f.Object)
	}
	for _, f := range snap.Train.Segments {
		out = append(out, f.Object)
	}
	return out
}

// waitingUnits lists the units of snap that wait for something.
func waitingUnits(snap Snapshot, waits map[Object][]WaitFact) []Object {
	var out []Object
	for _, f := range snap.Flow.Items {
		if f.Kind == ItemUnit && len(waits[f.Object]) > 0 {
			out = append(out, f.Object)
		}
	}
	return out
}

// bruteForceCycles finds the cycles by searching paths over the objects
// themselves, without the wait graph. A state is an object and whether it was
// entered through an owner-unit edge; with ownEntryRule such a state does not
// take its own-entry edges. The states on a cycle are those reachable from
// one of starts that reach themselves, and a cycle is a class of them that
// reach each other. It returns the cycles as describeCycles does and the
// keys of the distinct item sets of the cycles, sorted.
func bruteForceCycles(snap Snapshot, waits map[Object][]WaitFact, starts []Object, ownEntryRule bool) ([]string, []CauseKey) {
	type state struct {
		o     Object
		owner bool
	}
	present := map[Object]bool{}
	for o, w := range waits {
		present[o] = len(w) > 0
	}
	for _, o := range snapshotObjects(snap) {
		present[o] = true
	}
	next := func(s state) []state {
		var out []state
		for _, f := range waits[s.o] {
			k := f.Target.Kind
			if !k.IsEdge() || !present[f.Target.Object] || (ownEntryRule && s.owner && k == WaitOwnEntry) {
				continue
			}
			out = append(out, state{o: f.Target.Object, owner: k == WaitOwnerUnit})
		}
		return out
	}
	reach := func(starts []state) map[state]bool {
		seen := map[state]bool{}
		queue := slices.Clone(starts)
		for len(queue) > 0 {
			s := queue[0]
			queue = queue[1:]
			for _, n := range next(s) {
				if !seen[n] {
					seen[n] = true
					queue = append(queue, n)
				}
			}
		}
		return seen
	}

	var roots []state
	for _, o := range starts {
		roots = append(roots, state{o: o})
	}
	reachable := reach(roots)
	for _, s := range roots {
		reachable[s] = true
	}
	from := map[state]map[state]bool{}
	var onCycle []state
	for s := range reachable {
		from[s] = reach([]state{s})
		if from[s][s] {
			onCycle = append(onCycle, s)
		}
	}

	var cycles []string
	keys := map[CauseKey]bool{}
	grouped := map[state]bool{}
	for _, s := range onCycle {
		if grouped[s] {
			continue
		}
		var labels []string
		var items []ids.ItemID
		for _, t := range onCycle {
			if t == s || (from[s][t] && from[t][s]) {
				grouped[t] = true
				labels = append(labels, nodeLabel(t.o, t.owner))
				if t.o.Kind == ObjectItem {
					items = append(items, ids.ItemID(t.o.ID))
				}
			}
		}
		slices.Sort(labels)
		cycles = append(cycles, strings.Join(labels, ","))
		if len(items) > 0 {
			k, err := WaitCycleKey(items)
			if err != nil {
				panic(err)
			}
			keys[k] = true
		}
	}
	slices.Sort(cycles)
	sortedKeys := make([]CauseKey, 0, len(keys))
	for k := range keys {
		sortedKeys = append(sortedKeys, k)
	}
	slices.Sort(sortedKeys)
	return cycles, sortedKeys
}

// TestCyclesMatchBruteForce checks on random graphs that the cycles of the
// wait graph, each with its nodes, and the keys of the anomalies equal those
// of a path search from every object of the snapshot that applies the
// own-entry rule itself.
func TestCyclesMatchBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(113, 3))
	var withCycle, withoutItems, ruleMatters, startMatters int
	for round := range 500 {
		snap, waits := randomWaits(r)
		g := testGraph(t, snap, directOf(waits))
		objects := snapshotObjects(snap)
		wantCycles, wantKeys := bruteForceCycles(snap, waits, objects, true)
		if got := describeCycles(g); !slices.Equal(got, wantCycles) {
			t.Fatalf("round %d: cycles\n got %q\nwant %q\nwaits %v", round, got, wantCycles, waits)
		}
		anomalies, err := findCycles(g, snap.Now, nil)
		if err != nil {
			t.Fatalf("round %d: findCycles error: %v", round, err)
		}
		if got := cycleKeys(t, anomalies); !slices.Equal(got, wantKeys) {
			t.Fatalf("round %d: keys\n got %v\nwant %v\nwaits %v", round, got, wantKeys, waits)
		}
		if len(wantCycles) > 0 {
			withCycle++
		}
		if len(wantKeys) < len(wantCycles) {
			withoutItems++
		}
		if c, _ := bruteForceCycles(snap, waits, objects, false); !slices.Equal(c, wantCycles) {
			ruleMatters++
		}
		if c, _ := bruteForceCycles(snap, waits, waitingUnits(snap, waits), true); !slices.Equal(c, wantCycles) {
			startMatters++
		}
	}
	t.Logf("%d rounds with a cycle, %d with one without items, %d where the own-entry rule matters, "+
		"%d with a cycle no waiting unit reaches", withCycle, withoutItems, ruleMatters, startMatters)
	if withCycle < 100 || withoutItems < 10 || ruleMatters < 10 || startMatters < 10 {
		t.Errorf("weak sample: %d rounds with a cycle, %d with one without items, "+
			"%d where the own-entry rule changes the cycles, %d with a cycle no waiting unit reaches",
			withCycle, withoutItems, ruleMatters, startMatters)
	}
}

// TestOwnEntryLoopIsNotACycle checks that a unit that reaches its own entry
// and segment, both pointing back to it, is on no cycle.
func TestOwnEntryLoopIsNotACycle(t *testing.T) {
	u := testObject(ObjectItem, "u")
	e := testObject(ObjectTrainEntry, "e")
	seg := testObject(ObjectMergeSegment, "g")
	answer := WaitFact{Target: WaitTarget{Kind: WaitUserAnswer, Pending: "pending-1"}, Since: testSince}
	waits := map[Object][]WaitFact{
		u:   {waitFor(WaitOwnEntry, e), answer},
		e:   {waitFor(WaitTrainSegment, seg), waitFor(WaitOwnerUnit, u)},
		seg: {waitFor(WaitOwnerUnit, u), waitFor(WaitMergeSegment, seg)},
	}
	g := testGraph(t, unitsSnapshot(u), directOf(waits))
	if _, ok := g.index[waitNodeKey{objectKey: keyOf(u), second: true}]; !ok {
		t.Fatalf("graph %v has no second node of the unit", describeWaitGraph(g))
	}
	if c := describeCycles(g); len(c) != 0 {
		t.Errorf("cycles = %q, want none", c)
	}
	anomalies, err := findCycles(g, testNow, nil)
	if err != nil || len(anomalies) != 0 {
		t.Errorf("findCycles = %v, %v; want no anomaly", anomalies, err)
	}
}

// TestCycleThroughOwnEntryAndAnotherUnit checks that a chain from a unit
// through its own entry and back to it goes on to another unit that waits
// for the first, and that this is one cycle of the two units.
func TestCycleThroughOwnEntryAndAnotherUnit(t *testing.T) {
	a, b := testObject(ObjectItem, "a"), testObject(ObjectItem, "b")
	e := testObject(ObjectTrainEntry, "ea")
	waits := map[Object][]WaitFact{
		a: {waitFor(WaitOwnEntry, e), waitFor(WaitDependency, b)},
		e: {waitFor(WaitOwnerUnit, a)},
		b: {waitFor(WaitDependency, a)},
	}
	g := testGraph(t, unitsSnapshot(a, b), directOf(waits))
	want := []string{"item:a,item:a',item:b,train-entry:ea"}
	if got := describeCycles(g); !slices.Equal(got, want) {
		t.Fatalf("cycles = %q, want %q", got, want)
	}
	anomalies, err := findCycles(g, testNow, nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := WaitCycleKey([]ids.ItemID{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(anomalies) != 1 || anomalies[0].Key != key || len(anomalies[0].Affected) != 2 ||
		anomalies[0].Affected[0].Object != a || anomalies[0].Affected[1].Object != b {
		t.Errorf("anomalies = %+v, want one of key %s listing a and b", anomalies, key)
	}
}

// TestCycleBetweenTasksThroughHolds checks that two tasks whose holds name
// each other are a wait cycle although no unit waits, whether flow or only
// the ledger has a fact of them.
func TestCycleBetweenTasksThroughHolds(t *testing.T) {
	t1, t2 := testObject(ObjectItem, "t1"), testObject(ObjectItem, "t2")
	waits := map[Object][]WaitFact{
		t1: {waitFor(WaitHoldCounterpart, t2)},
		t2: {waitFor(WaitHoldCounterpart, t1)},
	}
	key, err := WaitCycleKey([]ids.ItemID{"t1", "t2"})
	if err != nil {
		t.Fatal(err)
	}
	want := ChaseResult{Cycles: []Anomaly{{
		Key: key, Source: SourceReconcile, Since: testNow,
		Affected: []Affected{
			{Object: t1, Waiting: waits[t1], Since: testSince},
			{Object: t2, Waiting: waits[t2], Since: testSince},
		},
	}}}
	for _, tc := range []struct {
		name string
		snap Snapshot
	}{
		{"flow", Snapshot{Now: testNow, Flow: FlowFacts{Items: []FlowItem{
			{Object: t1, Kind: ItemTask}, {Object: t2, Kind: ItemTask},
		}}}},
		{"ledger", Snapshot{Now: testNow, Ledger: LedgerFacts{Open: []OpenItemFact{{Object: t1}, {Object: t2}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Chase(tc.snap, directOf(waits), nil)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("Chase = %+v, %v\nwant %+v", got, err, want)
			}
		})
	}
}

// TestCycleAnomalyListsEveryItem checks the anomaly of a cycle of 60 items
// field by field, that fact order does not change it, and that an item
// identifier the key cannot take gives an error and no anomaly.
func TestCycleAnomalyListsEveryItem(t *testing.T) {
	const n = 60
	items := make([]Object, n)
	itemIDs := make([]ids.ItemID, n)
	for i := range items {
		items[i] = testObject(ObjectItem, fmt.Sprintf("i%02d", i))
		itemIDs[i] = ids.ItemID(items[i].ID)
	}
	waits := map[Object][]WaitFact{}
	var affected []Affected
	for i, o := range items {
		dep := waitFor(WaitDependency, items[(i+1)%n])
		dep.Since = testSince.Add(time.Duration(i) * time.Minute)
		hold := WaitFact{Target: WaitTarget{Kind: WaitHoldOpen}, Since: dep.Since.Add(-30 * time.Second)}
		waits[o] = []WaitFact{hold, dep}
		affected = append(affected, Affected{Object: o, Waiting: []WaitFact{dep, hold}, Since: hold.Since})
	}
	key, err := WaitCycleKey(itemIDs)
	if err != nil {
		t.Fatal(err)
	}
	want := []Anomaly{{Key: key, Source: SourceReconcile, Affected: affected, Since: testNow}}

	snap := unitsSnapshot(items...)
	got, err := findCycles(testGraph(t, snap, directOf(waits)), snap.Now, nil)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("findCycles = %+v, %v\nwant %+v", got, err, want)
	}
	r := rand.New(rand.NewPCG(60, 0))
	for range 5 {
		s := snap
		s.Flow.Items = shuffled(r, snap.Flow.Items)
		got, err = findCycles(testGraph(t, s, func(o Object) []WaitFact {
			return shuffled(r, waits[o])
		}), s.Now, nil)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("shuffled facts give %+v, %v", got, err)
		}
	}

	bad := testObject(ObjectItem, "b,c")
	waits = map[Object][]WaitFact{
		items[0]: {waitFor(WaitDependency, bad)},
		bad:      {waitFor(WaitDependency, items[0])},
	}
	got, err = findCycles(testGraph(t, unitsSnapshot(items[0]), directOf(waits)), testNow, nil)
	if !errors.Is(err, ErrInvalidCauseKey) || got != nil {
		t.Errorf("findCycles with item %q = %v, %v; want ErrInvalidCauseKey and no anomaly", bad.ID, got, err)
	}
}

// TestCycleAffectedSinceSkipsZero checks that an affected item's Since is the
// earliest of its waits' times that are not zero, and zero only when all are.
func TestCycleAffectedSinceSkipsZero(t *testing.T) {
	a, b := testObject(ObjectItem, "a"), testObject(ObjectItem, "b")
	unknown := waitFor(WaitDependency, b)
	unknown.Since = time.Time{}
	later := WaitFact{Target: WaitTarget{Kind: WaitHoldOpen}, Since: testSince.Add(2 * time.Minute)}
	earlier := WaitFact{Target: WaitTarget{Kind: WaitUserPause}, Since: testSince.Add(time.Minute)}
	back := waitFor(WaitDependency, a)
	back.Since = time.Time{}
	waits := map[Object][]WaitFact{a: {unknown, later, earlier}, b: {back}}
	got, err := findCycles(testGraph(t, unitsSnapshot(a, b), directOf(waits)), testNow, nil)
	if err != nil || len(got) != 1 || len(got[0].Affected) != 2 {
		t.Fatalf("findCycles = %+v, %v; want one anomaly of two items", got, err)
	}
	if s := got[0].Affected[0].Since; !s.Equal(earlier.Since) {
		t.Errorf("a: Since %v, want %v", s, earlier.Since)
	}
	if s := got[0].Affected[1].Since; !s.IsZero() {
		t.Errorf("b: Since %v, want zero", s)
	}
}

// TestCycleSkippedWhenExempt checks that a cycle with an exempt item gives no
// anomaly, that an exempt item off the cycle does not matter, and that only
// items are asked about.
func TestCycleSkippedWhenExempt(t *testing.T) {
	a, b, c := testObject(ObjectItem, "a"), testObject(ObjectItem, "b"), testObject(ObjectItem, "c")
	s := testObject(ObjectSession, "s")
	waits := map[Object][]WaitFact{
		a: {waitFor(WaitDependency, b), waitFor(WaitDependency, c)},
		b: {waitFor(WaitSessionQueue, s)},
		s: {waitFor(WaitHoldCounterpart, a)},
		c: {{Target: WaitTarget{Kind: WaitHoldOpen}, Since: testSince}},
	}
	g := testGraph(t, unitsSnapshot(a), directOf(waits))
	for _, tc := range []struct {
		exempt Object
		want   int
	}{{Object{}, 1}, {a, 0}, {b, 0}, {c, 1}, {s, 1}} {
		var asked []Object
		got, err := findCycles(g, testNow, func(o Object) bool {
			asked = append(asked, o)
			return o == tc.exempt
		})
		if err != nil || len(got) != tc.want {
			t.Errorf("exempt %v: %d anomalies, error %v; want %d", tc.exempt, len(got), err, tc.want)
		}
		for _, o := range asked {
			if o.Kind != ObjectItem {
				t.Errorf("exempt %v: asked about %v, which is not an item", tc.exempt, o)
			}
		}
	}
	if got, err := findCycles(g, testNow, nil); err != nil || len(got) != 1 {
		t.Errorf("nil exempt: %d anomalies, error %v; want 1", len(got), err)
	}
}

// TestCycleWithoutItemsIsNotAnAnomaly checks that cycles of sessions or of
// merge segments alone are found but give no anomaly.
func TestCycleWithoutItemsIsNotAnAnomaly(t *testing.T) {
	u := testObject(ObjectItem, "u")
	s1, s2 := testObject(ObjectSession, "s1"), testObject(ObjectSession, "s2")
	e := testObject(ObjectTrainEntry, "e")
	seg := testObject(ObjectMergeSegment, "g")
	waits := map[Object][]WaitFact{
		u:   {waitFor(WaitSessionQueue, s1), waitFor(WaitOwnEntry, e)},
		s1:  {waitFor(WaitSessionQueue, s2)},
		s2:  {waitFor(WaitSessionQueue, s1)},
		e:   {waitFor(WaitTrainSegment, seg)},
		seg: {waitFor(WaitTrainSegment, seg)},
	}
	g := testGraph(t, unitsSnapshot(u), directOf(waits))
	want := []string{"merge-segment:g", "session:s1,session:s2"}
	if got := describeCycles(g); !slices.Equal(got, want) {
		t.Fatalf("cycles = %q, want %q", got, want)
	}
	anomalies, err := findCycles(g, testNow, nil)
	if err != nil || len(anomalies) != 0 {
		t.Errorf("findCycles = %v, %v; want no anomaly", anomalies, err)
	}
}
