package reconcile

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// walkAll runs walkToEnds on snap with the given waits, fails unless the
// same facts in another order give an equal result, the units are sorted by
// id and every end has a valid kind and class, and returns the waiting units
// by unit id and the dead ends.
func walkAll(t *testing.T, snap Snapshot, waits map[Object][]WaitFact) (map[string]WaitingUnit, []DeadEnd) {
	t.Helper()
	units, dead := walkToEnds(testGraph(t, snap, directOf(waits)))

	r := rand.New(rand.NewPCG(4, 13))
	mixed := snap
	mixed.Flow.Items = shuffled(r, snap.Flow.Items)
	mixed.Agent.Sessions = shuffled(r, snap.Agent.Sessions)
	mixedWaits := map[Object][]WaitFact{}
	for _, o := range slices.SortedFunc(maps.Keys(waits), compareObjects) {
		mixedWaits[o] = shuffled(r, waits[o])
	}
	mixedUnits, mixedDead := walkToEnds(testGraph(t, mixed, directOf(mixedWaits)))
	if !reflect.DeepEqual(units, mixedUnits) || !reflect.DeepEqual(dead, mixedDead) {
		t.Fatalf("fact order changed the walk:\n%+v %+v\n%+v %+v", units, dead, mixedUnits, mixedDead)
	}

	byID := map[string]WaitingUnit{}
	for i, u := range units {
		if i > 0 && units[i-1].Unit.ID >= u.Unit.ID {
			t.Fatalf("units not sorted by id: %s before %s", units[i-1].Unit.ID, u.Unit.ID)
		}
		for _, e := range u.Ends {
			if !e.Kind.Valid() || !e.Class.Valid() {
				t.Fatalf("unit %s has an end of kind %s and class %s", u.Unit.ID, e.Kind, e.Class)
			}
		}
		byID[u.Unit.ID] = u
	}
	return byID, dead
}

func checkUnit(t *testing.T, units map[string]WaitingUnit, id string, ends []End, via ...ids.ItemID) {
	t.Helper()
	u, ok := units[id]
	if !ok {
		t.Fatalf("unit %s not walked", id)
	}
	if !reflect.DeepEqual(u.Ends, ends) {
		t.Errorf("unit %s ends:\n got %+v\nwant %+v", id, u.Ends, ends)
	}
	if !reflect.DeepEqual(u.Via, via) {
		t.Errorf("unit %s via %v, want %v", id, u.Via, via)
	}
}

func testEnd(class EndClass, kind EndKind, o Object) End {
	return End{Class: class, Kind: kind, Object: o, Since: testSince}
}

// TestWalkToEnds checks the ends and the items passed through for a chain to
// a pending item, a unit waiting for several things, a shared sub-chain, a
// stall record, and the way back from a unit's own train entry.
func TestWalkToEnds(t *testing.T) {
	item := func(id string) Object { return testObject(ObjectItem, id) }

	t.Run("design example", func(t *testing.T) {
		u, i17 := item("u"), item("17")
		answer := WaitFact{Target: WaitTarget{Kind: WaitUserAnswer, Pending: "3"}, Since: testSince}
		waits := map[Object][]WaitFact{
			u:   {waitFor(WaitDependency, i17)},
			i17: {answer},
		}
		units, dead := walkAll(t, unitsSnapshot(u, i17), waits)
		want := []End{{Class: Indefinite, Kind: EndUserAnswer, Pending: "3", Since: testSince}}
		checkUnit(t, units, "u", want, "17")
		checkUnit(t, units, "17", want)
		if !reflect.DeepEqual(units["u"].Direct, waits[u]) {
			t.Errorf("direct %+v, want %+v", units["u"].Direct, waits[u])
		}
		if dead != nil {
			t.Errorf("dead ends %+v", dead)
		}
	})

	t.Run("three things", func(t *testing.T) {
		u, y, run := item("u"), item("y"), testObject(ObjectRun, "r")
		resume := testNow.Add(2 * time.Hour)
		waits := map[Object][]WaitFact{
			u: {waitFor(WaitUserPause, Object{}), waitFor(WaitRun, run), waitFor(WaitDependency, y)},
			y: {{Target: WaitTarget{Kind: WaitTimedResume, Until: resume}, Since: testSince}},
		}
		units, _ := walkAll(t, unitsSnapshot(u), waits)
		timed := testEnd(Indefinite, EndTimedResume, Object{})
		timed.Until = resume
		checkUnit(t, units, "u", []End{
			testEnd(Indefinite, EndUserPause, Object{}), timed, testEnd(Progressing, EndRun, run),
		}, "y")
		if direct := slices.SortedFunc(slices.Values(waits[u]), compareWaitFacts); !reflect.DeepEqual(units["u"].Direct, direct) {
			t.Errorf("direct %+v, want %+v", units["u"].Direct, direct)
		}
	})

	t.Run("shared sub-chain", func(t *testing.T) {
		// Every item of a layer waits for both items of the next, so a walk
		// that visited a node once per path would follow 2^60 paths.
		const layers = 60
		u, action := item("u"), testObject(ObjectAction, "x")
		waits := map[Object][]WaitFact{}
		var via []ids.ItemID
		next := []Object{item("a00"), item("b00")}
		for _, o := range next {
			waits[u] = append(waits[u], waitFor(WaitDependency, o))
		}
		for l := range layers {
			layer := next
			next = []Object{item(fmt.Sprintf("a%02d", l+1)), item(fmt.Sprintf("b%02d", l+1))}
			for _, o := range layer {
				via = append(via, ids.ItemID(o.ID))
				for _, n := range next {
					waits[o] = append(waits[o], waitFor(WaitDependency, n))
				}
				if l == layers-1 {
					later := waitFor(WaitAction, action)
					later.Since = testSince.Add(time.Duration(len(via)) * time.Minute)
					waits[o] = []WaitFact{later}
				}
			}
		}
		waits[item(fmt.Sprintf("a%02d", layers-1))][0].Since = testSince
		slices.Sort(via)
		units, _ := walkAll(t, unitsSnapshot(u), waits)
		checkUnit(t, units, "u", []End{testEnd(Progressing, EndAction, action)}, via...)
	})

	t.Run("stall record", func(t *testing.T) {
		u, y, s := item("u"), item("y"), testObject(ObjectSession, "s")
		waits := map[Object][]WaitFact{
			u: {waitFor(WaitDependency, y)},
			y: {waitFor(WaitStallRecord, s)},
			s: {waitFor(WaitRun, testObject(ObjectRun, "r"))},
		}
		units, dead := walkAll(t, unitsSnapshot(u), waits)
		checkUnit(t, units, "u", []End{testEnd(AlreadyAnomaly, EndStallRecord, s)}, "y")
		if dead != nil {
			t.Errorf("dead ends %+v", dead)
		}
	})

	t.Run("own entry and second node", func(t *testing.T) {
		v, w, d, loop, d2 := item("v"), item("w"), item("d"), item("loop"), item("d2")
		ev, ew, e := testObject(ObjectTrainEntry, "ev"), testObject(ObjectTrainEntry, "ew"), testObject(ObjectTrainEntry, "e")
		g := testObject(ObjectMergeSegment, "g")
		waits := map[Object][]WaitFact{
			// v's entry waits for w's segment, which is held on w: from there
			// the walk takes w's rows except the one to w's own entry.
			v:  {waitFor(WaitOwnEntry, ev)},
			ev: {waitFor(WaitTrainSegment, g)},
			g:  {waitFor(WaitOwnerUnit, w)},
			w:  {waitFor(WaitOwnEntry, ew), waitFor(WaitDependency, d)},
			ew: {waitFor(WaitSegmentBuild, ew)},
			d:  {{Target: WaitTarget{Kind: WaitUserAnswer, Pending: "9"}, Since: testSince}},
			// loop's entry is held on loop, whose other row leads to an end.
			loop: {waitFor(WaitOwnEntry, e), waitFor(WaitDependency, d2)},
			e:    {waitFor(WaitOwnerUnit, loop)},
			d2:   {waitFor(WaitHoldOpen, Object{})},
		}
		units, dead := walkAll(t, unitsSnapshot(v, w, loop), waits)
		answer := End{Class: Indefinite, Kind: EndUserAnswer, Pending: "9", Since: testSince}
		checkUnit(t, units, "v", []End{answer}, "d", "w")
		checkUnit(t, units, "w", []End{answer, testEnd(Progressing, EndSegmentBuild, ew)}, "d")
		checkUnit(t, units, "loop", []End{testEnd(Indefinite, EndHoldOpen, Object{})}, "d2")
		if dead != nil {
			t.Errorf("dead ends %+v", dead)
		}
	})
}

// TestWalkEndSinceSkipsZero checks that of the ends that count as one, the one
// kept has the earliest Since that is not zero, and zero only when all are.
func TestWalkEndSinceSkipsZero(t *testing.T) {
	u, y, z := testObject(ObjectItem, "u"), testObject(ObjectItem, "y"), testObject(ObjectItem, "z")
	pause := func(since time.Time) WaitFact {
		return WaitFact{Target: WaitTarget{Kind: WaitUserPause}, Since: since}
	}
	waits := map[Object][]WaitFact{
		u: {pause(time.Time{}), waitFor(WaitDependency, y), waitFor(WaitDependency, z)},
		y: {pause(testSince.Add(time.Minute))},
		z: {pause(testSince)},
	}
	units, _ := walkAll(t, unitsSnapshot(u), waits)
	checkUnit(t, units, "u", []End{testEnd(Indefinite, EndUserPause, Object{})}, "y", "z")

	units, _ = walkAll(t, unitsSnapshot(u), map[Object][]WaitFact{u: {pause(time.Time{})}})
	checkUnit(t, units, "u", []End{{Class: Indefinite, Kind: EndUserPause}})
}

// TestWalkEndOfEveryTargetKind checks that each end target kind gives its end
// kind and class, with the target's object, pending item and instant copied.
func TestWalkEndOfEveryTargetKind(t *testing.T) {
	resume := testNow.Add(3 * time.Hour)
	want := map[WaitTargetKind]End{
		WaitUserAnswer:        {Class: Indefinite, Kind: EndUserAnswer, Pending: "7"},
		WaitHoldOpen:          {Class: Indefinite, Kind: EndHoldOpen},
		WaitUserPause:         {Class: Indefinite, Kind: EndUserPause},
		WaitDispatchStopped:   {Class: Indefinite, Kind: EndDispatchStopped},
		WaitTimedResume:       {Class: Indefinite, Kind: EndTimedResume, Until: resume},
		WaitEngineerQuota:     {Class: Indefinite, Kind: EndEngineerQuota},
		WaitCheckCapacity:     {Class: Indefinite, Kind: EndCheckCapacity},
		WaitTargetBranchFault: {Class: Indefinite, Kind: EndTargetBranchFault},
		WaitRun:               {Class: Progressing, Kind: EndRun, Object: testObject(ObjectRun, "r")},
		WaitAction:            {Class: Progressing, Kind: EndAction, Object: testObject(ObjectAction, "x")},
		WaitSegmentBuild:      {Class: Progressing, Kind: EndSegmentBuild, Object: testObject(ObjectTrainEntry, "e")},
		WaitMergeSegment:      {Class: Progressing, Kind: EndSegmentCheck, Object: testObject(ObjectMergeSegment, "g")},
		WaitStallRecord:       {Class: AlreadyAnomaly, Kind: EndStallRecord, Object: testObject(ObjectSession, "s")},
	}
	u := testObject(ObjectItem, "u")
	ends := 0
	for k := WaitTargetUnknown + 1; k.Valid(); k++ {
		if k.IsEdge() {
			continue
		}
		ends++
		t.Run(k.String(), func(t *testing.T) {
			end, ok := want[k]
			if !ok {
				t.Fatalf("no expected end for %s", k)
			}
			end.Since = testSince.Add(time.Duration(k) * time.Minute)
			fact := WaitFact{
				Target: WaitTarget{Kind: k, Object: end.Object, Pending: end.Pending, Until: end.Until},
				Since:  end.Since,
			}
			units, dead := walkAll(t, unitsSnapshot(u), map[Object][]WaitFact{u: {fact}})
			checkUnit(t, units, "u", []End{end})
			if dead != nil {
				t.Errorf("dead ends %+v", dead)
			}
		})
	}
	if ends != len(want) {
		t.Errorf("%d end target kinds, %d expected ends", ends, len(want))
	}
}

// TestWalkReportsDeadEnds checks the dead ends of each start unit: a session
// with no waits, an edge to an absent item, a branch into a cycle of two
// sessions, and a unit whose own train entry only points back to it.
func TestWalkReportsDeadEnds(t *testing.T) {
	item := func(id string) Object { return testObject(ObjectItem, id) }
	session := func(id string) Object { return testObject(ObjectSession, id) }
	u1, u2, u3, u4, u5, u6 := item("u1"), item("u2"), item("u3"), item("u4"), item("u5"), item("u6")
	s, s1, s2, s3, s4 := session("s"), session("s1"), session("s2"), session("s3"), session("s4")
	ghost, e5, run := item("ghost"), testObject(ObjectTrainEntry, "e5"), testObject(ObjectRun, "r")
	again := waitFor(WaitDependency, ghost)
	again.Since = testSince.Add(time.Minute)
	waits := map[Object][]WaitFact{
		u1: {waitFor(WaitSessionQueue, s)},
		u2: {waitFor(WaitDependency, ghost), again, waitFor(WaitUserPause, Object{})},
		u3: {waitFor(WaitSessionQueue, s2)},
		s1: {waitFor(WaitSessionQueue, s2)},
		s2: {waitFor(WaitSessionQueue, s1)},
		// s3 and s4 wait for each other, but s4 also waits for a run.
		u4: {waitFor(WaitSessionQueue, s3)},
		s3: {waitFor(WaitSessionQueue, s4)},
		s4: {waitFor(WaitSessionQueue, s3), waitFor(WaitRun, run)},
		u5: {waitFor(WaitOwnEntry, e5)},
		e5: {waitFor(WaitOwnerUnit, u5)},
		u6: {waitFor(WaitDependency, u1)},
	}
	snap := unitsSnapshot(u1, u2, u3, u4, u5, u6)
	snap.Agent.Sessions = []SessionFact{{Object: s}}
	units, dead := walkAll(t, snap, waits)

	want := []DeadEnd{
		{Unit: u1, Node: s, Reason: DeadEndNoWaits},
		{Unit: u2, Node: ghost, Reason: DeadEndMissingTarget},
		{Unit: u3, Node: s1, Reason: DeadEndObjectCycle},
		{Unit: u5, Node: u5, Reason: DeadEndNoWaits},
		{Unit: u6, Node: s, Reason: DeadEndNoWaits},
	}
	if !reflect.DeepEqual(dead, want) {
		t.Errorf("dead ends:\n got %+v\nwant %+v", dead, want)
	}
	checkUnit(t, units, "u2", []End{testEnd(Indefinite, EndUserPause, Object{})})
	checkUnit(t, units, "u4", []End{testEnd(Progressing, EndRun, run)})
	checkUnit(t, units, "u6", nil, "u1")

	texts := map[DeadEndReason]string{
		DeadEndReasonUnknown: "unknown", DeadEndNoWaits: "no-waits",
		DeadEndMissingTarget: "missing-target", DeadEndObjectCycle: "object-cycle",
	}
	for r, text := range texts {
		if r.String() != text || r.Valid() != (r != DeadEndReasonUnknown) {
			t.Errorf("reason %d: text %q valid %v", int(r), r.String(), r.Valid())
		}
	}
	if r := DeadEndObjectCycle + 1; r.Valid() || r.String() != "unknown" {
		t.Errorf("reason past the last: text %q valid %v", r.String(), r.Valid())
	}
}
