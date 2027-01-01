package reconcile

import (
	"errors"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// chaseFixture is a snapshot with a cycle of units a and b, a unit c that
// waits for a, a unit d that waits for a pending matter, and a unit f that
// waits only for a session that has no facts.
func chaseFixture() (Snapshot, map[Object][]WaitFact) {
	a, b := testObject(ObjectItem, "a"), testObject(ObjectItem, "b")
	c, d := testObject(ObjectItem, "c"), testObject(ObjectItem, "d")
	f, s := testObject(ObjectItem, "f"), testObject(ObjectSession, "s")
	waits := map[Object][]WaitFact{
		a: {waitFor(WaitDependency, b)},
		b: {waitFor(WaitDependency, a), {Target: WaitTarget{Kind: WaitHoldOpen}, Since: testSince}},
		c: {waitFor(WaitDependency, a)},
		d: {{Target: WaitTarget{Kind: WaitUserAnswer, Pending: "pending-3"}, Since: testSince}},
		f: {waitFor(WaitSessionQueue, s)},
	}
	return unitsSnapshot(a, b, c, d, f), waits
}

// TestChaseResult checks Units, Cycles and DeadEnds of one snapshot, and the
// effect of exempt and of a nil direct.
func TestChaseResult(t *testing.T) {
	snap, waits := chaseFixture()
	a, b := testObject(ObjectItem, "a"), testObject(ObjectItem, "b")
	f, s := testObject(ObjectItem, "f"), testObject(ObjectSession, "s")

	got, err := Chase(snap, directOf(waits), nil)
	if err != nil {
		t.Fatal(err)
	}
	var unitIDs []string
	byID := map[string]WaitingUnit{}
	for _, u := range got.Units {
		unitIDs = append(unitIDs, u.Unit.ID)
		byID[u.Unit.ID] = u
	}
	if want := []string{"a", "b", "c", "d", "f"}; !slices.Equal(unitIDs, want) {
		t.Fatalf("units = %v, want %v", unitIDs, want)
	}
	checkUnit(t, byID, "d", []End{{Class: Indefinite, Kind: EndUserAnswer, Pending: "pending-3", Since: testSince}})
	hold := End{Class: Indefinite, Kind: EndHoldOpen, Since: testSince}
	checkUnit(t, byID, "c", []End{hold}, "a", "b")
	checkUnit(t, byID, "a", []End{hold}, "b")
	checkUnit(t, byID, "b", []End{hold}, "a")

	key, err := WaitCycleKey([]ids.ItemID{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Cycles) != 1 || got.Cycles[0].Key != key || len(got.Cycles[0].Affected) != 2 {
		t.Fatalf("cycles = %+v, want one of key %s", got.Cycles, key)
	}
	if want := []DeadEnd{{Unit: f, Node: s, Reason: DeadEndMissingTarget}}; !reflect.DeepEqual(got.DeadEnds, want) {
		t.Errorf("dead ends = %+v, want %+v", got.DeadEnds, want)
	}

	exempt, err := Chase(snap, directOf(waits), func(o Object) bool { return o == a })
	if err != nil || len(exempt.Cycles) != 0 {
		t.Errorf("exempt a: cycles %+v, error %v; want none", exempt.Cycles, err)
	}
	if !reflect.DeepEqual(exempt.Units, got.Units) {
		t.Errorf("exempt changed the units")
	}
	other, err := Chase(snap, directOf(waits), func(o Object) bool { return o == b })
	if err != nil || len(other.Cycles) != 0 {
		t.Errorf("exempt b: cycles %+v, error %v; want none", other.Cycles, err)
	}

	none, err := Chase(snap, nil, nil)
	if err != nil || len(none.Units) != 0 || len(none.Cycles) != 0 || len(none.DeadEnds) != 0 {
		t.Errorf("nil direct: %+v, %v; want empty result", none, err)
	}

	bad := testObject(ObjectItem, "x,y")
	badWaits := map[Object][]WaitFact{a: {waitFor(WaitDependency, bad)}, bad: {waitFor(WaitDependency, a)}}
	res, err := Chase(unitsSnapshot(a), directOf(badWaits), nil)
	if !errors.Is(err, ErrInvalidCauseKey) || !reflect.DeepEqual(res, ChaseResult{}) {
		t.Errorf("bad key: %+v, %v; want ErrInvalidCauseKey and no result", res, err)
	}
}

// TestChaseDeterministic checks that the same facts in another order give an
// equal result.
func TestChaseDeterministic(t *testing.T) {
	snap, waits := chaseFixture()
	want, err := Chase(snap, directOf(waits), nil)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(113, 5))
	for range 10 {
		s := snap
		s.Flow.Items = shuffled(r, snap.Flow.Items)
		mixed := map[Object][]WaitFact{}
		for _, o := range slices.SortedFunc(maps.Keys(waits), compareObjects) {
			mixed[o] = shuffled(r, waits[o])
		}
		got, err := Chase(s, directOf(mixed), nil)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("shuffled facts give %+v, %v\nwant %+v", got, err, want)
		}
	}
}
