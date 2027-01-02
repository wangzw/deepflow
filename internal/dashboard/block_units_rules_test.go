package dashboard

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func rulesUnit(id string, stage Stage, deps ...Dependency) Unit {
	return Unit{ID: ids.ItemID(id), Stage: stage, Dependencies: deps}
}

func rulesDep(on string, limit DependencyLimit, met bool) Dependency {
	return Dependency{Kind: DependencyKindDependency, On: ItemLabel{ID: ids.ItemID(on), Kind: ItemUnit}, Limits: limit, Met: met}
}

// TestUnitStepsToStart checks the step count of queued units: chains, the
// dependencies that do not count, cycles and a layered graph that would take
// exponential time without memoisation.
func TestUnitStepsToStart(t *testing.T) {
	t.Run("chain and plain cases", func(t *testing.T) {
		units := []Unit{
			rulesUnit("1", StageInProgress),
			rulesUnit("2", StageQueued),
			rulesUnit("3", StageQueued, rulesDep("1", LimitStart, false)),
			rulesUnit("4", StageQueued, rulesDep("3", LimitPlan, false)),
			rulesUnit("5", StageQueued, rulesDep("4", LimitStart, false)),
			rulesUnit("6", StageQueued, rulesDep("1", LimitStart, true), rulesDep("1", LimitBoard, false)),
			rulesUnit("7", StageQueued,
				Dependency{Kind: DependencyKindDependency, On: ItemLabel{ID: "90", Kind: ItemTask}, Limits: LimitStart},
				rulesDep("404", LimitStart, false)),
			rulesUnit("8", StageReady, rulesDep("3", LimitStart, false)),
		}
		want := map[ids.ItemID]int{"2": 0, "3": 1, "4": 2, "5": 3, "6": 0, "7": 1}
		got := stepsToStart(units)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("stepsToStart = %v, want %v", got, want)
		}
	})
	t.Run("waiting for a unit that is not queued counts zero beyond it", func(t *testing.T) {
		units := []Unit{
			rulesUnit("1", StageInProgress, rulesDep("2", LimitStart, false)),
			rulesUnit("2", StageQueued, rulesDep("1", LimitStart, false)),
		}
		if got := stepsToStart(units); !reflect.DeepEqual(got, map[ids.ItemID]int{"2": 1}) {
			t.Fatalf("stepsToStart = %v", got)
		}
	})
	t.Run("cycle terminates", func(t *testing.T) {
		units := []Unit{
			rulesUnit("1", StageQueued, rulesDep("2", LimitStart, false)),
			rulesUnit("2", StageQueued, rulesDep("1", LimitStart, false)),
		}
		got := stepsToStart(units)
		if len(got) != 2 || got["1"] < 1 || got["2"] < 1 {
			t.Fatalf("stepsToStart = %v, want both units counted", got)
		}
	})
	t.Run("layered graph", func(t *testing.T) {
		const layers = 40
		var units []Unit
		for l := range layers {
			for k := range 2 {
				var deps []Dependency
				if l > 0 {
					for j := range 2 {
						deps = append(deps, rulesDep(fmt.Sprintf("%d", (l-1)*2+j+1), LimitStart, false))
					}
				}
				units = append(units, rulesUnit(fmt.Sprintf("%d", l*2+k+1), StageQueued, deps...))
			}
		}
		got := stepsToStart(units)
		for l := range layers {
			if n := got[ids.ItemID(fmt.Sprintf("%d", l*2+1))]; n != l {
				t.Fatalf("layer %d has %d steps, want %d", l, n, l)
			}
		}
	})
}

// TestUnitAttention checks every mark alone and together, the fixed order,
// that an ended unit has none and that the result is never nil.
func TestUnitAttention(t *testing.T) {
	hold := Hold{Kind: HoldUserPause}
	limit := Hold{Kind: HoldIterationLimit}
	tests := []struct {
		name   string
		status UnitStatus
		holds  []Hold
		rework bool
		want   []Attention
	}{
		{"none", StatusImplementing, nil, false, []Attention{}},
		{"held", StatusToStart, []Hold{hold}, false, []Attention{AttentionHeld}},
		{"held on the train", StatusOnTrain, []Hold{hold}, false, []Attention{AttentionHeld}},
		{"rework", StatusInReview, nil, true, []Attention{AttentionRework}},
		{"boarding problem", StatusBoardingProblem, nil, false, []Attention{AttentionBoardingProblem}},
		{"iteration limit", StatusInReview, []Hold{limit}, false, []Attention{AttentionHeld, AttentionIterationLimit}},
		{
			"all", StatusBoardingProblem,
			[]Hold{limit, hold},
			true,
			[]Attention{AttentionHeld, AttentionRework, AttentionBoardingProblem, AttentionIterationLimit},
		},
		{"ended", StatusEnded, []Hold{limit}, true, []Attention{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := attentionOf(tt.status, tt.holds, tt.rework)
			if got == nil || !slices.Equal(got, tt.want) {
				t.Fatalf("attentionOf = %#v, want %#v", got, tt.want)
			}
		})
	}
}

// TestUnitWaitingEnd checks that the earliest end wins, that ties go by kind
// and object id, that an end without since loses and that no end gives nil.
func TestUnitWaitingEnd(t *testing.T) {
	at := func(h int) *time.Time {
		v := time.Date(2027, 1, 1, h, 0, 0, 0, time.UTC)
		return &v
	}
	end := func(kind WaitKind, obj string, since *time.Time) Wait {
		return Wait{Kind: kind, Object: &ObjectLabel{ID: obj}, Since: since}
	}
	if got := waitingEnd(nil); got != nil {
		t.Fatalf("waitingEnd(nil) = %v", got)
	}
	tests := []struct {
		name string
		ends []Wait
		want Wait
	}{
		{"earliest since", []Wait{end(WaitItem, "a", at(9)), end(WaitItem, "b", at(7)), end(WaitItem, "c", at(8))}, end(WaitItem, "b", at(7))},
		{"equal since by kind", []Wait{end(WaitSegment, "a", at(7)), end(WaitItem, "z", at(7))}, end(WaitItem, "z", at(7))},
		{"equal since and kind by id", []Wait{end(WaitItem, "b", at(7)), end(WaitItem, "a", at(7))}, end(WaitItem, "a", at(7))},
		{"without since loses", []Wait{end(WaitItem, "a", nil), end(WaitSegment, "z", at(9))}, end(WaitSegment, "z", at(9))},
		{"none has since", []Wait{end(WaitSegment, "a", nil), end(WaitItem, "b", nil)}, end(WaitItem, "b", nil)},
		{"no object", []Wait{{Kind: WaitOther}, end(WaitOther, "a", nil)}, Wait{Kind: WaitOther}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := waitingEnd(tt.ends)
			if got == nil || !reflect.DeepEqual(*got, tt.want) {
				t.Fatalf("waitingEnd = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestUnitOrder checks the three tiers of the block order and the numeric id
// tie break, and that every permutation of the set sorts the same.
func TestUnitOrder(t *testing.T) {
	at := func(h int) time.Time { return time.Date(2027, 1, 1, h, 0, 0, 0, time.UTC) }
	ended := func(id string, h int) Unit {
		k, e := EndLanded, at(h)
		return Unit{ID: ids.ItemID(id), Ended: &k, EndedAt: &e, StatusSince: at(h)}
	}
	open := func(id string, since int, marks ...Attention) Unit {
		return Unit{ID: ids.ItemID(id), StatusSince: at(since), Attention: marks}
	}
	want := []ids.ItemID{"30", "31", "5", "9", "10", "40", "8", "11"}
	set := []Unit{
		open("30", 9, AttentionHeld), open("31", 9, AttentionRework),
		open("5", 3), open("9", 6), open("10", 6),
		ended("40", 12), ended("11", 10), ended("8", 10),
	}
	var perms func(k int, s []Unit)
	count := 0
	perms = func(k int, s []Unit) {
		if k == len(s) {
			sorted := slices.Clone(s)
			slices.SortFunc(sorted, unitCompare)
			got := make([]ids.ItemID, len(sorted))
			for i, u := range sorted {
				got[i] = u.ID
			}
			if !slices.Equal(got, want) {
				t.Fatalf("order = %v, want %v", got, want)
			}
			count++
			return
		}
		for i := k; i < len(s); i++ {
			s[k], s[i] = s[i], s[k]
			perms(k+1, s)
			s[k], s[i] = s[i], s[k]
		}
	}
	perms(0, set)
	if count != 40320 {
		t.Fatalf("permutations = %d", count)
	}
	if !unitLess(open("5", 3), open("9", 6)) || unitLess(open("9", 6), open("5", 3)) {
		t.Fatal("unitLess disagrees with unitCompare")
	}
}

// TestUnitStepsToStartTaskDependency checks that a queued unit that waits
// only for a task counts one step, as a unit that waits for a unit that has
// nothing to wait for does.
func TestUnitStepsToStartTaskDependency(t *testing.T) {
	onTask := Dependency{Kind: DependencyKindDependency, On: ItemLabel{ID: "90", Kind: ItemTask}, Limits: LimitStart}
	units := []Unit{rulesUnit("1", StageQueued, onTask)}
	if got, want := stepsToStart(units), map[ids.ItemID]int{"1": 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stepsToStart = %v, want %v", got, want)
	}
	met := onTask
	met.Met = true
	if got, want := stepsToStart([]Unit{rulesUnit("1", StageQueued, met)}), map[ids.ItemID]int{"1": 0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stepsToStart with the task met = %v, want %v", got, want)
	}
}
