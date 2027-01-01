package adapters

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
)

func sorted(items []ids.ItemID) []string {
	out := make([]string, len(items))
	for i, id := range items {
		out[i] = string(id)
	}
	slices.Sort(out)
	return out
}

func TestRulesEnded(t *testing.T) {
	b := newTestBook().task(taskA).task(taskB).event(taskB, ledger.EventCompleted, ledger.Completed{}).
		task(taskC).event(taskC, ledger.EventCancelled, ledger.Cancelled{}).b
	var r Rules
	for item, want := range map[ids.ItemID]bool{taskA: false, taskB: true, taskC: true} {
		got, err := r.Ended(b, item)
		if err != nil || got != want {
			t.Errorf("Ended(%s) = %v, %v; want %v, nil", item, got, err, want)
		}
	}
	_, err := r.Ended(b, "task-absent")
	_, wantErr := derive.Status(b, "task-absent")
	if err == nil || wantErr == nil || err.Error() != wantErr.Error() || !errors.Is(err, derive.ErrIncomplete) {
		t.Errorf("Ended(absent) error = %v, want %v", err, wantErr)
	}
}

func TestRulesStatusEvent(t *testing.T) {
	b := newTestBook().task(taskA).event(taskA, ledger.EventStarted, ledger.Started{}).b
	var r Rules
	got, ok, err := r.StatusEvent(b, taskA)
	want, wantOK, wantErr := derive.StatusEvent(b, taskA)
	if err != nil || wantErr != nil || !ok || !wantOK || got.Kind != ledger.EventStarted || !reflect.DeepEqual(got, want) {
		t.Errorf("StatusEvent = %+v, %v, %v; want %+v, %v, %v", got, ok, err, want, wantOK, wantErr)
	}
	if _, _, err := r.StatusEvent(b, "task-absent"); !errors.Is(err, derive.ErrIncomplete) {
		t.Errorf("StatusEvent(absent) error = %v, want one wrapping derive.ErrIncomplete", err)
	}
}

func TestRulesPlanVersionState(t *testing.T) {
	tb := newTestBook().task(taskA).unit(unitU, taskA).
		event(unitU, ledger.EventPlanRegistered, ledger.PlanRegistered{Version: 1}).
		event(unitU, ledger.EventPlanRegistered, ledger.PlanRegistered{Version: 2})
	tb.b.PlanVersions[unitU] = []ledger.PlanVersionRecord{
		{Item: unitU, Version: 1, RegisteredAt: testAt, RegisteredBy: testEngine},
		{Item: unitU, Version: 2, RegisteredAt: testAt.Add(time.Hour), RegisteredBy: testEngine},
	}
	b := tb.b
	plans, err := derive.Plans(b, unitU)
	if err != nil || len(plans.Versions) != 2 {
		t.Fatalf("derive.Plans = %+v, %v; want two versions", plans, err)
	}
	var r Rules
	for _, v := range plans.Versions {
		got, ok, err := r.PlanVersionState(b, unitU, v.Version)
		if err != nil || !ok || got != v.State || got == "" {
			t.Errorf("PlanVersionState(%d) = %q, %v, %v; want %q, true, nil", v.Version, got, ok, err, v.State)
		}
	}
	if got, ok, err := r.PlanVersionState(b, unitU, 9); err != nil || ok || got != "" {
		t.Errorf("PlanVersionState(9) = %q, %v, %v; want empty, false, nil", got, ok, err)
	}

	events := b.Events[unitU]
	events[1].Deleted = &ledger.Deletion{At: testAt.Add(2 * time.Hour), By: testEngine, Reason: "wrong"}
	if got, ok, err := r.PlanVersionState(b, unitU, 1); err != nil || ok || got != "" {
		t.Errorf("PlanVersionState of a deleted version = %q, %v, %v; want empty, false, nil", got, ok, err)
	}
	if _, _, err := r.PlanVersionState(b, "unit-absent", 1); !errors.Is(err, derive.ErrIncomplete) {
		t.Errorf("PlanVersionState(absent) error = %v, want one wrapping derive.ErrIncomplete", err)
	}
}

func unitBook(units ...ids.ItemID) *testBook {
	tb := newTestBook().task(taskA)
	for _, u := range units {
		tb.unit(u, taskA)
	}
	return tb
}

func newUnit(id, task ids.ItemID) ledger.ItemRecord {
	return ledger.ItemRecord{
		ID: id, Kind: ledger.ItemUnit, Project: testProject, Parent: task, Title: "title of " + string(id),
		CreatedAt: testAt, CreatedBy: testEngine, Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	}
}

func TestRulesCheckCycleOpenItems(t *testing.T) {
	var r Rules
	var cycleErr *ledger.CycleError

	t.Run("nil Book with new items in a cycle", func(t *testing.T) {
		items := []ledger.ItemRecord{newUnit("unit-x", taskA), newUnit("unit-y", taskA)}
		err := r.CheckCycle(nil, items, []ledger.ConstraintKey{dependency("unit-x", "unit-y"), dependency("unit-y", "unit-x")}, nil)
		if !errors.As(err, &cycleErr) {
			t.Errorf("error = %v, want *ledger.CycleError", err)
		}
	})
	t.Run("nil Book without a cycle", func(t *testing.T) {
		items := []ledger.ItemRecord{newUnit("unit-x", taskA), newUnit("unit-y", taskA)}
		if err := r.CheckCycle(nil, items, []ledger.ConstraintKey{dependency("unit-x", "unit-y")}, nil); err != nil {
			t.Errorf("error = %v, want nil", err)
		}
	})
	t.Run("open cycle", func(t *testing.T) {
		b := unitBook(unitA, unitB).depends(unitA, unitB).b
		err := r.CheckCycle(b, nil, []ledger.ConstraintKey{dependency(unitB, unitA)}, nil)
		if !errors.As(err, &cycleErr) || !reflect.DeepEqual(sorted(cycleErr.Items), []string{"unit-a", "unit-b"}) {
			t.Errorf("error = %v, want *ledger.CycleError naming unit-a and unit-b", err)
		}
	})
	t.Run("removed constraint takes no part", func(t *testing.T) {
		b := unitBook(unitA, unitB).depends(unitA, unitB).b
		err := r.CheckCycle(b, nil, []ledger.ConstraintKey{dependency(unitB, unitA)}, []ledger.ConstraintKey{dependency(unitA, unitB)})
		if err != nil {
			t.Errorf("error = %v, want nil", err)
		}
	})
	t.Run("ended item is not open", func(t *testing.T) {
		b := unitBook(unitA, unitB).event(unitB, ledger.EventCompleted, ledger.Completed{}).depends(unitA, unitB).b
		if err := r.CheckCycle(b, nil, []ledger.ConstraintKey{dependency(unitB, unitA)}, nil); err != nil {
			t.Errorf("error = %v, want nil", err)
		}
	})
	t.Run("item the Book does not hold is not open", func(t *testing.T) {
		b := unitBook(unitA).depends(unitA, "unit-absent").b
		err := r.CheckCycle(b, nil, []ledger.ConstraintKey{dependency("unit-absent", unitA)}, nil)
		if errors.As(err, &cycleErr) {
			t.Errorf("error = %v, want no cycle through an absent item", err)
		}
	})
}

func TestRulesCheckCycleStatusErrorFirst(t *testing.T) {
	b := unitBook(unitA, unitB).depends(unitA, unitB).b
	b.Items[unitC] = newUnit(unitC, taskA)
	b.Constraints = append(b.Constraints, ledger.ConstraintRecord{Key: dependency(unitC, unitA), RegisteredAt: testAt})
	_, wantErr := derive.Status(b, unitC)
	if wantErr == nil {
		t.Fatal("derive.Status of an item without events gave no error")
	}
	var r Rules
	err := r.CheckCycle(b, nil, []ledger.ConstraintKey{dependency(unitB, unitA)}, nil)
	var cycleErr *ledger.CycleError
	if errors.As(err, &cycleErr) || err == nil || err.Error() != wantErr.Error() {
		t.Errorf("error = %v, want the status error %v rather than the cycle", err, wantErr)
	}
}
