package records_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/plans"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// dispatcherLedger is a project with a unit of task-a, whose plan a batch
// holds, and an in-flight unit of task-b.
func dispatcherLedger() ledgerItems {
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{
			"unit-a": unitValues("unit-a", "task-a", project, port.StatusRegistered),
			"unit-b": unitValues("unit-b", "task-b", project, port.StatusStarted),
		},
		tasks: map[ids.ItemID]port.TaskValues{
			"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusRegistered)),
			"task-b": taskValues("task-b", project, info("unit-b", "task-b", port.StatusStarted)),
		},
	}
	l.open = []port.ItemInfo{
		info("unit-a", "task-a", port.StatusRegistered), info("unit-b", "task-b", port.StatusStarted),
		taskInfo("task-a", port.StatusStarted), taskInfo("task-b", port.StatusStarted),
	}
	return l
}

// TestLoadDispatcherScopeHoldsOpenUnits checks that a load whose scope
// includes the dispatcher holds every open unit of the project, in other
// tasks too, as the dispatcher queue's check for a unit alone reads them.
func TestLoadDispatcherScopeHoldsOpenUnits(t *testing.T) {
	r := open(t)
	s := r.load(dispatcherLedger(), agentRuns(), core.Scope{Dispatcher: true})
	sameJSON(t, "units", slices.Sorted(maps.Keys(s.Units)), []ids.ItemID{"unit-a", "unit-b"})
}

// TestLoadDispatcherScopeLeavesCallerUnits checks that a load whose scope
// includes the dispatcher adds the open units to a copy of the scope's
// units, not into spare room of the caller's array.
func TestLoadDispatcherScopeLeavesCallerUnits(t *testing.T) {
	r := open(t)
	units := make([]ids.ItemID, 1, 4)
	units[0] = "unit-a"
	r.load(dispatcherLedger(), agentRuns(), core.Scope{Dispatcher: true, Units: units})
	sameJSON(t, "the caller's array", units[:cap(units)], []ids.ItemID{"unit-a", "", "", ""})
}

// TestDispatcherScopeSnapshotCollates checks that with the snapshot of a
// dispatcher scope, the queue sends the batch of a unit to collation when the
// project has an in-flight unit in another task, and does not apply it
// directly.
func TestDispatcherScopeSnapshotCollates(t *testing.T) {
	r := open(t)
	batch := core.Batch{Task: "task-a", Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: "unit-a", Version: 1}}}
	r.apply(at(1), core.BatchWrite{Batch: batch})
	s := r.load(dispatcherLedger(), agentRuns(), core.Scope{Dispatcher: true})

	var rules core.Rules
	if err := plans.Register(&rules); err != nil {
		t.Fatalf("Register: %v", err)
	}
	n, ok, err := rules.NextStep(s, core.ObjectRef{Kind: core.ObjectProject})
	if err != nil || !ok {
		t.Fatalf("NextStep = %v, %v, %v, want a step", n, ok, err)
	}
	var stages []flow.BatchStage
	for _, w := range n.Flow {
		if b, ok := w.(core.BatchWrite); ok {
			stages = append(stages, b.Batch.Stage)
		}
	}
	sameJSON(t, "stages of the batch writes", stages, []flow.BatchStage{flow.BatchCollating})
	if len(n.Ledger) != 0 {
		t.Errorf("ledger writes %v, want none: the batch must not take effect", n.Ledger)
	}
}
