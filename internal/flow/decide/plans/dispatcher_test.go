package plans

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var projectObject = core.ObjectRef{Kind: core.ObjectProject}

// rules returns the rules Register registers with a precondition that
// refuses a paused project and a stop of dispatch.
func rules(t *testing.T) *core.Rules {
	t.Helper()
	var r core.Rules
	if err := Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	err := r.SetPrecondition(func(s *core.Snapshot, o core.ObjectRef, k core.ActionKind) bool {
		return s.ProjectView.PausedSince == nil && core.DispatchAllows(s, o, k)
	})
	if err != nil {
		t.Fatalf("SetPrecondition: %v", err)
	}
	return &r
}

// queueNext returns the next step of the dispatcher queue on s.
func queueNext(t *testing.T, s *core.Snapshot) core.Next {
	t.Helper()
	n, ok, err := rules(t).NextStep(s, projectObject)
	if err != nil {
		t.Fatalf("NextStep: %v", err)
	}
	if !ok {
		return core.Next{}
	}
	return n
}

func failedEvent(unit ids.ItemID, v int, f port.PlanFailure, reason string) port.LedgerWrite {
	return port.RecordEvent{Item: unit, Payload: port.PlanFailed{Version: v, Failure: f, Reason: reason}, By: engine(reasonFailed)}
}

func planCheckFailed(t ids.ItemID, units ...ids.ItemID) core.FlowWrite {
	return core.QueueWrite{Task: t, Entry: core.QueueEntry{Origin: flow.OriginPlanCheckFailed, Units: units, Since: now}}
}

func depth(unit ids.ItemID, d int) core.MemberNote { return core.MemberNote{Unit: unit, Depth: d} }

// batchWrites returns the batch writes among flows.
func batchWrites(flows []core.FlowWrite) []core.BatchWrite {
	var out []core.BatchWrite
	for _, f := range flows {
		if b, ok := f.(core.BatchWrite); ok {
			out = append(out, b)
		}
	}
	return out
}

// entryWrites returns the dispatcher entry writes among flows.
func entryWrites(flows []core.FlowWrite) []core.DispatcherWrite {
	var out []core.DispatcherWrite
	for _, f := range flows {
		if e, ok := f.(core.DispatcherWrite); ok {
			out = append(out, e)
		}
	}
	return out
}

func containsWrite[T any](list []T, w T) bool {
	return slices.ContainsFunc(list, func(x T) bool { return reflect.DeepEqual(x, w) })
}

// TestDispatcherQueueValidates checks that a batch at stage validating that
// breaks a rule fails, every version in it and the interface list's
// through 新版本没有通过.
func TestDispatcherQueueValidates(t *testing.T) {
	missing := "the plan file .workflow/a.md of unit a has no copy: the file does not exist"
	t.Run("reasons", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task)),
			coretest.WithUnit(unitB, flow.UnitImplementing),
			coretest.WithBatch(core.Batch{
				No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)},
				Reasons: []string{missing}, Notes: []core.MemberNote{depth(unitA, 1)},
			}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, []port.LedgerWrite{
			failedEvent(unitA, 1, port.PlanFailureValidation, missing),
		}, []core.FlowWrite{
			planCheckFailed(task, unitA),
			core.BatchWrite{Batch: core.Batch{
				No: 1, Task: task, Stage: flow.BatchFailed, Members: []flow.BatchUnit{member(unitA, 1)},
				Failed: []ids.ItemID{unitA}, Reasons: []string{missing}, Notes: []core.MemberNote{depth(unitA, 1)},
			}},
		})
		if n.Action != nil {
			t.Errorf("action %v, want none", n.Action)
		}
	})
	t.Run("limits", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithProjectView(func(p *core.ProjectView) {
				p.Policy.Sizes = flow.SizeLimits{WorkItemsPerUnit: 2, DependencyDepth: 3}
			}),
			coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Ledger.Units = []port.ItemInfo{
					{ID: unitA, Kind: port.ItemKindUnit, Task: task, Status: port.StatusRegistered},
					{ID: unitB, Kind: port.ItemKindUnit, Task: task, Status: port.StatusRegistered},
					{ID: unitC, Kind: port.ItemKindUnit, Task: task, Status: port.StatusCancelled},
				}
				v.Ledger.Versions = []port.PlanVersion{version(1, port.PlanVersionStatePending, hour(1))}
			}),
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task), func(u *core.UnitView) {
				u.Ledger.OpenWorkItems = []ids.ItemID{"w1", "w2", "w3"}
			}),
			coretest.WithUnit(unitB, flow.UnitPlanPending, coretest.OfTask(task)),
			coretest.WithBatch(core.Batch{
				No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)},
				Notes: []core.MemberNote{depth(unitA, 3), depth(unitB, 4)}, Interfaces: 1,
			}),
		)
		n := queueNext(t, s)
		reasons := []string{
			fmt.Sprintf("unit %s has 3 open work items, more than the limit 2", unitA),
			fmt.Sprintf("the dependency chain of unit %s has 4 levels, more than the limit 3", unitB),
		}
		joined := strings.Join(reasons, "; ")
		wantWrites(t, n.Ledger, nil, []port.LedgerWrite{
			failedEvent(unitA, 1, port.PlanFailureValidation, joined),
			failedEvent(unitB, 1, port.PlanFailureValidation, joined),
			failedEvent(task, 1, port.PlanFailureValidation, joined),
		}, nil)
		bs := batchWrites(n.Flow)
		if len(bs) != 1 || bs[0].Batch.Stage != flow.BatchFailed || !reflect.DeepEqual(bs[0].Batch.Reasons, reasons) ||
			!reflect.DeepEqual(bs[0].Batch.Failed, []ids.ItemID{unitA, unitB}) {
			t.Errorf("batch writes %+v, want batch 1 failed by %q", bs, reasons)
		}
	})
	t.Run("no interface list", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Ledger.Units = []port.ItemInfo{
					{ID: unitA, Kind: port.ItemKindUnit, Task: task, Status: port.StatusRegistered},
					{ID: unitB, Kind: port.ItemKindUnit, Task: task, Status: port.StatusStarted},
				}
			}),
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task)),
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task)),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		)
		n := queueNext(t, s)
		reason := "the task has 2 units and no interface list"
		if bs := batchWrites(n.Flow); len(bs) != 1 || !reflect.DeepEqual(bs[0].Batch.Reasons, []string{reason}) {
			t.Errorf("batch writes %+v, want batch 1 failed by %q", bs, reason)
		}
	})
	t.Run("interface list alone", func(t *testing.T) {
		affected := "the interface list does not state which units it affects"
		s := coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Ledger.Versions = []port.PlanVersion{version(2, port.PlanVersionStatePending, hour(1))}
			}),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Interfaces: 2, Reasons: []string{affected}}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, []port.LedgerWrite{
			failedEvent(task, 2, port.PlanFailureValidation, affected),
		}, []core.FlowWrite{
			planCheckFailed(task),
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchFailed, Interfaces: 2, Reasons: []string{affected}}, Settled: true},
		})
	})
	// A result whose only plan file is missing, or whose new units make a
	// cycle, forms a batch with reasons and no version in it.
	t.Run("reasons without members", func(t *testing.T) {
		cycle := "the dependencies make a cycle through u1, u2"
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitB, flow.UnitImplementing),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Reasons: []string{missing, cycle}}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			planCheckFailed(task),
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchFailed, Reasons: []string{missing, cycle}}, Settled: true},
		})
	})
	t.Run("emptied without reasons", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating}))
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchValidating}, Settled: true},
		})
	})
}

// TestDispatcherQueueTakesEffectWithoutCollation checks that a batch that
// passes takes effect at once when there is nothing to collate it with, and
// otherwise waits in a collation entry.
func TestDispatcherQueueTakesEffectWithoutCollation(t *testing.T) {
	t.Run("one unit alone", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task)),
			coretest.WithUnit(unitB, flow.UnitEnded),
			coretest.WithUnit(unitC, flow.UnitImplementing, coretest.OfProject(coretest.Originator)),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, []port.LedgerWrite{activate(unitA, 1)}, []core.FlowWrite{
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchPassed, Members: []flow.BatchUnit{member(unitA, 1)}}, Settled: true},
		})
	})
	t.Run("interface list with none affected", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Ledger.Versions = []port.PlanVersion{version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(2))}
				v.Ledger.Current = 1
			}),
			coretest.WithUnit(unitB, flow.UnitImplementing),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Interfaces: 2}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, []port.LedgerWrite{
			port.RecordEvent{Item: task, Payload: port.PlanActivated{Version: 2}, By: engine(reasonActivated)},
		}, []core.FlowWrite{
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchPassed, Interfaces: 2}, Settled: true},
		})
	})
	t.Run("collation", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending),
			coretest.WithUnit(unitB, flow.UnitImplementing),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		)
		n := queueNext(t, s)
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}},
			core.DispatcherWrite{Entry: core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: now, Running: true}},
		})
		if n.Action == nil || n.Action.Kind != core.ActionStartDispatcher {
			t.Errorf("action %+v, want the start of a dispatcher session", n.Action)
		}
	})
	t.Run("joins the waiting entry", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now,
			coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &now }),
			coretest.WithUnit(unitA, flow.UnitPlanPending),
			coretest.WithUnit(unitB, flow.UnitPlanPending),
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitB, 1)}}),
			coretest.WithBatch(core.Batch{No: 2, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{member(unitA, 1)}}),
			coretest.WithDispatcherEntry(core.DispatcherEntry{No: 4, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1)}),
		)
		n := queueNext(t, s)
		want := core.DispatcherWrite{Entry: core.DispatcherEntry{No: 4, Kind: flow.DispatcherCollation, Batches: []int64{1, 2}, Since: hour(1)}}
		if es := entryWrites(n.Flow); !reflect.DeepEqual(es, []core.DispatcherWrite{want}) {
			t.Errorf("entry writes %+v, want %+v", es, want)
		}
	})
}

// TestDispatcherQueueRebatches checks that a failed batch whose reasons are
// all handled or moot is formed again from its members' latest valid
// versions and validated.
func TestDispatcherQueueRebatches(t *testing.T) {
	handled := core.MemberNote{Unit: unitA, Depth: 2, Conclusion: kinds.PlanConclusionMissingDependency, Handled: true}
	failedBatch := core.Batch{
		No: 1, Task: task, Stage: flow.BatchFailed, Since: hour(1), Run: run,
		Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1), member(unitC, 1), member(unitD, 1)},
		Failed:  []ids.ItemID{unitA, unitC}, Reasons: []string{"an old reason"},
		Notes: []core.MemberNote{handled, {Unit: unitB, Depth: 1, Conclusion: kinds.PlanConclusionStart}},
	}
	units := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending, versions(version(1, port.PlanVersionStateFailed, hour(1)))),
		coretest.WithUnit(unitB, flow.UnitPlanPending),
		coretest.WithUnit(unitC, flow.UnitEnded),
		coretest.WithUnit(unitD, flow.UnitAwaitingStart),
	}
	t.Run("handled", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(failedBatch))...)
		n := queueNext(t, s)
		want := core.BatchWrite{Batch: core.Batch{
			No: 1, Task: task, Stage: flow.BatchCollating, Since: hour(1), Run: run,
			Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}, Notes: []core.MemberNote{depth(unitA, 2), depth(unitB, 1)},
		}}
		if bs := batchWrites(n.Flow); !reflect.DeepEqual(bs, []core.BatchWrite{want}) {
			t.Errorf("batch writes\n got  %+v\n want %+v", bs, want)
		}
		if len(n.Ledger) > 0 {
			t.Errorf("ledger writes %v, want none", n.Ledger)
		}
	})
	t.Run("a reason not handled", func(t *testing.T) {
		b := failedBatch
		b.Notes = []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionMissingDependency}}
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(b))...)
		if n := queueNext(t, s); len(n.Flow)+len(n.Ledger) > 0 {
			t.Errorf("writes %v %v, want none", n.Ledger, n.Flow)
		}
	})
	t.Run("nothing left", func(t *testing.T) {
		b := failedBatch
		b.Members, b.Failed = []flow.BatchUnit{member(unitC, 1)}, []ids.ItemID{unitC}
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(b))...)
		want := core.BatchWrite{Batch: core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Since: hour(1), Run: run}, Settled: true}
		if bs := batchWrites(queueNext(t, s).Flow); !reflect.DeepEqual(bs, []core.BatchWrite{want}) {
			t.Errorf("batch writes %+v, want %+v", bs, want)
		}
	})
	// After a missing-dependency verdict on a, the members that passed stay
	// in the failed batch until a has left it; once it has, they are formed
	// again instead of waiting for a conclusion nobody gives on them.
	left := core.Batch{
		No: 1, Task: task, Stage: flow.BatchFailed, Since: hour(1), Run: run,
		Members: []flow.BatchUnit{member(unitB, 1)},
		Notes:   []core.MemberNote{{Unit: unitB, Depth: 1, Conclusion: kinds.PlanConclusionStart}},
	}
	reformed := core.BatchWrite{Batch: core.Batch{
		No: 1, Task: task, Stage: flow.BatchCollating, Since: hour(1), Run: run,
		Members: []flow.BatchUnit{member(unitB, 1)}, Notes: []core.MemberNote{depth(unitB, 1)},
	}}
	for _, c := range []struct {
		name string
		a    []coretest.Option
	}{
		{"failing member left with a newer version", []coretest.Option{
			coretest.WithUnit(unitA, flow.UnitPlanPending, versions(
				version(1, port.PlanVersionStateFailed, hour(1)), version(2, port.PlanVersionStatePending, hour(2)))),
			coretest.WithBatch(core.Batch{No: 2, Task: task, Stage: flow.BatchCollating, Since: hour(2), Members: []flow.BatchUnit{member(unitA, 2)}}),
		}},
		{"failing member continued as planned", []coretest.Option{
			coretest.WithUnit(unitA, flow.UnitAwaitingStart),
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := append(c.a, coretest.WithUnit(unitB, flow.UnitPlanPending), coretest.WithBatch(left))
			bs := batchWrites(queueNext(t, coretest.NewSnapshot(project, now, opts...)).Flow)
			if !containsWrite(bs, reformed) {
				t.Errorf("batch writes\n got  %+v\n want among them %+v", bs, reformed)
			}
		})
	}
	// A failing member that was cancelled is no open unit, so a dispatcher
	// scope does not load it; it counts as ended.
	t.Run("failing member not loaded", func(t *testing.T) {
		b := core.Batch{
			No: 1, Task: task, Stage: flow.BatchFailed, Since: hour(1), Run: run,
			Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}, Failed: []ids.ItemID{unitA},
			Notes: []core.MemberNote{
				{Unit: unitA, Conclusion: kinds.PlanConclusionMissingDependency},
				{Unit: unitB, Depth: 1, Conclusion: kinds.PlanConclusionStart},
			},
		}
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitB, flow.UnitPlanPending), coretest.WithUnit(unitC, flow.UnitImplementing), coretest.WithBatch(b))
		if bs := batchWrites(queueNext(t, s).Flow); !containsWrite(bs, reformed) {
			t.Errorf("batch writes\n got  %+v\n want among them %+v", bs, reformed)
		}
	})
}

// TestDispatcherQueueSettles checks that the queue's next step settles the
// plan changes that other units' rules settled.
func TestDispatcherQueueSettles(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitEnded),
		coretest.WithUnit(unitB, flow.UnitImplementing,
			held("h-change", flow.HoldAwaitingArchitect, core.PlanChanges([]ids.ItemID{unitA}), hour(1), "")),
	)
	n := queueNext(t, s)
	wantWrites(t, n.Ledger, n.Flow, []port.LedgerWrite{release("h-change", reasonSettled)}, nil)
}

// TestDispatcherQueueStartsFront checks which entry the queue starts a
// dispatcher session for, and when it starts or resumes none.
func TestDispatcherQueueStartsFront(t *testing.T) {
	collating := func(no int64, unit ids.ItemID) coretest.Option {
		return coretest.WithBatch(core.Batch{No: no, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unit, 1)}})
	}
	base := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending),
		coretest.WithUnit(unitB, flow.UnitPlanPending),
		collating(1, unitA), collating(3, unitB),
		coretest.WithDispatcherEntry(core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1)}),
		coretest.WithDispatcherEntry(core.DispatcherEntry{No: 3, Kind: flow.DispatcherCollation, Batches: []int64{3}, Since: hour(3)}),
	}
	start := func(s *core.Snapshot, b core.SessionBrief) *core.Action {
		raw, err := core.EncodeSessionBrief(b)
		if err != nil {
			t.Fatalf("EncodeSessionBrief: %v", err)
		}
		return &core.Action{
			Kind: core.ActionStartDispatcher, Project: project, Object: projectObject,
			Key: s.NextAdvanceKey(core.ActionStartDispatcher, projectObject), For: fmt.Sprintf("entry/%d", carriedNo(b)), Payload: raw,
		}
	}
	t.Run("merging", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, base...)
		n := queueNext(t, s)
		brief := core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{1, 3},
			Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
		}
		if want := start(s, brief); !reflect.DeepEqual(n.Action, want) {
			t.Errorf("action\n got  %+v\n want %+v", n.Action, want)
		}
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1, 3}, Since: hour(1), Running: true}},
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 3, Kind: flow.DispatcherCollation, Batches: []int64{3}, Since: hour(3)}, Settled: true},
		})
	})
	t.Run("investigation first", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(base,
			coretest.WithDispatcherEntry(core.DispatcherEntry{No: 5, Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: hour(5)}))...)
		n := queueNext(t, s)
		brief := core.SessionBrief{
			Purpose: core.PurposeDispatcherInvestigate, DispatcherKind: flow.DispatcherFaultInvestigation, Checkout: true,
			Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 5}},
		}
		if want := start(s, brief); !reflect.DeepEqual(n.Action, want) {
			t.Errorf("action\n got  %+v\n want %+v", n.Action, want)
		}
		wantWrites(t, nil, n.Flow, nil, []core.FlowWrite{
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 5, Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: hour(5), Running: true}},
		})
	})
	running := coretest.WithDispatcherEntry(core.DispatcherEntry{
		No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1), Running: true, Session: dispatcher,
	})
	session := coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject)
	for _, c := range []struct {
		name string
		opts []coretest.Option
	}{
		{"running", []coretest.Option{running, session, coretest.WithSessionRun(dispatcher, dispatcherRun)}},
		{"starting", []coretest.Option{coretest.WithProjectView(func(p *core.ProjectView) {
			p.Advancing = &core.ActionRef{Kind: core.ActionStartDispatcher, Key: "k", Object: projectObject}
		})}},
		{"paused", []coretest.Option{coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &now })}},
		{"dispatch stopped", []coretest.Option{coretest.WithProjectView(func(p *core.ProjectView) {
			p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: now}}
		})}},
		{"at the limit", []coretest.Option{
			running, session,
			coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) {
				r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeNoResult}
			}),
			coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: projectObject, Run: dispatcherRun}),
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, append(slices.Clone(base), c.opts...)...)
			n := queueNext(t, s)
			if n.Action != nil || len(entryWrites(n.Flow)) > 0 {
				t.Errorf("action %+v, entry writes %+v, want none", n.Action, entryWrites(n.Flow))
			}
			if n.Wait == "" {
				t.Error("no wait reason")
			}
		})
	}
	t.Run("resume", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(slices.Clone(base), running, session,
			coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) {
				r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeInvalidResult, Problems: []string{"units is missing"}}
			}))...)
		n := queueNext(t, s)
		brief := core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, Session: dispatcher, DispatcherKind: flow.DispatcherCollation,
			Batches: []int64{1}, Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
			Reason: "the last run ended without a valid result (invalid_result): units is missing",
		}
		if want := start(s, brief); !reflect.DeepEqual(n.Action, want) {
			t.Errorf("action\n got  %+v\n want %+v", n.Action, want)
		}
		if len(n.Flow) > 0 {
			t.Errorf("flow writes %+v, want none", n.Flow)
		}
	})
}

// TestDispatcherQueueDropsEmptiedBatch checks a collation whose batch holds
// no unit and no interface list any more, the only member's plan withdrawn:
// the queue's next step starts no session for it and drops the batch and its
// entry, whether the entry waits or its start was not executed, but not while
// that start is in flight. An entry left with another batch, or another
// entry, is started instead.
func TestDispatcherQueueDropsEmptiedBatch(t *testing.T) {
	emptied := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Since: hour(1)}
	other := core.Batch{No: 3, Task: task, Stage: flow.BatchCollating, Since: hour(3), Members: []flow.BatchUnit{member(unitB, 1)}}
	entry := func(no int64, batches ...int64) core.DispatcherEntry {
		return core.DispatcherEntry{No: no, Kind: flow.DispatcherCollation, Batches: batches, Since: hour(int(no))}
	}
	started := func(s *core.Snapshot, carried int64, batches ...int64) *core.Action {
		raw, err := core.EncodeSessionBrief(core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: batches,
			Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: carried}},
		})
		if err != nil {
			t.Fatalf("EncodeSessionBrief: %v", err)
		}
		return &core.Action{
			Kind: core.ActionStartDispatcher, Project: project, Object: projectObject,
			Key: s.NextAdvanceKey(core.ActionStartDispatcher, projectObject), For: fmt.Sprintf("entry/%d", carried), Payload: raw,
		}
	}
	notExecuted := entry(1, 1)
	notExecuted.Running = true
	for _, c := range []struct {
		name  string
		entry core.DispatcherEntry
	}{
		{"waiting", entry(1, 1)},
		{"start not executed", notExecuted},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithBatch(emptied), coretest.WithDispatcherEntry(c.entry))
			n := queueNext(t, s)
			if n.Action != nil || n.Wait != "" {
				t.Errorf("action %+v, wait %q; want neither", n.Action, n.Wait)
			}
			wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
				core.BatchWrite{Batch: emptied, Settled: true},
				core.DispatcherWrite{Entry: c.entry, Settled: true},
			})
		})
	}
	t.Run("start in flight", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithBatch(emptied), coretest.WithDispatcherEntry(notExecuted),
			coretest.WithProjectView(func(p *core.ProjectView) {
				p.Advancing = &core.ActionRef{Kind: core.ActionStartDispatcher, Key: "k", Object: projectObject}
			}))
		n := queueNext(t, s)
		if n.Action != nil || len(n.Ledger)+len(n.Flow) > 0 || n.Wait != "dispatcher-starting" {
			t.Errorf("%+v, want no writes and the wait dispatcher-starting", n)
		}
	})
	t.Run("another batch in the entry", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithBatch(emptied), coretest.WithBatch(other), coretest.WithDispatcherEntry(entry(1, 1, 3)))
		n := queueNext(t, s)
		if want := started(s, 1, 3); !reflect.DeepEqual(n.Action, want) {
			t.Errorf("action\n got  %+v\n want %+v", n.Action, want)
		}
		left := entry(1, 3)
		left.Running = true
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			core.BatchWrite{Batch: emptied, Settled: true},
			core.DispatcherWrite{Entry: left},
		})
	})
	t.Run("another entry", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithBatch(emptied), coretest.WithBatch(other),
			coretest.WithDispatcherEntry(entry(1, 1)), coretest.WithDispatcherEntry(entry(3, 3)))
		n := queueNext(t, s)
		if want := started(s, 3, 3); !reflect.DeepEqual(n.Action, want) {
			t.Errorf("action\n got  %+v\n want %+v", n.Action, want)
		}
		next := entry(3, 3)
		next.Running = true
		wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{
			core.BatchWrite{Batch: emptied, Settled: true},
			core.DispatcherWrite{Entry: entry(1, 1), Settled: true},
			core.DispatcherWrite{Entry: next},
		})
	})
}

func carriedNo(b core.SessionBrief) int64 { return b.Carried[0].No }

// TestDispatcherQueueStartsEntryItForms replays the model's trace in which
// the queue formed a collation entry that could start and left it waiting.
// A dispatcher session is started for batch 1 of units a and b: the start
// begins, ends done and its result is processed. The architect's run ends
// with a new plan for a, the dispatcher's run with its plan check. The
// dispatcher's outcome is processed: batch 1 passes, a and b await their
// start, entry 1 is settled. a's plan-activated event is read. The
// architect's outcome is processed: a's version 2 is registered in batch 2,
// at stage validating, and the queue's next step collates it in a new entry.
// b's plan-activated event is read; it does not name the queue, so the entry
// waited while deciding every object again started it. The step that forms
// the entry starts it, and the queue decided again adds nothing.
func TestDispatcherQueueStartsEntryItForms(t *testing.T) {
	validating := core.Batch{
		No: 2, Task: task, Stage: flow.BatchValidating, Since: now, Run: run,
		Members: []flow.BatchUnit{member(unitA, 2)}, Notes: []core.MemberNote{depth(unitA, 1)},
	}
	collating := validating
	collating.Stage = flow.BatchCollating
	opts := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending,
			versions(version(1, port.PlanVersionStateCurrent, hour(1)), version(2, port.PlanVersionStatePending, hour(7)))),
		coretest.WithUnit(unitB, flow.UnitAwaitingStart, versions(version(1, port.PlanVersionStateCurrent, hour(1)))),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
		coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) {
			r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeValidResult}
		}),
		coretest.WithProjectView(func(p *core.ProjectView) { p.ProcessedDispatcherRun = dispatcherRun }),
	}
	s := coretest.NewSnapshot(project, now, append(slices.Clone(opts), coretest.WithBatch(validating))...)
	n := queueNext(t, s)
	entry := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{2}, Since: now, Running: true}
	wantWrites(t, n.Ledger, n.Flow, nil, []core.FlowWrite{core.BatchWrite{Batch: collating}, core.DispatcherWrite{Entry: entry}})
	raw, err := core.EncodeSessionBrief(core.SessionBrief{
		Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{2},
		Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, Ref: "batches/2"}},
	})
	if err != nil {
		t.Fatalf("EncodeSessionBrief: %v", err)
	}
	want := &core.Action{
		Kind: core.ActionStartDispatcher, Project: project, Object: projectObject,
		Key: s.NextAdvanceKey(core.ActionStartDispatcher, projectObject), For: "batches/2", Payload: raw,
	}
	if !reflect.DeepEqual(n.Action, want) {
		t.Fatalf("entry formed: action\n got  %+v\n want %+v", n.Action, want)
	}
	entry.No = 2
	after := coretest.NewSnapshot(project, now, append(slices.Clone(opts),
		coretest.WithBatch(collating), coretest.WithDispatcherEntry(entry),
		coretest.WithProjectView(func(p *core.ProjectView) {
			p.Advancing = &core.ActionRef{Kind: core.ActionStartDispatcher, Key: want.Key, Object: projectObject}
		}))...)
	if again := queueNext(t, after); again.Action != nil || len(again.Ledger)+len(again.Flow) > 0 || again.Wait != "dispatcher-starting" {
		t.Errorf("decided again: %+v, want no writes and the wait dispatcher-starting", again)
	}
}

// TestDispatcherQueueWaitsForRunOutcome replays the model's counterexample
// to property 3: the result of a collation's start is processed after the
// run ended and before the run's outcome, so the start is finished and agent
// shows no run in progress while the outcome is still to be processed. The
// queue resumes the session only once the outcome's rule has cleared the
// dispatcher run.
func TestDispatcherQueueWaitsForRunOutcome(t *testing.T) {
	opts := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending),
		coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		coretest.WithDispatcherEntry(core.DispatcherEntry{
			No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1), Running: true, Session: dispatcher,
		}),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
		coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) {
			r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeNoResult}
		}),
	}
	inFlight := coretest.NewSnapshot(project, now, append(slices.Clone(opts), coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatcherRun = dispatcherRun
	}))...)
	if n := queueNext(t, inFlight); n.Action != nil || n.Wait != "dispatcher-running" {
		t.Errorf("outcome not processed: action %+v, wait %q; want no action and wait dispatcher-running", n.Action, n.Wait)
	}
	n := queueNext(t, coretest.NewSnapshot(project, now, opts...))
	if n.Action == nil {
		t.Fatal("outcome processed: no action, want the session resumed")
	}
	if b, err := core.DecodeSessionBrief(*n.Action); err != nil || b.Session != dispatcher {
		t.Errorf("outcome processed: brief %+v (%v), want a resume of session %s", b, err, dispatcher)
	}
}

// TestDispatcherQueueResumedRun replays the model's path to a second resume
// of a dispatcher session: a missing conclusion leaves the collation's
// session to be resumed, and the resumed run ends in agent. While the
// resumed run's outcome is still to be processed, the queue does not resume
// the session again. When that outcome is processed before the resume's
// result, the rule of each outcome records the run as processed, so the
// resume's result, arriving late, does not record it as in flight again.
func TestDispatcherQueueResumedRun(t *testing.T) {
	const resumed = ids.RunID("0190a0b2-0000-7000-8000-0000000000eb")
	pending := versions(version(1, port.PlanVersionStatePending, hour(1)))
	startA, startB := conclude(unitA, 1, kinds.PlanConclusionStart, ""), conclude(unitB, 1, kinds.PlanConclusionStart, "")
	ended := func(r *core.RunView) { r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeValidResult} }
	opts := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending, pending), coretest.WithUnit(unitB, flow.UnitPlanPending, pending),
		coretest.WithBatch(core.Batch{
			No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)},
			Notes: []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionStart}, {Unit: unitB}},
		}),
		runningEntry(1), coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
		coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) { ended(r); r.StartedAt = hour(1) }),
		coretest.WithSessionRun(dispatcher, resumed, ended),
	}
	recorded := coretest.NewSnapshot(project, now, append(slices.Clone(opts), coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatcherRun = resumed
	}))...)
	if n := queueNext(t, recorded); n.Action != nil || n.Wait != "dispatcher-running" {
		t.Errorf("resumed run's outcome not processed: action %+v, wait %q; want no action and wait dispatcher-running", n.Action, n.Wait)
	}
	processed := runDone(resumed)
	noResult := coretest.Run(project, now, resumed, dispatcher, "", nil)
	p := noResult.Payload.(core.RunInput)
	p.Outcome = port.Outcome{Kind: port.OutcomeNoResult}
	noResult.Payload = p
	for _, c := range []struct {
		name  string
		input core.TableInput
		in    core.Input
	}{
		{"conclusions executed", inputCollated, coretest.Run(project, now, resumed, dispatcher, "", &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{startA, startB}})},
		{"conclusions missing", inputCollated, coretest.Run(project, now, resumed, dispatcher, "", &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{startA}})},
		{"no valid result", inputInvalid, noResult},
		{"stopped", inputStopped, coretest.Run(project, now, resumed, dispatcher, "", nil)},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := decideQueue(t, coretest.NewSnapshot(project, now, opts...), c.input, c.in)
			if !containsWrite(got.Flow, processed) {
				t.Errorf("outcome before the resume's result: writes %+v, want %+v", got.Flow, processed)
			}
		})
	}
}

// TestUnitNextPlanPending checks the waits of a unit whose plan is pending:
// in the dispatcher queue while its batch is not collated, and for its batch
// once that failed.
func TestUnitNextPlanPending(t *testing.T) {
	for _, c := range []struct {
		stage flow.BatchStage
		row   string
		wait  core.WaitReason
	}{
		{flow.BatchValidating, rowNext + "所在的一批还没有对照", "dispatcher-queue"},
		{flow.BatchCollating, rowNext + "所在的一批还没有对照", "dispatcher-queue"},
		{flow.BatchFailed, rowNext + "所在的一批没有通过", "failed-batch/7"},
	} {
		t.Run(string(c.stage), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now,
				coretest.WithUnit(unitA, flow.UnitPlanPending),
				coretest.WithBatch(core.Batch{No: 7, Task: task, Stage: c.stage, Members: []flow.BatchUnit{member(unitA, 1)}}),
			)
			n, ok, err := rules(t).NextStep(s, unitRef(unitA))
			if err != nil || !ok {
				t.Fatalf("NextStep: %v, %v", ok, err)
			}
			want := core.Next{Object: unitRef(unitA), Wait: c.wait, Row: c.row}
			if !reflect.DeepEqual(n, want) {
				t.Errorf("next %+v, want %+v", n, want)
			}
		})
	}
}
