package modelcheck_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// numberedWorld returns newWorld's world whose snapshot shows the queue entry
// 3 of the task, the batch 5 and the dispatcher entry 2.
func numberedWorld(t *testing.T) *modelcheck.World {
	t.Helper()
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
			v.Queue = []core.QueueEntry{{No: 3, Origin: flow.OriginQuestion, Since: t0}}
		}),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
		coretest.WithBatch(core.Batch{No: 5, Task: task, Stage: flow.BatchCollating, Since: t0}),
		coretest.WithDispatcherEntry(core.DispatcherEntry{No: 2, Kind: flow.DispatcherCollation, Batches: []int64{5}, Since: t0}),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	return w
}

func queueNumbers(w *modelcheck.World) []int64 {
	var nos []int64
	for _, e := range w.Snapshot.Tasks[task].Queue {
		nos = append(nos, e.No)
	}
	return nos
}

// TestWorldNumbersTwoNewEntries checks that new queue entries, batches and
// dispatcher entries written unnumbered in one plan all stay, numbered after
// the largest number of their scope as flow's store numbers them, and that a
// number is not given again once its entry is gone.
func TestWorldNumbersTwoNewEntries(t *testing.T) {
	w := numberedWorld(t)
	apply(t, w,
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginNeverMet, Since: t1}},
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginQuestion, Since: t1}},
		core.BatchWrite{Batch: core.Batch{Task: task, Stage: flow.BatchValidating, Since: t1}},
		core.BatchWrite{Batch: core.Batch{Task: task, Stage: flow.BatchCollating, Since: t1}},
		core.DispatcherWrite{Entry: core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: t1}},
		core.DispatcherWrite{Entry: core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "release", Since: t1}},
	)
	equal(t, "queue", w.Snapshot.Tasks[task].Queue, []core.QueueEntry{
		{No: 3, Origin: flow.OriginQuestion, Since: t0},
		{No: 4, Origin: flow.OriginNeverMet, Since: t1},
		{No: 5, Origin: flow.OriginQuestion, Since: t1},
	})
	pv := &w.Snapshot.ProjectView
	equal(t, "batches", pv.Batches, []core.Batch{
		{No: 5, Task: task, Stage: flow.BatchCollating, Since: t0},
		{No: 6, Task: task, Stage: flow.BatchValidating, Since: t1},
		{No: 7, Task: task, Stage: flow.BatchCollating, Since: t1},
	})
	equal(t, "dispatcher queue", pv.DispatcherQueue, []core.DispatcherEntry{
		{No: 2, Kind: flow.DispatcherCollation, Batches: []int64{5}, Since: t0},
		{No: 3, Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: t1},
		{No: 4, Kind: flow.DispatcherFaultInvestigation, Branch: "release", Since: t1},
	})

	apply(t, w,
		core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 5}, Removed: true},
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginQuestion, Since: t2}, Removed: true},
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginQuestion, Since: t2}},
	)
	equal(t, "queue numbers after the newest is gone and a settled one added", queueNumbers(w), []int64{3, 4, 7})
}

// TestWorldNumbersShareQueueScope checks that a mailbox entry and a thing for
// the engineer take numbers from the queue's scope, as flow's store keeps all
// three in one numbered table, and that settling one takes none.
func TestWorldNumbersShareQueueScope(t *testing.T) {
	w := numberedWorld(t)
	apply(t, w,
		core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: flow.MailboxLanded, Since: t1}},
		core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: t1}},
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginNeverMet, Since: t1}},
	)
	equal(t, "queue numbers", queueNumbers(w), []int64{3, 6})
	apply(t, w,
		core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: flow.MailboxLanded, Since: t1}, Removed: true},
		core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: t1}, Removed: true},
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginQuestion, Since: t2}},
	)
	equal(t, "queue numbers after settling", queueNumbers(w), []int64{3, 6, 7})
}

// TestWorldReportRunNone checks that a report a write registers has no run,
// as the loader reads it, and that a report the snapshot holds keeps its run
// state.
func TestWorldReportRunNone(t *testing.T) {
	w := newWorld(t)
	w.Snapshot.Reports[report].Run = flow.RunRunning
	const added = ids.ReportID("0190a0b2-0000-7000-8000-0000000000c2")
	apply(t, w,
		core.ReportWrite{Record: core.ReportView{ID: added, Content: "new", Progress: flow.ReportTriaging, Run: flow.RunRunning}},
		core.ReportWrite{Record: core.ReportView{ID: report, Content: "changed", Progress: flow.ReportAccepted}},
	)
	equal(t, "run of the new report", w.Snapshot.Reports[added].Run, flow.RunNone)
	equal(t, "run of the report held", w.Snapshot.Reports[report].Run, flow.RunRunning)
}

// TestWorldRequirementRecord checks that the requirement's record keeps the
// submit control and the conversation it was registered with, as flow's store
// does (design-flow "核心数据结构", rows 需求 and 控制的结果), also after it is
// withdrawn.
func TestWorldRequirementRecord(t *testing.T) {
	w := newWorld(t)
	spec := &flow.SubmitRequirement{Project: project, Statement: "a page", TargetBranch: "main"}
	apply(t, w, core.RequirementWrite{
		Requirement: coretest.Requirement, Spec: spec, Words: "add a page", Control: "conv:submit", Conversation: coretest.Conversation,
	})
	apply(t, w, core.RequirementWrite{Requirement: coretest.Requirement, Withdrawn: true})
	equal(t, "requirement record", w.Records.Requirements[coretest.Requirement], core.RequirementWrite{
		Requirement: coretest.Requirement, Spec: spec, Words: "add a page", Control: "conv:submit",
		Conversation: coretest.Conversation, Withdrawn: true,
	})
}

// TestWorldHeldDeliveries checks that the project view lists every held
// delivery with the unit or task it is stored under, in the loader's order:
// when first written, then kind and reference, a held delivery of the
// starting snapshot first; a write that keeps one held keeps its place, one
// that releases it takes it out, and a held delivery under no item is
// refused, as the loader refuses it.
func TestWorldHeldDeliveries(t *testing.T) {
	const architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c3")
	answer := func(ref string, s ids.SessionID, heldFor string) core.Delivery {
		return core.Delivery{Kind: core.DeliveryAnswer, Ref: ref, Session: s, Held: heldFor != "", HeldFor: heldFor}
	}
	seeded := core.HeldDelivery{Owner: taskRef, Delivery: answer("q-z", architect, "earlier change")}
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Deliveries = []core.Delivery{seeded.Delivery} }),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
		coretest.WithHeldDelivery(seeded),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	w.Sessions = map[ids.SessionID]modelcheck.Session{
		session:   {Role: modelcheck.RoleEngineer, Object: unitRef},
		architect: {Role: modelcheck.RoleArchitect, Object: taskRef},
	}
	apply(t, w,
		core.DeliveryWrite{State: answer("q-u", session, "unit change"), Item: unit},
		core.DeliveryWrite{State: answer("q-t", architect, "task change"), Item: task},
		core.DeliveryWrite{State: answer("q-p", session, ""), Item: unit},
	)
	w.Snapshot.Now = t1
	apply(t, w,
		core.DeliveryWrite{State: answer("q-a", session, "later change"), Item: unit},
		core.DeliveryWrite{State: answer("q-p", session, "now held"), Item: unit},
	)
	equal(t, "held", w.Snapshot.ProjectView.Held, []core.HeldDelivery{
		seeded,
		{Owner: unitRef, Delivery: answer("q-p", session, "now held")},
		{Owner: taskRef, Delivery: answer("q-t", architect, "task change")},
		{Owner: unitRef, Delivery: answer("q-u", session, "unit change")},
		{Owner: unitRef, Delivery: answer("q-a", session, "later change")},
	})

	apply(t, w,
		core.DeliveryWrite{State: answer("q-u", session, ""), Item: unit},
		core.DeliveryWrite{State: answer("q-t", architect, "task change, restated"), Item: task},
		core.DeliveryWrite{State: answer("q-z", architect, ""), Item: task},
	)
	equal(t, "held after releasing two", w.Snapshot.ProjectView.Held, []core.HeldDelivery{
		{Owner: unitRef, Delivery: answer("q-p", session, "now held")},
		{Owner: taskRef, Delivery: answer("q-t", architect, "task change, restated")},
		{Owner: unitRef, Delivery: answer("q-a", session, "later change")},
	})

	loose := core.DeliveryWrite{State: answer("q-l", session, "no item")}
	if err := w.ApplyPlan(plan([]core.FlowWrite{loose}), unitRef, &modelcheck.Applied{}); err == nil {
		t.Error("a held delivery stored under no item was applied")
	}
}
