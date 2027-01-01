package records_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	task      = store.Object{Kind: string(flow.ObjectTask), ID: "task-a"}
	unitA     = store.Object{Kind: string(flow.ObjectUnit), ID: "unit-a"}
	units     = []ids.ItemID{"unit-a"}
	dependsOn = port.Dependency{
		Kind: port.ConstraintKindDependency, Waiting: "unit-a", Counterpart: "unit-b",
		Until: port.UntilLanded, Blocks: port.BlocksBoard,
	}
	dependsRef = store.DependencyRef{Kind: "dependency", Waiting: "unit-a", Counterpart: "unit-b", Until: "landed", Blocks: "board"}
)

// TestWriteQueues checks that architect queue entries, mailbox entries and
// things for an engineer are added, changed and settled, and that settling
// one that is not there is ErrNotFound.
func TestWriteQueues(t *testing.T) {
	r := open(t)
	entry := core.QueueEntry{Origin: flow.OriginQuestion, Units: units, Since: at(1)}
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Units: units, Since: at(1)}
	item := core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: at(1)}
	r.apply(at(1), core.QueueWrite{Task: "task-a", Entry: entry}, core.MailboxWrite{Task: "task-a", Entry: mail},
		core.EngineerItemWrite{Unit: "unit-a", Item: item})
	entry.No, entry.HeldBack, entry.Dependency = 1, &flow.HeldBack{Kind: flow.HeldBackPending, Ref: "pending-a"}, &dependsOn
	r.apply(at(2), core.QueueWrite{Task: "task-a", Entry: entry})
	queued := store.QueueItem{
		Project: project, No: 1, Owner: task, Box: records.BoxArchitect, Kind: string(flow.OriginQuestion),
		Units: units, HeldReason: "pending", AwaitPendings: []ids.PendingID{"pending-a"}, Dependency: &dependsRef, CreatedAt: at(1),
	}
	got, err := r.s.QueueItems(r.ctx, nil, store.QueueFilter{Boxes: []string{records.BoxArchitect}})
	same(t, "held-back queue entry", got, err, queued)

	entry.HeldBack, entry.Taken = nil, "run-a"
	r.apply(at(3), core.QueueWrite{Task: "task-a", Entry: entry}, core.MailboxWrite{Task: "task-a", Entry: mail, Removed: true})
	r.apply(at(4), core.QueueWrite{Task: "task-a", Entry: entry, Removed: true},
		core.EngineerItemWrite{Unit: "unit-a", Item: item, Removed: true})
	queued.HeldReason, queued.AwaitPendings, queued.TakenRun, queued.TakenAt = "", nil, "run-a", ptr(at(3))
	queued.SettledAt, queued.Settled = ptr(at(4)), records.SettledConcluded
	got, err = r.s.QueueItems(r.ctx, nil, store.QueueFilter{})
	same(t, "queue items", got, err, queued,
		store.QueueItem{
			Project: project, No: 2, Owner: task, Box: records.BoxMailbox, Kind: string(flow.MailboxLanded),
			Units: units, CreatedAt: at(1), SettledAt: ptr(at(3)), Settled: records.SettledDelivered,
		},
		store.QueueItem{
			Project: project, No: 3, Owner: unitA, Box: records.BoxHandover, Kind: string(flow.EngineerItemAnswers),
			CreatedAt: at(1), SettledAt: ptr(at(4)), Settled: records.SettledDelivered,
		})

	entry.No = 9
	for _, w := range []core.FlowWrite{core.MailboxWrite{Task: "task-a", Entry: mail, Removed: true}, core.QueueWrite{Task: "task-a", Entry: entry}} {
		if err := r.write(w, at(5)); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Write %T of an entry not there: %v, want ErrNotFound", w, err)
		}
	}
}

// TestWriteDelivery checks that a held answer is released and delivered and
// that words get the engine's answer, each at the write's instant.
func TestWriteDelivery(t *testing.T) {
	r := open(t)
	answer := core.Delivery{Kind: core.DeliveryAnswer, Ref: "question-a", Session: "session-a", Held: true}
	words := core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: "session-a"}
	r.apply(at(1), core.DeliveryWrite{State: answer}, core.DeliveryWrite{State: words})
	held := store.Delivery{
		Project: project, Kind: "answer", Ref: "question-a", Session: "session-a",
		Status: records.DeliveryHeld, CreatedAt: at(1), UpdatedAt: at(1),
	}
	got, err := r.s.Deliveries(r.ctx, nil, store.DeliveryFilter{Kinds: []string{"answer"}})
	same(t, "held answer", got, err, held)

	answer.Held = false
	r.apply(at(2), core.DeliveryWrite{State: answer})
	answer.Delivered, words.Answered = true, true
	r.apply(at(3), core.DeliveryWrite{State: answer}, core.DeliveryWrite{State: words, Answer: "done", ByEngine: true})
	held.Status, held.ReleasedAt, held.DeliveredAt, held.UpdatedAt = records.DeliveryDelivered, ptr(at(2)), ptr(at(3)), at(3)
	got, err = r.s.Deliveries(r.ctx, nil, store.DeliveryFilter{})
	same(t, "deliveries", got, err, held, store.Delivery{
		Project: project, Kind: "words", Ref: "conv-a:tell",
		Session: "session-a", Status: records.DeliveryPending, CreatedAt: at(1), UpdatedAt: at(3),
		Reply: &store.Reply{Text: "done", By: records.ReplyByEngine, At: at(3), Position: 1},
	})
}

// TestWriteDeliveryItem checks that a delivery is stored under the item its
// write gives, a unit's or a task's, and without one for a report's or the
// project's, whatever item the stored record names.
func TestWriteDeliveryItem(t *testing.T) {
	for _, c := range []struct {
		name         string
		stored, item ids.ItemID
	}{
		{"unit", "", "unit-a"},
		{"task", "", "task-a"},
		{"report or project", "unit-a", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := open(t)
			if c.stored != "" {
				d := store.Delivery{
					Project: project, Kind: "question", Ref: "question-a", Item: c.stored,
					Status: records.DeliveryPending, CreatedAt: at(0), UpdatedAt: at(0),
				}
				if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { _, err := r.s.PutDelivery(ctx, tx, d); return err }); err != nil {
					t.Fatalf("PutDelivery: %v", err)
				}
			}
			question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "question-a", Session: "session-a"}
			r.apply(at(1), core.DeliveryWrite{State: question, Item: c.item})
			got, err := r.s.Deliveries(r.ctx, nil, store.DeliveryFilter{})
			if err != nil || len(got) != 1 || got[0].Item != c.item {
				t.Errorf("Deliveries: %+v, %v, want one under item %q", got, err, c.item)
			}
		})
	}
}

// TestWriteEngineRecordRevisit checks that an engine record's revisit and
// concluded review session are stored with the record, are replaced or
// dropped by the next write of the record, and go with the record at the
// unit's end.
func TestWriteEngineRecordRevisit(t *testing.T) {
	r := open(t)
	revisit := core.Revisit{
		Key: "revisit/unit-a", At: at(9), Run: "run-a", Submission: "submission-a",
		Resumes: 2, First: at(5), Pending: "pending-a",
	}
	stored := func() []store.UnitRecord {
		recs, err := r.s.UnitRecords(r.ctx, nil, store.UnitFilter{})
		if err != nil {
			t.Fatalf("UnitRecords: %v", err)
		}
		return recs
	}
	r.apply(at(1), core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{HandedPlanVersion: 2, Revisit: &revisit, Concluded: "session-a"}})
	same(t, "unit records", stored(), nil, store.UnitRecord{
		Project: project, Unit: "unit-a", HandedPlanVersion: 2, UpdatedAt: at(1),
		Revisit: &store.Revisit{
			Key: "revisit/unit-a", At: at(9), Run: "run-a", Submission: "submission-a",
			Resumes: 2, First: at(5), Pending: "pending-a",
		},
		Concluded: "session-a",
	})
	r.apply(at(2), core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{HandedPlanVersion: 2}})
	same(t, "unit records without the revisit and the concluded session", stored(), nil,
		store.UnitRecord{Project: project, Unit: "unit-a", HandedPlanVersion: 2, UpdatedAt: at(2)})
	r.apply(at(3), core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{Revisit: &revisit}},
		core.EngineRecordWrite{Unit: "unit-a", Ended: true})
	same(t, "unit records after the end", stored(), nil)
}

// TestWriteUnitAndTaskRecords checks that a worktree is replaced by its
// record, that hold marks follow the engine record, and that a unit's and a
// task's records go at their end.
func TestWriteUnitAndTaskRecords(t *testing.T) {
	r := open(t)
	prepared := store.Worktree{
		Project: project, Unit: "unit-a", Needed: true, RequestedBy: "plan", Path: "/w/unit-a",
		Branch: "work/unit-a", StartSource: "target", UpdatedAt: at(0),
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { return r.s.PutWorktree(ctx, tx, prepared) }); err != nil {
		t.Fatalf("PutWorktree: %v", err)
	}
	engine := core.EngineRecord{
		HandedPlanVersion: 2, UrgentBranch: "main",
		PendingReturn: &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-a", At: at(1)},
		EngineCheck:   &core.EngineCheck{Submission: "submission-a", At: at(1)},
		CheckFailures: []core.CheckFailure{{At: at(1), Reason: "lint"}},
		Holds:         map[port.HoldID]core.HoldMark{"hold-a": {Report: 7}, "hold-b": {Loop: core.LoopReviewReturns}},
	}
	r.apply(at(1),
		core.WorktreeWrite{Unit: "unit-a", Record: core.WorktreeRecord{
			Needed: true, ChangesCode: true, Ready: true, StartCommit: "c0ffee", Path: "/w/unit-a", Branch: "work/unit-b",
		}},
		core.EngineRecordWrite{Unit: "unit-a", Record: engine}, core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true})
	prepared.ChangesCode, prepared.Ready, prepared.StartCommit, prepared.UpdatedAt = true, true, "c0ffee", at(1)
	prepared.RequestedBy, prepared.Branch = "", "work/unit-b"
	trees, err := r.s.Worktrees(r.ctx, nil, store.UnitFilter{})
	same(t, "worktrees", trees, err, prepared)
	recs, err := r.s.UnitRecords(r.ctx, nil, store.UnitFilter{})
	same(t, "unit records", recs, err, store.UnitRecord{
		Project: project, Unit: "unit-a", HandedPlanVersion: 2,
		PendingReturn: &store.PendingReturn{Kind: "engineer.submit", Run: "run-a", At: at(1)},
		EngineCheck:   &store.EngineCheck{Submission: "submission-a", At: at(1)},
		CheckFailures: []store.CheckFailure{{At: at(1), Reason: "lint"}}, UrgentBranch: "main", UpdatedAt: at(1),
	})
	marks, err := r.s.HoldMarks(r.ctx, nil, store.HoldMarkFilter{})
	same(t, "hold marks", marks, err, store.HoldMark{Project: project, Unit: "unit-a", Hold: "hold-a", Report: 7},
		store.HoldMark{Project: project, Unit: "unit-a", Hold: "hold-b", Loop: "review-returns"})
	tasks, err := r.s.TaskRecords(r.ctx, nil, store.TaskFilter{})
	same(t, "task records", tasks, err, store.TaskRecord{Project: project, Task: "task-a", ArchitectReturned: true, UpdatedAt: at(1)})

	engine.Holds = map[port.HoldID]core.HoldMark{"hold-b": {ReReview: true}}
	r.apply(at(2), core.EngineRecordWrite{Unit: "unit-a", Record: engine})
	marks, err = r.s.HoldMarks(r.ctx, nil, store.HoldMarkFilter{})
	same(t, "hold marks after one was dropped", marks, err,
		store.HoldMark{Project: project, Unit: "unit-a", Hold: "hold-b", ReReview: true})

	r.apply(at(3), core.EngineRecordWrite{Unit: "unit-a", Ended: true}, core.TaskRecordWrite{Task: "task-a", Ended: true})
	trees, err = r.s.Worktrees(r.ctx, nil, store.UnitFilter{})
	same(t, "worktrees after the end", trees, err)
	recs, err = r.s.UnitRecords(r.ctx, nil, store.UnitFilter{})
	same(t, "unit records after the end", recs, err)
	marks, err = r.s.HoldMarks(r.ctx, nil, store.HoldMarkFilter{})
	same(t, "hold marks after the end", marks, err)
	tasks, err = r.s.TaskRecords(r.ctx, nil, store.TaskFilter{})
	same(t, "task records after the end", tasks, err)
}

// TestWorktreeFieldsRoundTrip checks that a worktree record written and
// loaded again is equal field by field, and that the store says where its
// start lies: on a unit's submission, on the target branch, or nowhere
// before the start is taken.
func TestWorktreeFieldsRoundTrip(t *testing.T) {
	cases := []struct {
		name   string
		record core.WorktreeRecord
		source string
	}{
		{"on a unit's submission", core.WorktreeRecord{
			Needed: true, ChangesCode: true, Ready: true, Rebuild: true, StartCommit: "c0ffee", StartUnit: "unit-z",
			Path: ".workflow/units/unit-a/worktree", Branch: "unit/unit-a", RequestedBy: core.WorktreeByEngineer,
			PreparedAt: ptr(at(1)),
		}, "unit"},
		{"on the target branch", core.WorktreeRecord{
			Needed: true, Ready: true, StartCommit: "c0ffee", Path: ".workflow/units/unit-a/worktree",
			Branch: "unit/unit-a", RequestedBy: core.WorktreeByPlan, PreparedAt: ptr(at(1)),
		}, "target"},
		{"before the start", core.WorktreeRecord{Needed: true, RequestedBy: core.WorktreeByPlan}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := open(t)
			r.apply(at(1), core.WorktreeWrite{Unit: "unit-a", Record: c.record})
			trees, err := r.s.Worktrees(r.ctx, nil, store.UnitFilter{})
			if err != nil || len(trees) != 1 || trees[0].StartSource != c.source {
				t.Errorf("stored %+v, %v; want start source %q", trees, err, c.source)
			}
			l := ledgerItems{
				units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
				tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))},
			}
			s := r.load(l, agentRuns(), core.Scope{Units: units})
			sameJSON(t, "worktree", s.Units["unit-a"].Flow.Worktree, &c.record)
		})
	}
}

// TestWriteTrainRecord checks that a unit's train side and its reports keep
// what the record does not carry, that an answer is stamped when it first
// appears and that a refused answer keeps what train was sent.
func TestWriteTrainRecord(t *testing.T) {
	r := open(t)
	sent := store.TrainReport{
		Project: project, Unit: "unit-a", No: 7, Kind: "needs-author", Segment: "seg-a",
		Payload: json.RawMessage(`{"q":1}`), Counted: true, ReceivedAt: at(0),
		Inapplicable: []store.InapplicableAnswer{{At: at(0), Reason: "stale", Answer: json.RawMessage(`"retry"`)}},
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { return r.s.PutTrainReport(ctx, tx, sent) }); err != nil {
		t.Fatalf("PutTrainReport: %v", err)
	}
	record := core.TrainRecord{
		Approval: "approval-a", Priority: port.PriorityHigh, Urgent: true,
		Dependencies: []port.Dependency{dependsOn}, Hold: core.TrainHoldAsked, Unboard: core.UnboardWanted,
		UnboardFor: port.UnboardReasonRework, UnboardBy: []core.Requester{core.RequesterArchitect, core.RequesterUser},
		Worktree: core.WorktreeWithTrain,
		Open: &core.TrainReport{
			No: 8, Kind: port.ReportKindNeedsJudgement, Reason: port.ReportReasonRetryLimit,
			Step: core.ReportStepAwaitingArchitect, Related: true, Counted: true, At: at(1),
		},
		Answered: []core.TrainReport{{
			No: 7, Kind: port.ReportKindNeedsAuthor, Answer: port.AnswerKindRetry, Counted: true, At: at(0),
			Inapplicable: []core.InapplicableAnswer{{At: at(0), Reason: "stale"}, {At: at(1), Reason: "segment gone"}},
		}},
	}
	r.apply(at(1), core.TrainRecordWrite{Unit: "unit-a", Record: record})
	record.Rework = true
	r.apply(at(2), core.TrainRecordWrite{Unit: "unit-a", Record: record})
	trains, err := r.s.TrainUnits(r.ctx, nil, store.UnitFilter{})
	same(t, "train units", trains, err, store.TrainUnit{
		Project: project, Unit: "unit-a", Approval: "approval-a",
		HandedAt: at(1), HandedPriority: "high", HandedUrgent: true, HandedDependencies: []store.DependencyRef{dependsRef},
		Hold: "asked", Unboard: "wanted", UnboardFor: "rework", UnboardBy: []string{"architect", "user"}, Rework: true,
		WorktreeOwner: "train", UpdatedAt: at(2),
	})
	sent.Answer, sent.AnsweredAt = json.RawMessage(`"retry"`), ptr(at(1))
	sent.Inapplicable = append(sent.Inapplicable, store.InapplicableAnswer{At: at(1), Reason: "segment gone"})
	reports, err := r.s.TrainReports(r.ctx, nil, store.UnitFilter{})
	same(t, "train reports", reports, err, sent, store.TrainReport{
		Project: project, Unit: "unit-a", No: 8,
		Kind: "needs-judgement", Reason: "retry-limit", Step: "awaiting-architect", Related: true, Counted: true, ReceivedAt: at(1),
	})
}

// TestWriteBatchesDispatcherAndFaults checks that a plan batch, a dispatcher
// entry and a branch fault are added, changed, settled or ended, that a
// batch naming a failed unit it does not hold is refused and that changing a
// number not there is ErrNotFound.
func TestWriteBatchesDispatcherAndFaults(t *testing.T) {
	r := open(t)
	batch := core.Batch{
		Task: "task-a", Stage: flow.BatchValidating, Since: at(1),
		Members: []flow.BatchUnit{{Unit: "unit-a", Version: 2}, {Unit: "unit-b", Version: 1}},
	}
	entry := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: at(1)}
	fault := core.FaultRecord{Step: core.FaultInvestigating, Evidence: port.TargetBrokenPayload{Target: "main", FailedCommit: "bad"}, Since: at(1)}
	r.apply(at(1), core.BatchWrite{Batch: batch}, core.DispatcherWrite{Entry: entry}, core.FaultWrite{Branch: "main", Record: fault})
	batch.No, batch.Stage, batch.Failed = 1, flow.BatchFailed, []ids.ItemID{"unit-b"}
	entry.No, entry.Session, entry.Running = 1, "session-d", true
	fault.Step, fault.InvestigatedAt, fault.Task = core.FaultRepairing, ptr(at(2)), "task-a"
	r.apply(at(2), core.BatchWrite{Batch: batch, Settled: true}, core.DispatcherWrite{Entry: entry}, core.FaultWrite{Branch: "main", Record: fault})
	r.apply(at(3), core.DispatcherWrite{Entry: entry, Settled: true})
	batches, err := r.s.PlanBatches(r.ctx, nil, store.BatchFilter{})
	same(t, "plan batches", batches, err, store.PlanBatch{
		Project: project, No: 1, Task: "task-a", Step: "failed",
		Members:   []store.BatchMember{{Unit: "unit-a", Version: 2}, {Unit: "unit-b", Version: 1, Conclusion: records.MemberFailed}},
		CreatedAt: at(1), SettledAt: ptr(at(2)),
	})
	entries, err := r.s.DispatchEntries(r.ctx, nil, store.DispatchFilter{})
	same(t, "dispatch entries", entries, err, store.DispatchEntry{
		Project: project, No: 1, Kind: "collation",
		Batches: []int64{1}, Session: "session-d", CreatedAt: at(1), StartedAt: ptr(at(2)), SettledAt: ptr(at(3)),
	})
	faults, err := r.s.BranchFaults(r.ctx, nil, []ids.ProjectID{project})
	same(t, "branch faults", faults, err, store.BranchFault{
		Project: project, TargetBranch: "main", Step: "repairing",
		Evidence: mustJSON(t, fault.Evidence), CauseAt: ptr(at(2)), Task: "task-a", OpenedAt: at(1), UpdatedAt: at(2),
	})

	batch.Failed = []ids.ItemID{"unit-z"}
	if err = r.write(core.BatchWrite{Batch: batch}, at(4)); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a batch failing a unit it does not hold: %v, want ErrInvalid", err)
	}
	batch.No, batch.Failed, entry.No = 9, nil, 9
	for _, w := range []core.FlowWrite{core.BatchWrite{Batch: batch}, core.DispatcherWrite{Entry: entry}} {
		if err = r.write(w, at(4)); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Write %T of a number not there: %v, want ErrNotFound", w, err)
		}
	}
	r.apply(at(4), core.FaultWrite{Branch: "main", Ended: true})
	faults, err = r.s.BranchFaults(r.ctx, nil, []ids.ProjectID{project})
	same(t, "branch faults after the recovery", faults, err)
}

// TestWriteBatchPlanFields checks that a batch stores its run, reasons,
// members' notes and interface list version, the version as a member row of
// the batch's task, and replaces the notes whole: a later write without a
// note for a member clears that member's stored detail.
func TestWriteBatchPlanFields(t *testing.T) {
	r := open(t)
	batch := core.Batch{
		Task: "task-a", Stage: flow.BatchCollating, Since: at(1), Run: "run-d", Interfaces: 3, Reasons: []string{"no file", "too deep"},
		Members: []flow.BatchUnit{{Unit: "unit-a", Version: 2}, {Unit: "unit-b", Version: 1}}, Failed: []ids.ItemID{"unit-b"},
		Notes: []core.MemberNote{{
			Unit: "unit-a", Depth: 2, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{"unit-b"},
			Explanation: "waits", Missing: []string{"api"}, Handled: true,
		}},
	}
	r.apply(at(1), core.BatchWrite{Batch: batch})
	got, err := r.s.PlanBatches(r.ctx, nil, store.BatchFilter{})
	if err != nil || len(got) != 1 {
		t.Fatalf("PlanBatches: %+v, %v, want one batch", got, err)
	}
	b := got[0]
	if b.Run != "run-d" || string(b.Reasons) != `["no file","too deep"]` {
		t.Errorf("batch run %q and reasons %s, want run-d and the two reasons", b.Run, b.Reasons)
	}
	members := make([]string, len(b.Members))
	for i, m := range b.Members {
		members[i] = string(m.Unit) + "/" + m.Conclusion
		if m.Unit == "task-a" && m.Version != 3 {
			t.Errorf("the task's member row has version %d, want the interface list version 3", m.Version)
		}
	}
	if want := []string{"unit-a/", "unit-b/failed", "task-a/"}; !slices.Equal(members, want) {
		t.Errorf("member rows %v, want %v", members, want)
	}
	if len(b.Members[0].Detail) == 0 || len(b.Members[1].Detail) != 0 {
		t.Errorf("details %s and %s, want a note for unit-a and none for unit-b", b.Members[0].Detail, b.Members[1].Detail)
	}

	batch.No, batch.Notes, batch.Interfaces = 1, nil, 0
	r.apply(at(2), core.BatchWrite{Batch: batch})
	got, err = r.s.PlanBatches(r.ctx, nil, store.BatchFilter{})
	if err != nil || len(got) != 1 || len(got[0].Members) != 2 || len(got[0].Members[0].Detail) != 0 {
		t.Errorf("batch after a write without notes: %+v, %v, want two members and unit-a's detail cleared", got, err)
	}

	batch.Notes = []core.MemberNote{{Unit: "unit-z"}}
	if err = r.write(core.BatchWrite{Batch: batch}, at(3)); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a note on a unit the batch does not hold: %v, want ErrInvalid", err)
	}
}

// TestWriteDispatcherEntryRunning checks that an entry running sets its start
// with or without a session, and one not running clears it.
func TestWriteDispatcherEntryRunning(t *testing.T) {
	r := open(t)
	entry := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: at(1)}
	r.apply(at(1), core.DispatcherWrite{Entry: entry})
	entry.No, entry.Running = 1, true
	r.apply(at(2), core.DispatcherWrite{Entry: entry})
	started := func(want *time.Time) {
		t.Helper()
		got, err := r.s.DispatchEntries(r.ctx, nil, store.DispatchFilter{})
		if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0].StartedAt, want) {
			t.Errorf("entries %+v, %v, want StartedAt %v", got, err, want)
		}
	}
	started(ptr(at(2)))
	entry.Session = "session-d"
	r.apply(at(3), core.DispatcherWrite{Entry: entry})
	started(ptr(at(2)))
	entry.Running = false
	r.apply(at(4), core.DispatcherWrite{Entry: entry})
	started(nil)
}

// TestWriteDispatcherRun checks that the project's dispatcher run is stored
// with the instant of the decision and replaced by the next one recorded;
// that a run whose outcome is processed becomes the last run processed and
// stops being the dispatcher run only when it is that run, also when its
// start's result has not recorded it yet; and that recording a run keeps
// the last run processed.
func TestWriteDispatcherRun(t *testing.T) {
	r := open(t)
	stored := func(want ...store.DispatcherRun) {
		t.Helper()
		got, err := r.s.DispatcherRuns(r.ctx, nil, nil)
		same(t, "dispatcher runs", got, err, want...)
	}
	r.apply(at(1), core.DispatcherRunWrite{Run: "run-d1"})
	stored(store.DispatcherRun{Project: project, Run: "run-d1", RecordedAt: at(1)})
	r.apply(at(2), core.DispatcherRunWrite{Run: "run-d2"})
	stored(store.DispatcherRun{Project: project, Run: "run-d2", RecordedAt: at(2)})
	r.apply(at(3), core.DispatcherRunWrite{Run: "run-d1", Processed: true})
	stored(store.DispatcherRun{Project: project, Run: "run-d2", Processed: "run-d1", RecordedAt: at(3)})
	r.apply(at(4), core.DispatcherRunWrite{Run: "run-d2", Processed: true})
	stored(store.DispatcherRun{Project: project, Processed: "run-d2", RecordedAt: at(4)})
	r.apply(at(5), core.DispatcherRunWrite{Run: "run-d3", Processed: true})
	stored(store.DispatcherRun{Project: project, Processed: "run-d3", RecordedAt: at(5)})
	r.apply(at(6), core.DispatcherRunWrite{Run: "run-d4"})
	stored(store.DispatcherRun{Project: project, Run: "run-d4", Processed: "run-d3", RecordedAt: at(6)})
}

// TestWriteDeliveryHeldFor checks that a delivery stores the plan change it
// is held for and drops it when it is no longer held.
func TestWriteDeliveryHeldFor(t *testing.T) {
	r := open(t)
	answer := core.Delivery{Kind: core.DeliveryAnswer, Ref: "question-a", Session: "session-a", Held: true, HeldFor: "plan change text"}
	r.apply(at(1), core.DeliveryWrite{State: answer, Item: "unit-a"})
	heldFor := func(want string) {
		t.Helper()
		got, err := r.s.Deliveries(r.ctx, nil, store.DeliveryFilter{})
		if err != nil || len(got) != 1 || string(got[0].HeldFor) != want {
			t.Errorf("deliveries %+v, %v, want HeldFor %s", got, err, want)
		}
	}
	heldFor(`"plan change text"`)
	answer.Held, answer.HeldFor = false, ""
	r.apply(at(2), core.DeliveryWrite{State: answer, Item: "unit-a"})
	heldFor("")
}

// unitALedger holds unit-a of task-a started in project.
func unitALedger() ledgerItems {
	return ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))},
	}
}

// TestWriteWithheldAndHoldCredentials checks that a unit's engine record
// keeps the withheld credential names with the plan version they come from,
// and each hold mark the credential names its hold waits for, as the loader
// reads them back, and that a later record without them clears them. Only
// names are written.
func TestWriteWithheldAndHoldCredentials(t *testing.T) {
	r := open(t)
	load := func() core.EngineRecord {
		return r.load(unitALedger(), agentRuns(), core.Scope{Units: units}).Units["unit-a"].Flow.Engine
	}
	withheld := core.EngineRecord{
		HandedPlanVersion: 2,
		Withheld:          core.WithheldCredentials{Version: 2, Names: []string{"deploy-key", "npm"}},
		Holds:             map[port.HoldID]core.HoldMark{"hold-a": {Credentials: []string{"deploy-key"}}, "hold-b": {Report: 7}},
	}
	cleared := core.EngineRecord{HandedPlanVersion: 3, Holds: map[port.HoldID]core.HoldMark{"hold-a": {}}}
	for i, rec := range []core.EngineRecord{withheld, cleared} {
		r.apply(at(i+1), core.EngineRecordWrite{Unit: "unit-a", Record: rec})
		sameJSON(t, "engine record", load(), rec)
	}
}

// TestWriteDeliveredRun checks that words delivered to a run keep the run
// and the time they reached it, that a repeated write keeps that time, that
// handing them to another run replaces both, and that words not delivered
// keep neither.
func TestWriteDeliveredRun(t *testing.T) {
	r := open(t)
	words := core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: "session-a"}
	first, again := words, words
	first.Delivered, first.DeliveredRun = true, "run-a"
	again.Delivered, again.DeliveredRun = true, "run-b"
	for i, s := range []struct {
		state core.Delivery
		at    *time.Time
	}{{words, nil}, {first, ptr(at(2))}, {first, ptr(at(2))}, {again, ptr(at(4))}, {words, nil}} {
		r.apply(at(i+1), core.DeliveryWrite{State: s.state, Item: "unit-a"})
		got := r.load(unitALedger(), agentRuns(), core.Scope{Units: units}).Units["unit-a"].Flow.Deliveries
		sameJSON(t, "deliveries", got, []core.Delivery{s.state})
		stored, err := r.s.Deliveries(r.ctx, nil, store.DeliveryFilter{Projects: []ids.ProjectID{project}})
		if err != nil || len(stored) != 1 || (stored[0].DeliveredAt == nil) != (s.at == nil) ||
			s.at != nil && !stored[0].DeliveredAt.Equal(*s.at) {
			t.Errorf("write %d: stored %+v, %v; want one delivery delivered at %v", i, stored, err, s.at)
		}
	}
}

// TestWriteRunRecord checks that a run write stores the current run of the
// sessions of its role on its object, one record per object and role, that
// a processed write records the last processed run and takes it away as the
// current run only when it is that, and keeps the current run otherwise, a
// processed write before any start included, each at the decision's
// instant.
func TestWriteRunRecord(t *testing.T) {
	r := open(t)
	engineer, reviewer := string(port.SessionKindEngineer), string(port.SessionKindReviewer)
	stored := func(want ...store.RunRecord) {
		t.Helper()
		got, err := r.s.RunRecords(r.ctx, nil, store.RunRecordFilter{})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("run records %+v, %v, want %+v", got, err, want)
		}
	}
	write := func(n int, role port.SessionKind, run ids.RunID, processed bool) {
		t.Helper()
		r.apply(at(n), core.RunWrite{Object: unitRef("unit-a"), Role: role, Run: run, Processed: processed})
	}
	write(1, port.SessionKindEngineer, "run-e1", false)
	stored(store.RunRecord{Project: project, Object: unitA, Role: engineer, Run: "run-e1", RecordedAt: at(1)})
	write(2, port.SessionKindReviewer, "run-r1", true)
	write(3, port.SessionKindEngineer, "run-e0", true)
	stored(store.RunRecord{Project: project, Object: unitA, Role: engineer, Run: "run-e1", Processed: "run-e0", RecordedAt: at(3)},
		store.RunRecord{Project: project, Object: unitA, Role: reviewer, Processed: "run-r1", RecordedAt: at(2)})
	write(4, port.SessionKindEngineer, "run-e1", true)
	write(5, port.SessionKindReviewer, "run-r2", false)
	stored(store.RunRecord{Project: project, Object: unitA, Role: engineer, Processed: "run-e1", RecordedAt: at(4)},
		store.RunRecord{Project: project, Object: unitA, Role: reviewer, Run: "run-r2", Processed: "run-r1", RecordedAt: at(5)})
}

// TestWriteQueueRef checks that what an entry is about is stored in the
// item's payload when the entry is added and when it is changed, that an
// entry without it stores no payload, and that an entry whose No is 0 is an
// add, as the store numbers it.
func TestWriteQueueRef(t *testing.T) {
	r := open(t)
	asked := core.QueueEntry{Origin: flow.OriginQuestion, Units: units, Since: at(1), Ref: "question-a"}
	plain := core.QueueEntry{Origin: flow.OriginNeverMet, Units: units, Since: at(1)}
	r.apply(at(1), core.QueueWrite{Task: "task-a", Entry: asked}, core.QueueWrite{Task: "task-a", Entry: plain})
	got, err := r.s.QueueItems(r.ctx, nil, store.QueueFilter{Boxes: []string{records.BoxArchitect}})
	same(t, "added entries", got, err,
		store.QueueItem{
			Project: project, No: 1, Owner: task, Box: records.BoxArchitect, Kind: string(flow.OriginQuestion),
			Units: units, Payload: json.RawMessage(`{"ref":"question-a"}`), CreatedAt: at(1),
		},
		store.QueueItem{
			Project: project, No: 2, Owner: task, Box: records.BoxArchitect, Kind: string(flow.OriginNeverMet),
			Units: units, CreatedAt: at(1),
		})

	asked.No, asked.Ref = 1, "question-b"
	plain.No, plain.Ref = 2, "pending-c"
	r.apply(at(2), core.QueueWrite{Task: "task-a", Entry: asked}, core.QueueWrite{Task: "task-a", Entry: plain})
	got, err = r.s.QueueItems(r.ctx, nil, store.QueueFilter{Boxes: []string{records.BoxArchitect}})
	same(t, "changed entries", got, err,
		store.QueueItem{
			Project: project, No: 1, Owner: task, Box: records.BoxArchitect, Kind: string(flow.OriginQuestion),
			Units: units, Payload: json.RawMessage(`{"ref":"question-b"}`), CreatedAt: at(1),
		},
		store.QueueItem{
			Project: project, No: 2, Owner: task, Box: records.BoxArchitect, Kind: string(flow.OriginNeverMet),
			Units: units, Payload: json.RawMessage(`{"ref":"pending-c"}`), CreatedAt: at(1),
		})

	asked.Ref = ""
	r.apply(at(3), core.QueueWrite{Task: "task-a", Entry: asked})
	got, err = r.s.QueueItems(r.ctx, nil, store.QueueFilter{Boxes: []string{records.BoxArchitect}})
	if err != nil || len(got) != 2 || len(got[0].Payload) != 0 {
		t.Errorf("entry whose ref was cleared: %+v, %v, want no payload", got, err)
	}
}
