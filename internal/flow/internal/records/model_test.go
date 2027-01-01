package records_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// fixedLedger is a modelcheck.LedgerModel whose values stay those of the
// snapshot the world starts from: it refuses every write.
type fixedLedger struct{}

func (fixedLedger) Seed(*core.Snapshot) error { return nil }

func (fixedLedger) Apply(port.LedgerWrite, time.Time) (port.WriteResult, []port.LedgerChange, error) {
	return port.WriteResult{}, nil, errors.New("the fixed ledger takes no writes")
}

func (fixedLedger) Fill(*core.Snapshot) error { return nil }

func (l fixedLedger) Clone() modelcheck.LedgerModel { return l }

func (fixedLedger) AppendKey(buf []byte) []byte { return buf }

// TestModelApplyMatchesStore checks that a registration plan that adds,
// changes and removes each record a snapshot carries gives the same units,
// tasks, reports and project view applied by the model as written to flow's
// store and loaded again, so the model checks the engine the store holds.
func TestModelApplyMatchesStore(t *testing.T) {
	r := open(t)
	spec := &flow.SubmitRequirement{Project: project, Statement: "a page", TargetBranch: "main"}
	entry := core.QueueEntry{Origin: flow.OriginQuestion, Units: units, Since: at(1)}
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Units: units, Since: at(1)}
	item := core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: at(1)}
	question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "question-a", Session: "session-a"}
	report := core.ReportView{ID: "report-a", FromProject: otherProject, FromTask: "task-o", Content: "fix", Progress: flow.ReportTriaging}
	batch := core.Batch{
		Task: "task-a", Stage: flow.BatchCollating, Members: []flow.BatchUnit{{Unit: "unit-a", Version: 2}}, Since: at(1),
		Run: "run-d", Interfaces: 1, Reasons: []string{"no file"},
		Notes: []core.MemberNote{{Unit: "unit-a", Depth: 1, Conclusion: kinds.PlanConclusionWait, Explanation: "waits"}},
	}
	collate := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: at(1)}
	fault := core.FaultRecord{Step: core.FaultInvestigating, Since: at(1)}
	r.apply(at(1),
		core.RequirementWrite{Requirement: "req-a", Spec: spec, Words: "a page", Control: "conv-a:submit", Conversation: "conv-a"},
		core.QueueWrite{Task: "task-a", Entry: entry}, core.MailboxWrite{Task: "task-a", Entry: mail},
		core.EngineerItemWrite{Unit: "unit-a", Item: item}, core.DeliveryWrite{State: question, Item: "unit-a"},
		core.ReportWrite{Record: report}, core.BatchWrite{Batch: batch}, core.DispatcherWrite{Entry: collate},
		core.FaultWrite{Branch: "release", Record: fault})
	tv := taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))
	tv.Origin = port.Origin{Requirement: "req-a"}
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": tv},
		open:  []port.ItemInfo{info("unit-a", "task-a", port.StatusStarted), taskInfo("task-a", port.StatusStarted)},
	}
	load := func() *core.Snapshot {
		return r.loadIn(project, l.port(), agentRuns(), branches(), core.Scope{Whole: true})
	}
	w, err := modelcheck.NewWorld(load(), fixedLedger{})
	if err != nil {
		t.Fatalf("NewWorld: %v", err)
	}
	w.Sessions = map[ids.SessionID]modelcheck.Session{"session-a": {Role: modelcheck.RoleEngineer, Object: unitRef("unit-a")}}

	entry.No, entry.Taken, question.Delivered, report.Progress = 1, "run-t", true, flow.ReportAccepted
	batch.No, batch.Stage, collate.No, collate.Session, collate.Running = 1, flow.BatchPassed, 1, "session-d", true
	held := core.Delivery{Kind: core.DeliveryAnswer, Ref: "answer-a", Session: "session-a", Held: true, HeldFor: "plan change"}
	plan := core.Plan{Row: "design-flow#核心数据结构|every record", Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.RequirementWrite{Requirement: "req-a", Withdrawn: true},
		core.ReportWrite{Record: report},
		core.ReportWrite{Record: core.ReportView{ID: "report-b", FromProject: otherProject, FromTask: "task-o", Content: "add", Progress: flow.ReportTriaging}},
		core.PolicyWrite{Policy: flow.Policy{Engineers: 2, Retention: time.Hour}},
		core.PauseWrite{At: at(50)},
		core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopUsageLimit, Since: at(50), RetryAt: ptr(at(60))}},
		core.QueueWrite{Task: "task-a", Entry: entry},
		core.QueueWrite{Task: "task-a", Entry: core.QueueEntry{Origin: flow.OriginNeverMet, Units: units, Dependency: &dependsOn, Since: at(50)}},
		core.MailboxWrite{Task: "task-a", Entry: mail, Removed: true},
		core.MailboxWrite{Task: "task-a", Entry: core.MailboxEntry{Kind: flow.MailboxLanded, Units: units, Since: at(50)}},
		core.EngineerItemWrite{Unit: "unit-a", Item: item, Removed: true},
		core.EngineerItemWrite{Unit: "unit-a", Item: core.EngineerItem{Kind: flow.EngineerItemScheduledLook, Since: at(50)}},
		core.DeliveryWrite{State: question, Item: "unit-a"},
		core.DeliveryWrite{State: held, Item: "unit-a"},
		core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: "session-a"}, Item: "unit-a"},
		core.WorktreeWrite{Unit: "unit-a", Record: core.WorktreeRecord{Needed: true, Ready: true, StartCommit: "c0ffee"}},
		core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{HandedPlanVersion: 2, UrgentBranch: "main"}},
		core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true},
		core.TrainRecordWrite{Unit: "unit-a", Record: core.TrainRecord{
			Approval: "approval-a", Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain,
		}},
		core.BatchWrite{Batch: batch},
		core.BatchWrite{Batch: core.Batch{No: 1, Task: "task-a", Stage: flow.BatchPassed, Members: batch.Members, Since: at(1), Run: "run-d"}},
		core.BatchWrite{Batch: core.Batch{Task: "task-a", Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: "unit-a", Version: 3}}, Since: at(50)}},
		core.DispatcherWrite{Entry: collate, Settled: true},
		core.DispatcherWrite{Entry: core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: at(50)}},
		core.FaultWrite{Branch: "main", Record: core.FaultRecord{Step: core.FaultInvestigating, Since: at(50)}},
		core.FaultWrite{Branch: "release", Ended: true},
	}}
	if err = w.ApplyPlan(plan, unitRef("unit-a"), &modelcheck.Applied{}); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}
	err = r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for _, fw := range plan.Flow {
			if werr := r.w.Write(ctx, tx, project, fw, w.Snapshot.Now); werr != nil {
				return werr
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	got, want := load(), w.Snapshot
	// The model keeps an entry a write adds unnumbered, where the store numbers
	// it, and gives a report a write adds no run state, where the loader reads
	// none; the comparison takes the store's number and none for those.
	storeNumbers(want.Tasks["task-a"].Queue, got.Tasks["task-a"].Queue, func(e *core.QueueEntry) *int64 { return &e.No })
	storeNumbers(want.ProjectView.Batches, got.ProjectView.Batches, func(b *core.Batch) *int64 { return &b.No })
	storeNumbers(want.ProjectView.DispatcherQueue, got.ProjectView.DispatcherQueue, func(e *core.DispatcherEntry) *int64 { return &e.No })
	for _, rep := range want.Reports {
		if rep.Run == "" {
			rep.Run = flow.RunNone
		}
	}
	// The model does not list the held deliveries of the project view; they
	// are the held ones among the units' deliveries.
	for _, d := range want.Units["unit-a"].Flow.Deliveries {
		if d.Held {
			want.ProjectView.Held = append(want.ProjectView.Held, core.HeldDelivery{Owner: unitRef("unit-a"), Delivery: d})
		}
	}
	sameJSON(t, "units", got.Units, want.Units)
	sameJSON(t, "tasks", got.Tasks, want.Tasks)
	sameJSON(t, "reports", got.Reports, want.Reports)
	sameJSON(t, "project view", got.ProjectView, want.ProjectView)
}

// storeNumbers gives each entry of model that no numbers the number of the
// entry at its place in stored.
func storeNumbers[T any](model, stored []T, no func(*T) *int64) {
	for i := range min(len(model), len(stored)) {
		if *no(&model[i]) == 0 {
			*no(&model[i]) = *no(&stored[i])
		}
	}
}
