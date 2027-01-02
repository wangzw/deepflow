package records_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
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

// storeStall writes x to the store in tx at at as the processing line does,
// under the key it gives a write that names no dispatch-stop reason and no
// deferred input.
func (r rig) storeStall(ctx context.Context, tx *gorm.DB, x core.StallWrite, at time.Time) error {
	parts := []string{string(x.Kind), string(x.Object.Kind), x.Object.ID}
	if x.Run != "" {
		parts = append(parts, string(x.Run))
	}
	key := strings.Join(parts, "/")
	if x.Cleared {
		_, err := r.s.ClearStall(ctx, tx, project, key, at)
		return err
	}
	_, _, err := r.s.AddStall(ctx, tx, store.Stall{
		Project: project, Key: key, Kind: string(x.Kind), Object: store.Object{Kind: string(x.Object.Kind), ID: x.Object.ID},
		Run: x.Run, Detail: x.Detail, RecordedAt: at,
	})
	return err
}

// TestModelApplyMatchesStore checks that a registration plan that adds,
// changes and removes each record a snapshot carries gives the same units,
// tasks, reports with their run records, project view with its open stall
// records, and sessions applied by the model as written to flow's store and
// loaded again, and the same runs where the model still keeps them, so the
// model checks the engine the store holds. Clearing a no-valid-result stall
// record starts its session's count again, a recorded stop-run action shows
// its run as asked to stop and the unit whose current run it is as stop
// requested, and a session shows the plan version its done start recorded.
func TestModelApplyMatchesStore(t *testing.T) {
	r := open(t)
	spec := &flow.SubmitRequirement{Project: project, Statement: "a page", TargetBranch: "main"}
	entry := core.QueueEntry{Origin: flow.OriginQuestion, Units: units, Since: at(1), Ref: "question-a"}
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
		core.DispatcherRunWrite{Run: "run-d"}, core.FaultWrite{Branch: "release", Record: fault},
		core.GrantWrite{Grant: "grant-a", Terms: &flow.GrantTerms{Scope: "push", Until: ptr(at(90)), Credentials: []string{"deploy"}}, Words: "may push", Control: "conv-a:grant"},
		core.InstructionWrite{Instruction: "instruction-a", Words: "prefer small units", Control: "conv-a:add"})
	a1 := ended(run("run-a1", "session-a", port.SessionKindEngineer, project, "unit-a", 2), port.OutcomeInvalidResult, 3)
	a2 := ended(run("run-a2", "session-a", port.SessionKindEngineer, project, "unit-a", 4), port.OutcomeNoResult, 5)
	a3 := run("run-a3", "session-a", port.SessionKindEngineer, project, "unit-a", 6)
	b1 := ended(run("run-b1", "session-b", port.SessionKindReviewer, project, "unit-a", 7), port.OutcomeNoResult, 8)
	r.doneStart("start-engineer:unit-a:3", core.ActionStartEngineer, obj(flow.ObjectUnit, "unit-a"), 6, "session-a", "run-a3", 2)
	r.apply(at(6), core.RunWrite{Object: unitRef("unit-a"), Role: port.SessionKindEngineer, Run: "run-a3"})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for i, x := range []core.StallWrite{
			{Kind: flow.StallNoValidResult, Object: unitRef("unit-a"), Run: "run-a2", Detail: "2 runs in a row without a valid result"},
			{Kind: flow.StallRunSilent, Object: unitRef("unit-a"), Run: "run-a3", Detail: "no output"},
			{Kind: flow.StallPlanCopyMismatch, Object: unitRef("unit-a"), Detail: "plan copy differs"},
		} {
			if err := r.storeStall(ctx, tx, x, at(5+i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("stalls: %v", err)
	}
	tv := taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))
	tv.Origin = port.Origin{Requirement: "req-a"}
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": tv},
		open:  []port.ItemInfo{info("unit-a", "task-a", port.StatusStarted), taskInfo("task-a", port.StatusStarted)},
	}
	load := func() *core.Snapshot {
		agent := sessionAgent(map[ids.SessionID]port.SessionState{"session-b": port.SessionStateEnded}, a1, a2, a3, b1)
		return r.loadIn(project, l.port(), agent, branches(), core.Scope{Whole: true})
	}
	w, err := modelcheck.NewWorld(load(), fixedLedger{})
	if err != nil {
		t.Fatalf("NewWorld: %v", err)
	}
	// The mailbox entry and the thing for the engineer written first took
	// numbers of the queue's scope that the snapshot does not show.
	stored, err := r.s.QueueItems(r.ctx, nil, store.QueueFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("QueueItems: %v", err)
	}
	for _, q := range stored {
		w.Numbers.QueueItems = max(w.Numbers.QueueItems, q.No)
	}

	entry.No, entry.Taken, question.Delivered, report.Progress = 1, "run-t", true, flow.ReportAccepted
	batch.No, batch.Stage, collate.No, collate.Session, collate.Running = 1, flow.BatchPassed, 1, "session-d", true
	held := core.Delivery{Kind: core.DeliveryAnswer, Ref: "answer-a", Session: "session-a", Held: true, HeldFor: "plan change"}
	plan := core.Plan{Row: "design-flow#核心数据结构|every record", Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.RequirementWrite{Requirement: "req-a", Withdrawn: true},
		core.ReportWrite{Record: report},
		core.ReportWrite{Record: core.ReportView{ID: "report-b", FromProject: otherProject, FromTask: "task-o", Content: "add", Progress: flow.ReportTriaging}},
		core.PolicyWrite{Policy: flow.Policy{Engineers: 2, Retention: time.Hour}},
		core.PauseWrite{At: at(50)},
		core.DispatchStopWrite{Stop: core.DispatchStop{
			Reason: flow.DispatchStopUsageLimit, Since: at(50), RetryAt: ptr(at(60)), ResetAt: ptr(at(60)), Detail: "rate limited",
			Trial: ptr(unitRef("unit-a")), TrialAt: ptr(at(50)),
		}},
		core.QueueWrite{Task: "task-a", Entry: entry},
		core.MailboxWrite{Task: "task-a", Entry: mail, Removed: true},
		core.MailboxWrite{Task: "task-a", Entry: core.MailboxEntry{Kind: flow.MailboxLanded, Units: units, Since: at(50)}},
		core.EngineerItemWrite{Unit: "unit-a", Item: item, Removed: true},
		core.EngineerItemWrite{Unit: "unit-a", Item: core.EngineerItem{Kind: flow.EngineerItemScheduledLook, Since: at(50)}},
		// Added after the mailbox entry and the thing for the engineer, the
		// new queue entry's number shows that both took numbers of its scope.
		core.QueueWrite{Task: "task-a", Entry: core.QueueEntry{Origin: flow.OriginNeverMet, Units: units, Dependency: &dependsOn, Since: at(50)}},
		core.DeliveryWrite{State: question, Item: "unit-a"},
		core.DeliveryWrite{State: held, Item: "unit-a"},
		core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: "session-a", Delivered: true, DeliveredRun: "run-e"}, Item: "unit-a"},
		core.WorktreeWrite{Unit: "unit-a", Record: core.WorktreeRecord{
			Needed: true, Ready: true, StartCommit: "c0ffee", Path: ".workflow/units/unit-a/worktree",
			Branch: "unit/unit-a", RequestedBy: core.WorktreeByPlan, PreparedAt: ptr(at(50)),
		}},
		core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{
			HandedPlanVersion: 2, UrgentBranch: "main", Withheld: core.WithheldCredentials{Version: 2, Names: []string{"npm"}},
			Holds:     map[port.HoldID]core.HoldMark{"hold-c": {Credentials: []string{"npm"}}},
			Revisit:   &core.Revisit{Key: "revisit/unit-a", At: at(60), Run: "run-a", Submission: "submission-a", Resumes: 1, First: at(55)},
			Concluded: "session-a",
		}},
		core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true, Unconcluded: []ids.RunID{"run-u", "run-v"}, Missing: "the plan is missing"},
		core.TrainRecordWrite{Unit: "unit-a", Record: core.TrainRecord{
			Approval: "approval-a", Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain,
		}},
		core.BatchWrite{Batch: batch},
		core.BatchWrite{Batch: core.Batch{No: 1, Task: "task-a", Stage: flow.BatchPassed, Members: batch.Members, Since: at(1), Run: "run-d"}},
		core.BatchWrite{Batch: core.Batch{Task: "task-a", Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: "unit-a", Version: 3}}, Since: at(50)}},
		core.DispatcherWrite{Entry: collate, Settled: true},
		core.DispatcherWrite{Entry: core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: at(50)}},
		core.DispatcherRunWrite{Run: "run-d", Processed: true},
		core.DispatcherRunWrite{Run: "run-e"},
		core.FaultWrite{Branch: "main", Record: core.FaultRecord{Step: core.FaultInvestigating, Since: at(50)}},
		core.FaultWrite{Branch: "release", Ended: true},
		core.GrantWrite{Grant: "grant-a", Revoked: true, Control: "conv-a:revoke"},
		core.GrantWrite{Grant: "grant-b", Terms: &flow.GrantTerms{Scope: "comment", UntilRevoked: true}, Words: "may comment", Control: "conv-a:grant-b"},
		core.InstructionWrite{Instruction: "instruction-a", Deleted: true, Control: "conv-a:delete"},
		core.InstructionWrite{Instruction: "instruction-b", Words: "prefer review", Control: "conv-a:add-b"},
		core.StallWrite{Kind: flow.StallNoValidResult, Object: unitRef("unit-a"), Run: "run-a2", Cleared: true},
		core.StallWrite{Kind: flow.StallRunSilent, Object: unitRef("unit-a"), Run: "run-a3", Cleared: true},
		core.StallWrite{Kind: flow.StallRunNotStopping, Object: unitRef("unit-a"), Run: "run-a3", Detail: "no exit"},
		core.StallWrite{Kind: flow.StallRetryLimit, Object: core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}, Detail: "start-architect"},
		core.StallWrite{Kind: flow.StallNoValidResult, Object: unitRef("unit-a"), Run: "run-b1", Detail: "1 run without a valid result"},
		core.RunWrite{Object: unitRef("unit-a"), Role: port.SessionKindReviewer, Run: "run-b1", Processed: true},
		core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}, Role: port.SessionKindArchitect, Run: "run-t1"},
		core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-a"}, Role: port.SessionKindTriager, Run: "run-g1"},
		core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-b"}, Role: port.SessionKindTriager, Run: "run-g2"},
		core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-a"}, Role: port.SessionKindTriager, Run: "run-g1", Processed: true},
	}}
	if err = w.ApplyPlan(plan, unitRef("unit-a"), &modelcheck.Applied{}); err != nil {
		t.Fatalf("ApplyPlan: %v", err)
	}
	// The stop-run action is recorded beside the plan, as the project here is
	// not an identifier core.Action.Validate accepts.
	stop := core.StopRunAction(project, "session-a", "run-a3")
	w.Actions = append(w.Actions, modelcheck.ActionRecord{Action: stop, Phase: modelcheck.PhaseRecorded})
	if err = w.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	err = r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for _, fw := range plan.Flow {
			var werr error
			if x, ok := fw.(core.StallWrite); ok {
				werr = r.storeStall(ctx, tx, x, w.Snapshot.Now)
			} else {
				werr = r.w.Write(ctx, tx, project, fw, w.Snapshot.Now)
			}
			if werr != nil {
				return werr
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	r.action(string(stop.Key), stop.Kind, obj(flow.ObjectSession, "session-a"), 50, false)
	got, want := load(), w.Snapshot
	sameJSON(t, "units", got.Units, want.Units)
	sameJSON(t, "tasks", got.Tasks, want.Tasks)
	sameJSON(t, "reports", got.Reports, want.Reports)
	sameJSON(t, "project view", got.ProjectView, want.ProjectView)
	sameJSON(t, "sessions", got.Sessions, want.Sessions)
	// The model keeps only the runs a decision or the count still reads: not
	// run-a1 once its session's count starts again.
	sameJSON(t, "runs the model keeps", slices.Sorted(maps.Keys(want.Runs)), []ids.RunID{"run-a2", "run-a3", "run-b1"})
	for id, v := range want.Runs {
		sameJSON(t, "run "+string(id), got.Runs[id], v)
	}
}
