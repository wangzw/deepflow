package modelcheck_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project = ids.ProjectID("0190a0b2-0000-7000-8000-0000000000b1")
	unit    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b2")
	task    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b3")
	report  = ids.ReportID("0190a0b2-0000-7000-8000-0000000000b4")
	session = ids.SessionID("0190a0b2-0000-7000-8000-0000000000b5")
	row     = "design-flow#单元的判定表|fixture"
)

var (
	t0      = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	t1, t2  = t0.Add(time.Hour), t0.Add(2 * time.Hour)
	unitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
)

// newWorld returns a world of one project at t0: a unit implementing, its
// task waiting for units and a report being triaged; the unit's engineer
// session is started.
func newWorld(t *testing.T) *modelcheck.World {
	t.Helper()
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
		coretest.WithReport(report, flow.ReportTriaging),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	w.Sessions = map[ids.SessionID]modelcheck.Session{session: {Role: modelcheck.RoleEngineer, Object: unitRef}}
	return w
}

func plan(flows []core.FlowWrite, actions ...core.Action) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictApply, Flow: flows, Actions: actions}
}

func apply(t *testing.T, w *modelcheck.World, flows ...core.FlowWrite) {
	t.Helper()
	var out modelcheck.Applied
	if err := w.ApplyPlan(plan(flows), unitRef, &out); err != nil {
		t.Fatalf("apply %T: %v", flows[0], err)
	}
}

func action(kind core.ActionKind, key string) core.Action {
	return core.Action{Kind: kind, Project: project, Object: unitRef, Key: ids.IdempotencyKey(key)}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, want %+v", what, got, want)
	}
}

// bogus is a FlowWrite of a type the core does not declare.
type bogus struct{ core.FlowWrite }

// TestApplyFlowWrites applies each FlowWrite type to the snapshot field or
// record holding it (design-flow "核心数据结构"), checks that the cases, the
// applier's type switch and the core's declarations name the same types, and
// that the applier handles every field of core.Plan and core.Next.
func TestApplyFlowWrites(t *testing.T) {
	u := func(w *modelcheck.World) *core.UnitView { return w.Snapshot.Units[unit] }
	k := func(w *modelcheck.World) *core.TaskView { return w.Snapshot.Tasks[task] }
	pv := func(w *modelcheck.World) *core.ProjectView { return &w.Snapshot.ProjectView }
	cases := []struct {
		of     core.FlowWrite
		writes []core.FlowWrite
		check  func(*testing.T, *modelcheck.World)
	}{
		{
			core.ControlResultWrite{},
			[]core.FlowWrite{core.ControlResultWrite{Control: "control-1", Reply: flow.ControlReply{Reason: "r"}}},
			func(t *testing.T, w *modelcheck.World) {
				equal(t, "control result", w.Records.Controls["control-1"], flow.ControlReply{Reason: "r"})
			},
		},
		{core.RequirementWrite{}, []core.FlowWrite{
			core.RequirementWrite{
				Requirement: coretest.Requirement, Spec: &flow.SubmitRequirement{}, Words: "w",
				Control: "control-1", Conversation: coretest.Conversation,
			},
			core.RequirementWrite{Requirement: coretest.Requirement, Withdrawn: true},
		}, func(t *testing.T, w *modelcheck.World) {
			r := w.Records.Requirements[coretest.Requirement]
			equal(t, "requirement words, withdrawn", []any{r.Words, r.Withdrawn}, []any{"w", true})
			equal(t, "task withdrawing", k(w).RequirementWithdrawn, true)
		}},
		{core.ReportWrite{}, []core.FlowWrite{core.ReportWrite{Record: core.ReportView{
			ID: report, Content: "changed", Progress: flow.ReportAccepted, Tasks: []ids.ItemID{task}, Run: flow.RunRunning,
		}}}, func(t *testing.T, w *modelcheck.World) {
			r := w.Snapshot.Reports[report]
			equal(t, "report content, progress, tasks, run", []any{r.Content, r.Progress, len(r.Tasks), r.Run},
				[]any{"changed", flow.ReportAccepted, 0, flow.RunState("")})
		}},
		{core.GrantWrite{}, []core.FlowWrite{
			core.GrantWrite{Grant: "grant-1", Terms: &flow.GrantTerms{Until: &t2, Credentials: []string{"NPM_TOKEN"}}, Words: "w", Control: "give-1"},
			core.GrantWrite{Grant: "grant-2", Terms: &flow.GrantTerms{UntilRevoked: true}, Words: "w2", Control: "give-2"},
			core.GrantWrite{Grant: "grant-1", Revoked: true, Control: "revoke-1"},
		}, func(t *testing.T, w *modelcheck.World) {
			g := w.Records.Grants["grant-1"]
			equal(t, "grant words, revoked", []any{g.Words, g.Revoked}, []any{"w", true})
			equal(t, "project grants", pv(w).Grants, []core.GrantRecord{
				{ID: "grant-1", Until: &t2, Credentials: []string{"NPM_TOKEN"}, Revoked: true}, {ID: "grant-2"},
			})
			unknown := core.GrantWrite{Grant: "grant-3", Revoked: true, Control: "revoke-3"}
			if err := w.ApplyPlan(plan([]core.FlowWrite{unknown}), unitRef, &modelcheck.Applied{}); err == nil {
				t.Error("revoking a grant never stored was applied")
			}
		}},
		{core.InstructionWrite{}, []core.FlowWrite{
			core.InstructionWrite{Instruction: "instruction-1", Words: "w", Control: "add-1"},
			core.InstructionWrite{Instruction: "instruction-2", Words: "w2", Control: "add-2"},
			core.InstructionWrite{Instruction: "instruction-1", Deleted: true, Control: "delete-1"},
		}, func(t *testing.T, w *modelcheck.World) {
			in := w.Records.Instructions["instruction-1"]
			equal(t, "instruction words, deleted", []any{in.Words, in.Deleted}, []any{"w", true})
			equal(t, "project instructions", pv(w).Instructions, []core.InstructionRecord{
				{ID: "instruction-1", Deleted: true}, {ID: "instruction-2"},
			})
			unknown := core.InstructionWrite{Instruction: "instruction-3", Deleted: true, Control: "delete-3"}
			if err := w.ApplyPlan(plan([]core.FlowWrite{unknown}), unitRef, &modelcheck.Applied{}); err == nil {
				t.Error("deleting an instruction never stored was applied")
			}
		}},
		{
			core.PolicyWrite{},
			[]core.FlowWrite{core.PolicyWrite{Policy: flow.Policy{Engineers: 3}}},
			func(t *testing.T, w *modelcheck.World) { equal(t, "engineers", pv(w).Policy.Engineers, 3) },
		},
		{core.PauseWrite{}, []core.FlowWrite{core.PauseWrite{At: t1}}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "paused since", pv(w).PausedSince, &t1)
			apply(t, w, core.PauseWrite{At: t2, Resumed: true})
			equal(t, "paused since after resuming", pv(w).PausedSince, (*time.Time)(nil))
		}},
		{core.DispatchStopWrite{}, []core.FlowWrite{
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopLoginExpired, Since: t0, RetryAt: &t1}},
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopUsageLimit, Since: t0}},
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopLoginExpired, RetryAt: &t2}},
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: flow.DispatchStopUsageLimit}, End: &t1},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "dispatch stops", pv(w).DispatchStops,
				[]core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: t0, RetryAt: &t2}})
			trial := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
			apply(t, w, core.DispatchStopWrite{Stop: core.DispatchStop{
				Reason: flow.DispatchStopLoginExpired, RetryAt: &t1, ResetAt: &t2, Detail: "limit", Trial: &trial, TrialAt: &t0,
			}})
			equal(t, "dispatch stops after a retry", pv(w).DispatchStops, []core.DispatchStop{{
				Reason: flow.DispatchStopLoginExpired, Since: t0, RetryAt: &t1, ResetAt: &t2, Detail: "limit", Trial: &trial, TrialAt: &t0,
			}})
		}},
		{core.QueueWrite{}, []core.FlowWrite{
			core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 1}},
			core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 2}},
			core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 1, Taken: "run-1"}},
			core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 2}, Removed: true},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "queue", k(w).Queue, []core.QueueEntry{{No: 1, Taken: "run-1"}})
		}},
		{core.MailboxWrite{}, []core.FlowWrite{
			core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: flow.MailboxApproved, Since: t0}},
			core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: flow.MailboxLanded, Since: t0}},
			core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: flow.MailboxApproved, Since: t0}, Removed: true},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "mailbox", k(w).Mailbox, []core.MailboxEntry{{Kind: flow.MailboxLanded, Since: t0}})
		}},
		{core.EngineerItemWrite{}, []core.FlowWrite{
			core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: t0}},
			core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: t0}},
			core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: t0}, Removed: true},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "for the engineer", u(w).Flow.ForEngineer, []core.EngineerItem{{Kind: flow.EngineerItemAnswers, Since: t0}})
		}},
		{core.DeliveryWrite{}, []core.FlowWrite{
			core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryWords, Ref: "tell-1", Session: session}},
			core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryWords, Ref: "tell-1", Session: session, Delivered: true, Answered: true}, Answer: "done"},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "unit deliveries", u(w).Flow.Deliveries,
				[]core.Delivery{{Kind: core.DeliveryWords, Ref: "tell-1", Session: session, Delivered: true, Answered: true}})
			equal(t, "answer", w.Records.Deliveries[modelcheck.DeliveryRef{Kind: core.DeliveryWords, Ref: "tell-1"}].Answer, "done")
			stranger := core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-1", Session: "other"}}
			if err := w.ApplyPlan(plan([]core.FlowWrite{stranger}), unitRef, &modelcheck.Applied{}); err == nil {
				t.Error("a delivery for a session the world did not start was applied")
			}
		}},
		{
			core.WorktreeWrite{},
			[]core.FlowWrite{core.WorktreeWrite{Unit: unit, Record: core.WorktreeRecord{Needed: true, Ready: true}}},
			func(t *testing.T, w *modelcheck.World) {
				equal(t, "worktree", u(w).Flow.Worktree, &core.WorktreeRecord{Needed: true, Ready: true})
			},
		},
		{core.EngineRecordWrite{}, []core.FlowWrite{
			core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{HandedPlanVersion: 2, UrgentBranch: "main"}},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "handed version", u(w).Flow.Engine.HandedPlanVersion, 2)
			equal(t, "urgent units", pv(w).Urgent, map[string][]ids.ItemID{"main": {unit}})
			apply(t, w, core.WorktreeWrite{Unit: unit}, core.TrainRecordWrite{Unit: unit}, core.EngineRecordWrite{Unit: unit, Ended: true})
			equal(t, "records after the end", []any{u(w).Flow.Engine, u(w).Flow.Worktree, u(w).Flow.Train, len(pv(w).Urgent)},
				[]any{core.EngineRecord{}, (*core.WorktreeRecord)(nil), (*core.TrainRecord)(nil), 0})
		}},
		{core.TaskRecordWrite{}, []core.FlowWrite{core.TaskRecordWrite{Task: task}}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "architect returned", k(w).ArchitectReturned, false)
			equal(t, "recorded", k(w).Recorded, true)
			apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true})
			equal(t, "architect returned", k(w).ArchitectReturned, true)
			apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true, Unconcluded: []ids.RunID{"run-1"}, Missing: "the plan"})
			equal(t, "unconcluded runs", k(w).Unconcluded, []ids.RunID{"run-1"})
			equal(t, "missing", k(w).Missing, "the plan")
			apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true})
			equal(t, "unconcluded runs cleared", len(k(w).Unconcluded), 0)
			equal(t, "missing cleared", k(w).Missing, "")
			apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true, Ended: true})
			equal(t, "architect returned after the end", k(w).ArchitectReturned, false)
			equal(t, "recorded after the end", k(w).Recorded, false)
		}},
		{
			core.TrainRecordWrite{},
			[]core.FlowWrite{core.TrainRecordWrite{Unit: unit, Record: core.TrainRecord{Hold: core.TrainHoldAsked}}},
			func(t *testing.T, w *modelcheck.World) {
				equal(t, "train record", u(w).Flow.Train, &core.TrainRecord{Hold: core.TrainHoldAsked})
			},
		},
		{core.ActionWrite{}, nil, func(t *testing.T, w *modelcheck.World) {
			a := action(core.ActionStartEngineer, "start-1")
			if err := w.ApplyPlan(plan(nil, a), unitRef, &modelcheck.Applied{}); err != nil {
				t.Fatalf("record: %v", err)
			}
			if len(w.Actions) != 1 {
				t.Fatalf("%d action records, want 1", len(w.Actions))
			}
			w.Actions[0].Status, w.Actions[0].Counted, w.Actions[0].Failures, w.Actions[0].NextTryAt = core.StatusRetryLimit, 3, 3, t1
			apply(t, w, core.ActionWrite{Action: a.Ref(), Restart: true})
			r := w.Actions[0]
			equal(t, "restarted status, counted, failures, next try, phase", []any{r.Status, r.Counted, r.Failures, r.NextTryAt, r.Phase},
				[]any{core.ActionStatus(""), 0, 3, time.Time{}, modelcheck.PhaseRecorded})
			apply(t, w, core.ActionWrite{Action: a.Ref()})
			equal(t, "finished phase, advancing", []any{w.Actions[0].Phase, u(w).Flow.Advancing},
				[]any{modelcheck.PhaseFinished, (*core.ActionRef)(nil)})
			other := core.ActionWrite{Action: action(core.ActionStartReview, "never-recorded").Ref()}
			if err := w.ApplyPlan(plan([]core.FlowWrite{other}), unitRef, &modelcheck.Applied{}); err == nil {
				t.Error("an action write for an action never recorded was applied")
			}
		}},
		{core.TimerWrite{}, []core.FlowWrite{
			core.TimerWrite{Key: "look", Kind: core.InputTimerRevisit, Object: unitRef, At: t1, Payload: json.RawMessage(`{"n":1}`)},
			core.TimerWrite{Key: "fetch", Kind: core.InputTimerFetchTargetBranch, Object: core.ObjectRef{Kind: core.ObjectTargetBranch, ID: "main"}, At: t2},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "look payload", string(w.Timers["look"].Payload), `{"n":1}`)
			equal(t, "next look", u(w).Flow.NextLook, &t1)
			apply(t, w, core.TimerWrite{Key: "look", Cancelled: true})
			equal(t, "next look after cancelling", u(w).Flow.NextLook, (*time.Time)(nil))
			equal(t, "timers left", len(w.Timers), 1)
		}},
		{
			core.StallWrite{},
			[]core.FlowWrite{core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Detail: "d"}},
			func(t *testing.T, w *modelcheck.World) {
				equal(t, "stalls", len(w.Records.Stalls), 1)
				apply(t, w, core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Cleared: true})
				equal(t, "stalls after clearing", len(w.Records.Stalls), 0)
			},
		},
		{core.BatchWrite{}, []core.FlowWrite{
			core.BatchWrite{Batch: core.Batch{No: 1, Task: task}},
			core.BatchWrite{Batch: core.Batch{No: 2}},
			core.BatchWrite{Batch: core.Batch{No: 1, Stage: flow.BatchCollating}},
			core.BatchWrite{Batch: core.Batch{No: 2}, Settled: true},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "batches", pv(w).Batches, []core.Batch{{No: 1, Stage: flow.BatchCollating}})
		}},
		{core.DispatcherWrite{}, []core.FlowWrite{
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation}},
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 2, Kind: flow.DispatcherFaultInvestigation, Branch: "main"}},
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Session: session}},
			core.DispatcherWrite{Entry: core.DispatcherEntry{No: 2}, Settled: true},
		}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "dispatcher queue", pv(w).DispatcherQueue,
				[]core.DispatcherEntry{{No: 1, Kind: flow.DispatcherCollation, Session: session}})
		}},
		{core.DispatcherRunWrite{}, []core.FlowWrite{core.DispatcherRunWrite{Run: "run-1"}}, func(t *testing.T, w *modelcheck.World) {
			equal(t, "dispatcher run", pv(w).DispatcherRun, ids.RunID("run-1"))
			apply(t, w, core.DispatcherRunWrite{Run: "run-0", Processed: true})
			equal(t, "dispatcher run after processing another run", pv(w).DispatcherRun, ids.RunID("run-1"))
			equal(t, "processed run after processing another run", pv(w).ProcessedDispatcherRun, ids.RunID("run-0"))
			apply(t, w, core.DispatcherRunWrite{Run: "run-1", Processed: true})
			equal(t, "dispatcher run after processing it", pv(w).DispatcherRun, ids.RunID(""))
			equal(t, "processed run after processing it", pv(w).ProcessedDispatcherRun, ids.RunID("run-1"))
			apply(t, w, core.DispatcherRunWrite{Run: "run-2", Processed: true})
			equal(t, "dispatcher run after processing a run before its start", pv(w).DispatcherRun, ids.RunID(""))
			equal(t, "processed run after processing a run before its start", pv(w).ProcessedDispatcherRun, ids.RunID("run-2"))
		}},
		{core.RunWrite{}, []core.FlowWrite{
			core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: "run-1"},
			core.RunWrite{Object: unitRef, Role: port.SessionKindReviewer, Run: "run-2", Processed: true},
			core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: "run-0", Processed: true},
			core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}, Role: port.SessionKindArchitect, Run: "run-3"},
			core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}, Role: port.SessionKindArchitect, Run: "run-3", Processed: true},
			core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}, Role: port.SessionKindTriager, Run: "run-4"},
			core.ReportWrite{Record: core.ReportView{ID: report, Content: "changed", Progress: flow.ReportTriaging}},
		}, func(t *testing.T, w *modelcheck.World) {
			r := w.Snapshot.Reports[report]
			equal(t, "records and runs of the unit, the task and the report",
				[]any{u(w).Flow.RunRecords, u(w).Flow.Run, k(w).RunRecords, k(w).Run, r.RunRecords, r.Run},
				[]any{
					map[port.SessionKind]core.RunRecord{port.SessionKindEngineer: {Current: "run-1", Processed: "run-0"}, port.SessionKindReviewer: {Processed: "run-2"}},
					flow.RunRunning,
					map[port.SessionKind]core.RunRecord{port.SessionKindArchitect: {Processed: "run-3"}},
					flow.RunNone,
					map[port.SessionKind]core.RunRecord{port.SessionKindTriager: {Current: "run-4"}},
					flow.RunRunning,
				})
			apply(t, w, core.RunWrite{Object: unitRef, Role: port.SessionKindEngineer, Run: "run-1", Processed: true})
			equal(t, "unit record and run after its current run was processed", []any{u(w).Flow.RunRecords[port.SessionKindEngineer], u(w).Flow.Run},
				[]any{core.RunRecord{Processed: "run-1"}, flow.RunNone})
			lacking := core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectUnit, ID: "0190a0b2-0000-7000-8000-0000000000ff"}, Role: port.SessionKindEngineer, Run: "run-5"}
			if err := w.ApplyPlan(plan([]core.FlowWrite{lacking}), unitRef, &modelcheck.Applied{}); err == nil {
				t.Error("a run write about a unit the snapshot lacks was applied")
			}
		}},
		{
			core.FaultWrite{},
			[]core.FlowWrite{core.FaultWrite{Branch: "main", Record: core.FaultRecord{Step: core.FaultInvestigating}}},
			func(t *testing.T, w *modelcheck.World) {
				equal(t, "fault step", pv(w).Faults["main"].Step, core.FaultInvestigating)
				apply(t, w, core.FaultWrite{Branch: "main", Ended: true})
				equal(t, "faults after the end", len(pv(w).Faults), 0)
			},
		},
	}
	for _, c := range cases {
		t.Run(reflect.TypeOf(c.of).Name(), func(t *testing.T) {
			w := newWorld(t)
			if len(c.writes) > 0 {
				apply(t, w, c.writes...)
			}
			c.check(t, w)
		})
	}

	t.Run("every type", func(t *testing.T) {
		var tested []string
		for _, c := range cases {
			tested = append(tested, reflect.TypeOf(c.of).Name())
		}
		declared, handled := flowWriteTypes(t), switchCases(t, "apply.go", "applyFlow")
		slices.Sort(tested)
		if !slices.Equal(tested, declared) || !slices.Equal(handled, declared) {
			t.Errorf("tested %q, handled %q, declared %q", tested, handled, declared)
		}
		if err := newWorld(t).ApplyPlan(plan([]core.FlowWrite{bogus{}}), unitRef, &modelcheck.Applied{}); err == nil {
			t.Error("a write of an unknown type was applied")
		}
	})

	// The fields of Plan and Next and how the applier handles each: Row,
	// Object and Wait are read by the step and the properties; Start is not
	// applied, as the processing line does not apply it; every other field
	// is applied, as the subtests below and TestLedgerSeamRefreshesSnapshot
	// show.
	t.Run("plan and next fields", func(t *testing.T) {
		handled := map[reflect.Type][]string{
			reflect.TypeFor[core.Plan](): {"Row", "Verdict", "Stall", "Ledger", "Flow", "Actions", "Bound"},
			reflect.TypeFor[core.Next](): {"Object", "Action", "Actions", "Wait", "Ledger", "Flow", "Bound", "Queue", "Start", "Row"},
		}
		for typ, want := range handled {
			var got []string
			for f := range typ.Fields() {
				got = append(got, f.Name)
			}
			if !slices.Equal(got, want) {
				t.Errorf("fields of %s %q, handled %q", typ, got, want)
			}
		}
	})

	t.Run("plan verdicts", func(t *testing.T) {
		w := newWorld(t)
		var out modelcheck.Applied
		stall := core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: "cannot"}}
		if err := w.ApplyPlan(stall, unitRef, &out); err != nil {
			t.Fatalf("stall: %v", err)
		}
		want := core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Detail: "cannot"}
		equal(t, "applied flow", out.Flow, []core.FlowWrite{want})
		equal(t, "stall records", len(w.Records.Stalls), 1)
		before := w.AppendKey(nil)
		if err := w.ApplyPlan(core.Plan{Row: row, Verdict: core.VerdictDiscard}, unitRef, &out); err != nil {
			t.Fatalf("discard: %v", err)
		}
		if len(out.Flow) != 1 || !bytes.Equal(w.AppendKey(nil), before) {
			t.Error("a discard plan changed the world")
		}
		if err := w.ApplyPlan(core.Plan{Verdict: core.VerdictApply}, unitRef, &out); err == nil {
			t.Error("a plan without a row was applied")
		}
	})

	t.Run("next step", func(t *testing.T) {
		w := newWorld(t)
		review, closing := action(core.ActionStartReview, "review-1"), action(core.ActionCloseUnitIssue, "close-1")
		item := core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: t0}}
		queue := core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 7}}
		n := core.Next{
			Object: unitRef, Row: row, Action: &review, Actions: []core.Action{closing},
			Ledger: []port.LedgerWrite{port.RecordEvent{Item: unit, Payload: port.Started{}}},
			Flow:   []core.FlowWrite{item}, Queue: []core.QueueWrite{queue}, Start: &core.BranchStart{},
		}
		var out modelcheck.Applied
		if err := w.ApplyNext(n, &out); err != nil {
			t.Fatalf("apply next: %v", err)
		}
		equal(t, "applied flow", out.Flow, []core.FlowWrite{item, queue})
		equal(t, "applied actions", out.Actions, []core.ActionRef{review.Ref(), closing.Ref()})
		equal(t, "changed", out.Changed, []ids.ItemID{unit})
		equal(t, "recorded", len(w.Actions), 2)
		equal(t, "advancing", w.Snapshot.Units[unit].Flow.Advancing, &core.ActionRef{Kind: review.Kind, Key: review.Key, Object: unitRef})
	})

	t.Run("recording actions", func(t *testing.T) {
		w := newWorld(t)
		start := action(core.ActionStartEngineer, "start-1")
		again, other, second := start, start, action(core.ActionPrepareWorktree, "prepare-1")
		other.For = "another purpose"
		if err := w.ApplyPlan(plan(nil, start), unitRef, &modelcheck.Applied{}); err != nil {
			t.Fatalf("record: %v", err)
		}
		if err := w.ApplyPlan(plan(nil, again), unitRef, &modelcheck.Applied{}); err != nil {
			t.Errorf("recording an equal action again: %v", err)
		}
		equal(t, "records", len(w.Actions), 1)
		for name, a := range map[string]core.Action{"other content": other, "second advancing": second} {
			if err := w.Clone().ApplyPlan(plan(nil, a), unitRef, &modelcheck.Applied{}); err == nil {
				t.Errorf("%s was recorded", name)
			}
		}
	})
}

// flowWriteTypes returns the types core's plan.go gives a flowWrite method,
// sorted.
func flowWriteTypes(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "../plan.go", nil, 0)
	if err != nil {
		t.Fatalf("parse the core's plan.go: %v", err)
	}
	var names []string
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "flowWrite" && fn.Recv != nil {
			if id, ok := fn.Recv.List[0].Type.(*ast.Ident); ok {
				names = append(names, id.Name)
			}
		}
	}
	slices.Sort(names)
	return names
}

// switchCases returns the core types the type switch of function fn in file
// names, sorted.
func switchCases(t *testing.T, file, fn string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	var names []string
	ast.Inspect(f, func(n ast.Node) bool {
		if d, ok := n.(*ast.FuncDecl); ok && d.Name.Name != fn {
			return false
		}
		if c, ok := n.(*ast.CaseClause); ok {
			for _, e := range c.List {
				if s, ok := e.(*ast.SelectorExpr); ok {
					names = append(names, s.Sel.Name)
				}
			}
		}
		return true
	})
	slices.Sort(names)
	return names
}

// TestLedgerSeamRefreshesSnapshot writes through the fixture ledger: the
// write's values appear in the snapshot, its changes in the ledger stream,
// and the items it changed in Changed; bound writes receive the results of
// every ledger write applied before them.
func TestLedgerSeamRefreshesSnapshot(t *testing.T) {
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitAwaitingStart, coretest.OfTask(task)),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	var out modelcheck.Applied
	start := core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{port.RecordEvent{Item: unit, Payload: port.Started{}}}}
	if err := w.ApplyPlan(start, unitRef, &out); err != nil {
		t.Fatalf("start: %v", err)
	}
	equal(t, "status", w.Snapshot.Units[unit].Ledger.Status, port.StatusStarted)
	equal(t, "status in the snapshot given", s.Units[unit].Ledger.Status, port.StatusRegistered)
	equal(t, "changed", out.Changed, []ids.ItemID{unit})
	if len(w.Changes) != 1 || w.Changes[0].Item != unit || w.Changes[0].Detail.EventKind != port.EventStarted {
		t.Fatalf("ledger stream %+v, want the started event of the unit", w.Changes)
	}

	var seen []int
	submit := core.Plan{
		Row: row, Verdict: core.VerdictApply,
		Ledger: []port.LedgerWrite{port.RegisterSubmission{Unit: unit, PlanVersion: 1}},
		Bound: []core.BoundWrite{
			{After: 0, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
				seen = append(seen, len(r))
				return port.RecordEvent{Item: unit, Payload: port.Approved{Submission: r[0].Submission}}, nil
			}},
			{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
				seen = append(seen, len(r))
				return core.TrainRecordWrite{Unit: unit, Record: core.TrainRecord{Approval: r[1].Approval}}, nil
			}},
		},
	}
	out = modelcheck.Applied{}
	if err := w.ApplyPlan(submit, unitRef, &out); err != nil {
		t.Fatalf("submit: %v", err)
	}
	v := w.Snapshot.Units[unit]
	equal(t, "results each bound write received", seen, []int{1, 2})
	if v.Ledger.ValidApproval == nil || v.Flow.Train == nil || v.Flow.Train.Approval != v.Ledger.ValidApproval.ID {
		t.Errorf("approval %+v, train record %+v: want the approval bound into the record", v.Ledger.ValidApproval, v.Flow.Train)
	}
	equal(t, "ledger stream length", len(w.Changes), 3)
	equal(t, "applied flow", len(out.Flow), 1)

	refused := coretest.NewSnapshot(project, t0, coretest.WithUnit(unit, flow.UnitAwaitingStart, coretest.DependsOn(task)))
	if _, err := modelcheck.NewWorld(refused, &fixtureLedger{}); err == nil {
		t.Error("the fixture ledger was seeded with a dependency it cannot derive")
	}
}

// examples are the values fullWorld gives an interface of the type; an
// interface without one stays nil.
var examples = map[reflect.Type]any{
	reflect.TypeFor[core.Payload]():       core.TimerInput{},
	reflect.TypeFor[port.TrainPayload]():  port.BoardedPayload{},
	reflect.TypeFor[flow.ControlDetail](): flow.TellDetail{},
}

// unfilled are the interfaces fullWorld leaves nil: the ledger, set apart,
// and agent's results, whose types the package does not import.
var unfilled = []string{".Snapshot.Reports[].Conclusion", ".Ledger"}

var timeType = reflect.TypeFor[time.Time]()

// fullWorld returns a world in which every pointer is set, every slice and
// map holds one element and every interface with an example holds it, so
// every field of the world can be changed.
func fullWorld(t *testing.T) *modelcheck.World {
	t.Helper()
	w := &modelcheck.World{}
	if got := fill("", reflect.ValueOf(w).Elem(), nil); !slices.Equal(got, unfilled) {
		t.Fatalf("interfaces left nil %q, want %q", got, unfilled)
	}
	w.Ledger = &fixtureLedger{}
	if err := w.Ledger.Seed(coretest.NewSnapshot(project, t0, coretest.WithUnit(unit, flow.UnitImplementing))); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return w
}

func fill(path string, v reflect.Value, seen []reflect.Type) []string {
	typ := v.Type()
	if typ == timeType {
		v.Set(reflect.ValueOf(t0))
		return nil
	}
	composite := slices.Contains([]reflect.Kind{reflect.Pointer, reflect.Slice, reflect.Map, reflect.Struct, reflect.Interface}, v.Kind())
	if composite && slices.Contains(seen, typ) {
		return nil
	}
	seen = append(seen, typ)
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(typ.Elem()))
		return fill(path, v.Elem(), seen)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(typ, 1, 1))
		return fill(path+"[0]", v.Index(0), seen)
	case reflect.Map:
		key, elem := reflect.New(typ.Key()).Elem(), reflect.New(typ.Elem()).Elem()
		left := append(fill(path+"<key>", key, seen), fill(path+"[]", elem, seen)...)
		v.Set(reflect.MakeMap(typ))
		v.SetMapIndex(key, elem)
		return left
	case reflect.Interface:
		ex, ok := examples[typ]
		if !ok {
			return []string{path}
		}
		e := reflect.New(reflect.TypeOf(ex)).Elem()
		left := fill(path, e, seen)
		v.Set(e)
		return left
	case reflect.Struct:
		var left []string
		for i := range v.NumField() {
			if typ.Field(i).IsExported() {
				left = append(left, fill(path+"."+typ.Field(i).Name, v.Field(i), seen)...)
			}
		}
		return left
	case reflect.String:
		v.SetString("a")
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1)
	}
	return nil
}

// leaf is one value at the bottom of a world, with the way to read it,
// change it and change it back.
type leaf struct {
	path         string
	get          func() any
	change, undo func()
}

// leaves lists the leaves under v, which is settable; commit writes a
// change of v back to where v was copied from.
func leaves(path string, v reflect.Value, commit func(), out *[]leaf) {
	setter := func(to reflect.Value) func() {
		return func() {
			v.Set(to)
			commit()
		}
	}
	add := func(changed reflect.Value) {
		old := reflect.New(v.Type()).Elem()
		old.Set(v)
		*out = append(*out, leaf{path: path, get: v.Interface, change: setter(changed), undo: setter(old)})
	}
	if v.Type() == timeType {
		old, _ := v.Interface().(time.Time)
		add(reflect.ValueOf(old.Add(time.Second)))
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			leaves(path, v.Elem(), commit, out)
		}
	case reflect.Interface:
		if !v.IsNil() {
			e := reflect.New(v.Elem().Type()).Elem()
			e.Set(v.Elem())
			leaves(path, e, func() { v.Set(e); commit() }, out)
		}
	case reflect.Slice:
		for i := range v.Len() {
			leaves(fmt.Sprintf("%s[%d]", path, i), v.Index(i), commit, out)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			key := k
			e := reflect.New(v.Type().Elem()).Elem()
			e.Set(v.MapIndex(k))
			leaves(path+"[]", e, func() { v.SetMapIndex(key, e); commit() }, out)
			kc := reflect.New(k.Type()).Elem()
			kc.Set(k)
			leaves(path+"<key>", kc, func() {
				elem := v.MapIndex(key)
				v.SetMapIndex(key, reflect.Value{})
				key = reflect.ValueOf(kc.Interface())
				v.SetMapIndex(key, elem)
				commit()
			}, out)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				leaves(path+"."+v.Type().Field(i).Name, v.Field(i), commit, out)
			}
		}
	case reflect.String:
		add(reflect.ValueOf(v.String() + "b").Convert(v.Type()))
	case reflect.Bool:
		add(reflect.ValueOf(!v.Bool()).Convert(v.Type()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		add(reflect.ValueOf(v.Int() + 1).Convert(v.Type()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		add(reflect.ValueOf(v.Uint() + 1).Convert(v.Type()))
	case reflect.Float32, reflect.Float64:
		add(reflect.ValueOf(v.Float() + 1).Convert(v.Type()))
	default:
		panic("no leaf of kind " + v.Kind().String())
	}
}

func worldLeaves(w *modelcheck.World) []leaf {
	var ls []leaf
	leaves("", reflect.ValueOf(w).Elem(), func() {}, &ls)
	return ls
}

// excludedFromKey reports whether the key leaves out the leaf at path: the
// records beside the snapshot, except whether a requirement is withdrawn,
// the keys of the open stall records and when each delivery was first
// written.
func excludedFromKey(path string) bool {
	keyed := path == ".Records.Requirements[].Withdrawn" ||
		strings.HasPrefix(path, ".Records.StallKeys") || strings.HasPrefix(path, ".Records.DeliveriesSince")
	return strings.HasPrefix(path, ".Records.") && !keyed
}

// TestWorldKeyCoversEveryField changes every leaf of a full world in turn:
// the key changes for every leaf outside the exclusions and for the
// ledger's state, and does not change for the excluded records or for the
// order of the pending inputs.
func TestWorldKeyCoversEveryField(t *testing.T) {
	w := fullWorld(t)
	base := w.AppendKey(nil)
	ls := worldLeaves(w)
	if len(ls) < 100 {
		t.Fatalf("%d leaves: the full world is not full", len(ls))
	}
	for _, l := range ls {
		l.change()
		changed := !bytes.Equal(w.AppendKey(nil), base)
		l.undo()
		if changed == excludedFromKey(l.path) {
			t.Errorf("leaf %s: key changed %v, excluded %v", l.path, changed, excludedFromKey(l.path))
		}
	}
	if !bytes.Equal(w.AppendKey(nil), base) {
		t.Fatal("the key differs after every change was undone")
	}

	c := w.Clone()
	if _, _, err := c.Ledger.Apply(port.RecordEvent{Item: unit, Payload: port.Started{}}, t0); err != nil {
		t.Fatalf("ledger write: %v", err)
	}
	if bytes.Equal(c.AppendKey(nil), base) {
		t.Error("the key did not change with the ledger's state")
	}

	c = w.Clone()
	c.Pending = append(c.Pending, coretest.Timer(core.InputTimerRevisit, project, t1, "look", unitRef))
	swapped := c.Clone()
	swapped.Pending[0], swapped.Pending[1] = swapped.Pending[1], swapped.Pending[0]
	if !bytes.Equal(c.AppendKey(nil), swapped.AppendKey(nil)) {
		t.Error("the key depends on the order of the pending inputs")
	}
}

// TestWorldCloneIsIndependent clones a full world, which the clone equals,
// then changes every leaf of the clone and writes to the clone's ledger:
// the original sees none of it; and changes every leaf of the original: a
// clone taken before sees none of it.
func TestWorldCloneIsIndependent(t *testing.T) {
	w := fullWorld(t)
	before := leafValues(w)
	ledgerKey := w.Ledger.AppendKey(nil)
	c := w.Clone()
	if !reflect.DeepEqual(c, w) {
		t.Fatal("the clone differs from the original")
	}
	for _, l := range worldLeaves(c) {
		l.change()
	}
	if _, _, err := c.Ledger.Apply(port.RecordEvent{Item: unit, Payload: port.Started{}}, t0); err != nil {
		t.Fatalf("ledger write: %v", err)
	}
	unchangedLeaves(t, "the original", w, before)
	if !bytes.Equal(w.Ledger.AppendKey(nil), ledgerKey) {
		t.Error("the original's ledger changed with its clone's")
	}

	c = w.Clone()
	for _, l := range worldLeaves(w) {
		l.change()
	}
	unchangedLeaves(t, "the clone", c, before)
}

func leafValues(w *modelcheck.World) []any {
	var vs []any
	for _, l := range worldLeaves(w) {
		vs = append(vs, l.get())
	}
	return vs
}

// unchangedLeaves reports each leaf of w that differs from before.
func unchangedLeaves(t *testing.T, what string, w *modelcheck.World, before []any) {
	t.Helper()
	for i, l := range worldLeaves(w) {
		if i >= len(before) || !reflect.DeepEqual(l.get(), before[i]) {
			t.Errorf("leaf %s of %s changed with the other", l.path, what)
		}
	}
}

// TestWorldFillsUnfinishedProjectActions checks that the world lists the
// unfinished actions about the project other than its advancing one, in the
// order recorded, keeps one entry for an action recorded again or restarted,
// and drops an action once it is finished, as the loader reads the action
// records.
func TestWorldFillsUnfinishedProjectActions(t *testing.T) {
	w := newWorld(t)
	onProject := core.ObjectRef{Kind: core.ObjectProject}
	projectAction := func(kind core.ActionKind, key string) core.Action {
		return core.Action{Kind: kind, Project: project, Object: onProject, Key: ids.IdempotencyKey(key)}
	}
	fetch := projectAction(core.ActionFetchTargetBranch, "fetch-1")
	suspend := projectAction(core.ActionSuspendProjectSandbox, "suspend-1")
	dispatcher := projectAction(core.ActionStartDispatcher, "dispatcher-1")
	if err := w.ApplyPlan(plan(nil, fetch, dispatcher, action(core.ActionCloseUnitIssue, "close-1"), suspend), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("record: %v", err)
	}
	pv := &w.Snapshot.ProjectView
	dispatcherRef := dispatcher.Ref()
	equal(t, "unfinished", pv.Unfinished, []core.ActionRef{fetch.Ref(), suspend.Ref()})
	equal(t, "advancing", pv.Advancing, &dispatcherRef)
	if err := w.ApplyPlan(plan(nil, suspend), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("record again: %v", err)
	}
	apply(t, w, core.ActionWrite{Action: suspend.Ref(), Restart: true})
	equal(t, "unfinished after recording again and restarting", pv.Unfinished, []core.ActionRef{fetch.Ref(), suspend.Ref()})
	apply(t, w, core.ActionWrite{Action: fetch.Ref()})
	equal(t, "unfinished after finishing the fetch", pv.Unfinished, []core.ActionRef{suspend.Ref()})
	apply(t, w, core.ActionWrite{Action: suspend.Ref()}, core.ActionWrite{Action: dispatcherRef})
	equal(t, "unfinished after finishing the rest", len(pv.Unfinished), 0)
}
