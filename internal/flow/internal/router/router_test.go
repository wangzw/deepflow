package router_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/router"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func uid(n int) string { return fmt.Sprintf("0190a0b2-0000-7000-8000-%012d", n) }

var (
	project, otherProject             = ids.ProjectID(uid(1)), ids.ProjectID(uid(2))
	openUnit, treeUnit, recordUnit    = ids.ItemID(uid(11)), ids.ItemID(uid(12)), ids.ItemID(uid(13))
	trainUnit, repairUnit             = ids.ItemID(uid(14)), ids.ItemID(uid(15))
	collatedUnit, queuedUnit          = ids.ItemID(uid(16)), ids.ItemID(uid(17))
	openTask, reportTask              = ids.ItemID(uid(21)), ids.ItemID(uid(22))
	requirement                       = ids.RequirementID(uid(31))
	accepted, existing, elsewhere     = ids.ReportID(uid(41)), ids.ReportID(uid(42)), ids.ReportID(uid(43))
	sent, declined, unknownReport     = ids.ReportID(uid(44)), ids.ReportID(uid(45)), ids.ReportID(uid(46))
	engineer, engineerRun, pendingOne = ids.SessionID(uid(51)), ids.RunID(uid(52)), ids.PendingID(uid(61))
	architect, architectRun           = ids.SessionID(uid(53)), ids.RunID(uid(54))
	dispatcher, idle, collator        = ids.SessionID(uid(55)), ids.SessionID(uid(56)), ids.SessionID(uid(57))
	conversation                      = ids.ConversationID(uid(71))
)

func at(n int) time.Time { return time.Unix(1_700_000_000+int64(n)*60, 0).UTC() }

type rig struct {
	t        *testing.T
	s        *store.Store
	ctx      context.Context
	ledger   *porttest.Ledger
	agent    *porttest.Agent
	external *porttest.External
}

// open returns a store holding, for the project, a unit with a worktree, one
// with an engine record and one with a train record, all three ended; the
// reports accepted, existing (pointing to the open unit) and declined; the
// fault of main repaired in the open task by the repair unit; an action on
// the open unit; the open task's architect queue, whose entry about the open
// unit the architect's run took; train report 7 about the open unit; the
// dispatcher looking into the fault of main; a batch of the collated unit
// that a dispatcher session collates and one of the queued unit whose
// collation waits; and, for another project, a report of its own, the report
// the open task sent and its own train report 7. The ports answer for the
// open unit and task, the repair unit (landed), the task from the accepted
// report, the architect, the dispatchers, the engineer of the open unit and
// the issue of the open task.
func open(t *testing.T) rig {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r := rig{t: t, s: s, ctx: tenanttest.Enter(t, t.Context(), "tenant-one")}
	report := func(id ids.ReportID, from ids.ProjectID, task ids.ItemID, p flow.ReportProgress) core.ReportWrite {
		return core.ReportWrite{Record: core.ReportView{ID: id, FromProject: from, FromTask: task, Content: "x", Progress: p}}
	}
	pointing := report(existing, otherProject, "task-o", flow.ReportExistingItem)
	pointing.Record.Conclusion = &kinds.TriagerExisting{Envelope: kinds.Envelope{Kind: kinds.KindTriagerExisting}, Item: openUnit}
	fault := core.FaultRecord{
		Step: core.FaultRepairing, Evidence: port.TargetBrokenPayload{Target: "main"}, Task: openTask,
		RepairUnits: []ids.ItemID{repairUnit}, Since: at(1),
	}
	r.write(project, core.WorktreeWrite{Unit: treeUnit, Record: core.WorktreeRecord{Needed: true}},
		core.EngineRecordWrite{Unit: recordUnit, Record: core.EngineRecord{HandedPlanVersion: 1}},
		core.TrainRecordWrite{Unit: trainUnit, Record: core.TrainRecord{
			Approval: "approval-t", Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithEngine,
		}},
		report(accepted, otherProject, "task-o", flow.ReportAccepted), pointing,
		report(declined, otherProject, "task-o", flow.ReportDeclined), core.FaultWrite{Branch: "main", Record: fault})
	r.write(otherProject, report(elsewhere, project, openTask, flow.ReportTriaging), report(sent, project, openTask, flow.ReportAccepted))
	action := store.Action{
		Key: "start-engineer:o", Project: project, Kind: string(core.ActionStartEngineer),
		Object: store.Object{Kind: string(flow.ObjectUnit), ID: string(openUnit)}, Advancing: true, Status: "pending", RecordedAt: at(1),
	}
	if err := s.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error { _, _, err := s.AddAction(ctx, tx, action); return err }); err != nil {
		t.Fatalf("AddAction: %v", err)
	}
	queued := func(units []ids.ItemID, run ids.RunID) store.QueueItem {
		return store.QueueItem{
			Project: project, Owner: store.Object{Kind: string(flow.ObjectTask), ID: string(openTask)}, Box: records.BoxArchitect,
			Kind: string(flow.OriginTrainReport), Units: units, CreatedAt: at(1), TakenRun: run,
		}
	}
	rows := func(ctx context.Context, tx *gorm.DB) error {
		for _, q := range []store.QueueItem{queued([]ids.ItemID{treeUnit}, ""), queued([]ids.ItemID{openUnit}, architectRun)} {
			if _, err := s.AddQueueItem(ctx, tx, q); err != nil {
				return err
			}
		}
		for p, unit := range map[ids.ProjectID]ids.ItemID{project: openUnit, otherProject: "unit-o"} {
			if err := s.PutTrainReport(ctx, tx, store.TrainReport{Project: p, Unit: unit, No: 7, ReceivedAt: at(1)}); err != nil {
				return err
			}
		}
		for unit, session := range map[ids.ItemID]ids.SessionID{collatedUnit: collator, queuedUnit: ""} {
			b, err := s.AddPlanBatch(ctx, tx, store.PlanBatch{
				Project: project, Task: openTask, Step: string(flow.BatchCollating), Members: []store.BatchMember{{Unit: unit, Version: 1}}, CreatedAt: at(1),
			})
			if err != nil {
				return err
			}
			e := store.DispatchEntry{Project: project, Kind: string(flow.DispatcherCollation), Batches: []int64{b.No}, Session: session, CreatedAt: at(1)}
			if _, err := s.AddDispatchEntry(ctx, tx, e); err != nil {
				return err
			}
		}
		_, err := s.AddDispatchEntry(ctx, tx, store.DispatchEntry{Project: project, Kind: "investigate", TargetBranch: "main", Session: dispatcher, CreatedAt: at(1)})
		return err
	}
	if err := s.Transact(r.ctx, rows); err != nil {
		t.Fatalf("store rows: %v", err)
	}
	r.ports()
	return r
}

func (r *rig) write(p ids.ProjectID, ws ...core.FlowWrite) {
	r.t.Helper()
	w := records.NewWriter(r.s)
	for _, fw := range ws {
		if err := r.s.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error { return w.Write(ctx, tx, p, fw, at(1)) }); err != nil {
			r.t.Fatalf("Write %T: %v", fw, err)
		}
	}
}

func (r *rig) ports() {
	unit := func(id ids.ItemID, st port.Status) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: project, Task: openTask, Unit: id, Status: st}
	}
	task := func(id ids.ItemID) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: project, Task: id, Status: port.StatusStarted}
	}
	items := map[ids.ItemID]port.ItemInfo{
		openUnit: unit(openUnit, port.StatusStarted), repairUnit: unit(repairUnit, port.StatusLanded),
		openTask: task(openTask), reportTask: task(reportTask),
	}
	origins := map[ids.ItemID]port.Origin{openTask: {Requirement: requirement}, reportTask: {Report: accepted}}
	inProject := func(p ids.ProjectID) error {
		if p != project {
			return fmt.Errorf("read of project %s", p)
		}
		return nil
	}
	r.ledger = &porttest.Ledger{
		OpenItemsFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID) ([]port.ItemInfo, error) {
			return []port.ItemInfo{items[openUnit], items[openTask]}, inProject(p)
		},
		ItemsFunc: func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, id := range list {
				if in, ok := items[id]; ok {
					out = append(out, in)
				}
			}
			return out, nil
		},
		TasksFunc: func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
			var out []port.TaskValues
			for _, id := range list {
				o, ok := origins[id]
				if !ok {
					return nil, &port.NotFoundError{Kind: port.RecordKindItem, ID: string(id)}
				}
				out = append(out, port.TaskValues{ID: id, Project: project, Status: port.StatusStarted, Origin: o})
			}
			return out, nil
		},
		OriginTasksFunc: func(_ context.Context, _ *gorm.DB, o port.Origin) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, id := range []ids.ItemID{openTask, reportTask} {
				if origins[id] == o {
					out = append(out, items[id])
				}
			}
			return out, nil
		},
		PendingFunc: func(_ context.Context, _ *gorm.DB, id ids.PendingID) (port.PendingValue, error) {
			return port.PendingValue{ID: id, Subject: port.PendingSubject{Project: project, Item: openUnit}}, nil
		},
	}
	owner := port.Owner{Project: project, Item: openUnit}
	sessions := map[ids.SessionID]port.SessionInfo{
		architect:  {ID: architect, Kind: port.SessionKindArchitect, Owner: port.Owner{Project: project, Item: openTask}},
		dispatcher: {ID: dispatcher, Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project}},
		idle:       {ID: idle, Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project}},
	}
	r.agent = &porttest.Agent{
		SessionFunc: func(_ context.Context, _ *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
			if s, ok := sessions[id]; ok {
				return s, nil
			}
			return port.SessionInfo{ID: id, Kind: port.SessionKindEngineer, Owner: owner}, nil
		},
		RunFunc: func(_ context.Context, _ *gorm.DB, id ids.RunID) (port.RunInfo, error) {
			return port.RunInfo{ID: id, Session: engineer, Kind: port.SessionKindEngineer, Owner: owner}, nil
		},
	}
	r.external = &porttest.External{IssueStatesFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID) ([]port.IssueState, error) {
		return []port.IssueState{{Item: openUnit, Issue: port.IssueRef{Ref: "issue-0"}}, {Item: openTask, Issue: port.IssueRef{Ref: "issue-1"}, Open: true}}, inProject(p)
	}}
}

// route routes in with a Router over the rig in one transaction and checks
// that every port read ran in it.
func (r *rig) route(in core.Input) ([]core.Route, error) {
	r.t.Helper()
	rt := router.New(r.s, r.ledger, r.agent, r.external)
	var routes []core.Route
	var txn *gorm.DB
	err := r.s.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		txn = tx
		routes, err = rt.Route(ctx, tx, in)
		return err
	})
	for _, c := range slices.Concat(r.ledger.Calls(), r.agent.Calls(), r.external.Calls()) {
		if c.Tx != txn {
			r.t.Errorf("%s read outside the route's transaction", c.Method)
		}
	}
	return routes, err
}

func input(k core.InputKind, p core.Payload) core.Input {
	return core.Input{Kind: k, Identity: p.Identity(), Project: project, At: at(2), Payload: p}
}

func control(c flow.Control) core.Input {
	req := flow.ControlRequest{ID: "conversation-1:call", Conversation: conversation, Control: c}
	return input(core.ControlInputKind(c.Kind()), core.ControlInput{Request: req})
}

func event(item ids.ItemID, e port.EventKind) core.Input {
	c := port.LedgerChange{Number: 5, Project: project, Item: item, Kind: port.LedgerChangeEvent, Detail: port.ChangeDetail{EventKind: e}}
	return input(core.InputLedgerEvent, core.LedgerInput{Change: c})
}

func conclusion(report ids.ReportID) core.Input {
	return input(core.InputDeliveryConclusion, core.DeliveryInput{Report: report, Number: 1, From: otherProject, Conclusion: flow.ReportAccepted})
}

func run(s ids.SessionID, r kinds.Result) core.Input {
	raw, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	out := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(r.ResultKind()), Raw: raw}}
	return input(core.InputRunOutcome, core.RunInput{Run: architectRun, Session: s, Outcome: out, Result: r})
}

func trainAnswer(no int64) core.Input {
	return run(architect, &kinds.ArchitectResult{
		Conclusion:  kinds.Conclusion{Matter: "2", Outcome: kinds.OutcomeAnswerTrain},
		TrainAnswer: &kinds.TrainAnswer{Report: no, Answer: kinds.TrainAnswerKindRetry},
	})
}

func rootCause(s ids.SessionID) core.Input {
	return run(s, &kinds.DispatcherRootCause{Cause: kinds.CauseKindUnit, Explanation: "broke it", Unit: repairUnit})
}

func to(t core.Table, in core.TableInput, kind core.ObjectKind, id string) core.Route {
	return core.Route{Table: t, Input: in, Object: core.ObjectRef{Kind: kind, ID: id}}
}

// TestRouterReads checks that the router finds the objects of each input from
// flow's store and the ports of the input's project: the open and ended but
// unfinished units, the open tasks and the reports not settled that a pause
// reaches; the report pointing to an ended unit; the fault whose repair units
// have all ended, or whose task's requirement is withdrawn; the task that
// sent a report stored by the receiving project; the object of a recorded
// action; the item of an issue; the owner of a session and of a run; the
// subject of a pending item; the report a reopened task came from; the unit
// of a train report and of the queue entry an architect's run took; the
// target branch a dispatcher looks into; and whether a cancelled unit is in a
// batch a dispatcher session collates.
func TestRouterReads(t *testing.T) {
	const paused, ended, stop = "暂停和恢复项目", "一个任务或单元结束", "重试、丢弃会话、中断和终止运行"
	unitOf := func(in core.TableInput, id ids.ItemID) core.Route {
		return to(core.TableUnits, in, core.ObjectUnit, string(id))
	}
	taskOf := func(in core.TableInput, id ids.ItemID) core.Route {
		return to(core.TableTasks, in, core.ObjectTask, string(id))
	}
	reportOf := func(in core.TableInput, id ids.ReportID) core.Route {
		return to(core.TableReports, in, core.ObjectReport, string(id))
	}
	trigger := func(kind core.ObjectKind, id ids.ItemID) core.Route {
		return to(core.TableTrigger, "", kind, string(id))
	}
	issue := core.ExternalInput{Change: port.ExternalChange{Number: 3, Project: project, Kind: port.ExternalChangeKindIssueClosed, Issue: port.IssueRef{Ref: "issue-1"}}}
	cases := []struct {
		name string
		in   core.Input
		want []core.Route
	}{
		{"pause", control(flow.PauseProject{Project: project}), []core.Route{
			to(core.TableOther, "暂停项目", core.ObjectProject, ""), unitOf(paused, openUnit), unitOf(paused, treeUnit),
			unitOf(paused, recordUnit), unitOf(paused, trainUnit), taskOf(paused, openTask), reportOf(paused, accepted), reportOf(paused, existing),
		}},
		{"unit ended", event(openUnit, port.EventLanded), []core.Route{trigger(core.ObjectUnit, openUnit), reportOf(ended, existing)}},
		{
			"repair unit ended", event(repairUnit, port.EventLanded),
			[]core.Route{trigger(core.ObjectUnit, repairUnit), to(core.TableFaults, "修复单元全部结束", core.ObjectTargetBranch, "main")},
		},
		{"withdrawal", control(flow.WithdrawRequirement{Requirement: requirement}), []core.Route{
			taskOf("撤回需求，只对出自这个需求的任务", openTask), to(core.TableFaults, "修复所在任务的需求撤回", core.ObjectTargetBranch, "main"),
		}},
		{"conclusion", conclusion(sent), []core.Route{taskOf("受理的结论、完成的说明到达", openTask)}},
		{"retry", control(flow.Retry{Target: flow.RetryTarget{Action: "start-engineer:o"}}), []core.Route{unitOf(stop, openUnit)}},
		{"issue", input(core.InputExternalIssueClosed, issue), []core.Route{taskOf("任务的 issue 关闭、重开和新评论", openTask)}},
		{"tell", control(flow.TellSession{Session: engineer, Text: "hi"}), []core.Route{unitOf("用户的话和对它的答复", openUnit)}},
		{"interrupt", control(flow.InterruptRun{Run: engineerRun}), []core.Route{unitOf(stop, openUnit)}},
		{"answer", control(flow.AnswerPending{Pending: pendingOne, Choice: "go"}), []core.Route{unitOf("engineer 的待定事项和用户的答复", openUnit)}},
		{"reopened", event(reportTask, port.EventReopened), []core.Route{trigger(core.ObjectTask, reportTask), reportOf("出自它的任务重开", accepted)}},
		{"train answer", trainAnswer(7), []core.Route{
			taskOf("用户对 architect 说的话", openTask), unitOf("对报告的答复", openUnit), unitOf("对交办的事的结论", openUnit),
		}},
		{"root cause", rootCause(dispatcher), []core.Route{
			to(core.TableDispatcher, "用户的话", core.ObjectProject, ""), to(core.TableDispatcher, "目标分支故障的起因", core.ObjectProject, ""),
			to(core.TableFaults, "调度会话指出起因", core.ObjectTargetBranch, "main"), taskOf("目标分支故障指向它的单元", openTask),
		}},
		{"cancel in a collation", control(flow.CancelUnit{Unit: collatedUnit}), []core.Route{
			unitOf("撤销单元", collatedUnit), to(core.TableDispatcher, "对照期间批里的单元撤销、计划收回，或写明按原计划继续", core.ObjectProject, ""),
		}},
		{"cancel in a batch waiting", control(flow.CancelUnit{Unit: queuedUnit}), []core.Route{unitOf("撤销单元", queuedUnit)}},
		{"cancel in no batch", control(flow.CancelUnit{Unit: openUnit}), []core.Route{unitOf("撤销单元", openUnit)}},
	}
	r := open(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r.t = t
			r.ports()
			got, err := r.route(c.in)
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("Route = %+v, %v\nwant %+v", got, err, c.want)
			}
		})
	}
}

// TestRouterEndedTaskWithRecord checks that an input about the whole project
// also reaches an ended task whose task record remains, whose close-out is
// unfinished, and each task once.
func TestRouterEndedTaskWithRecord(t *testing.T) {
	const paused = "暂停和恢复项目"
	endedTask := ids.ItemID(uid(23))
	r := open(t)
	r.write(project, core.TaskRecordWrite{Task: endedTask}, core.TaskRecordWrite{Task: openTask, ArchitectReturned: true})
	got, err := r.route(control(flow.ResumeProject{Project: project}))
	var tasks []core.Route
	for _, rt := range got {
		if rt.Table == core.TableTasks {
			tasks = append(tasks, rt)
		}
	}
	want := []core.Route{to(core.TableTasks, paused, core.ObjectTask, string(openTask)), to(core.TableTasks, paused, core.ObjectTask, string(endedTask))}
	if err != nil || !reflect.DeepEqual(tasks, want) {
		t.Errorf("task routes of a resume = %+v, %v\nwant %+v", tasks, err, want)
	}
}

// TestRouterMissing checks that a report nobody stored, a train report the
// project did not receive, a dispatcher looking into no fault, an action not
// recorded and a task the ledger does not know are errors.
func TestRouterMissing(t *testing.T) {
	r := open(t)
	if _, err := r.route(conclusion(unknownReport)); !errors.Is(err, core.ErrUnknownItem) {
		t.Errorf("unknown report: %v, want ErrUnknownItem", err)
	}
	r.ports()
	if _, err := r.route(trainAnswer(8)); !errors.Is(err, core.ErrUnknownItem) {
		t.Errorf("unknown train report: %v, want ErrUnknownItem", err)
	}
	r.ports()
	if _, err := r.route(rootCause(idle)); !errors.Is(err, core.ErrUnknownItem) {
		t.Errorf("no fault looked into: %v, want ErrUnknownItem", err)
	}
	r.ports()
	if _, err := r.route(control(flow.Retry{Target: flow.RetryTarget{Action: "start-engineer:x"}})); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown action: %v, want ErrNotFound", err)
	}
	r.ports()
	r.ledger.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.ItemInfo, error) {
		return []port.ItemInfo{{ID: openUnit, Kind: port.ItemKindTask, Project: project, Task: openUnit}}, nil
	}
	var nf *port.NotFoundError
	if _, err := r.route(event(openUnit, port.EventCompleted)); !errors.As(err, &nf) {
		t.Errorf("unknown task: %v, want NotFoundError", err)
	}
}
