package core_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func uid(n int) string { return fmt.Sprintf("0190a0b2-0000-7000-8000-%012d", n) }

var (
	rUnit, rClosing, rWork, rTask   = ids.ItemID(uid(101)), ids.ItemID(uid(102)), ids.ItemID(uid(103)), ids.ItemID(uid(104))
	rEndedTask, rReportTask, rTaskB = ids.ItemID(uid(105)), ids.ItemID(uid(106)), ids.ItemID(uid(107))
	rRepair1, rRepair2, rRepair3    = ids.ItemID(uid(108)), ids.ItemID(uid(109)), ids.ItemID(uid(110))
	rRepair4, rCollated             = ids.ItemID(uid(111)), ids.ItemID(uid(113))

	rEngineer, rReviewer, rArchitect = ids.SessionID(uid(121)), ids.SessionID(uid(122)), ids.SessionID(uid(123))
	rTriager, rDispatcher, rAssist   = ids.SessionID(uid(124)), ids.SessionID(uid(125)), ids.SessionID(uid(126))
	rForeign                         = ids.SessionID(uid(127))
	rEngineerRun, rArchitectRun      = ids.RunID(uid(131)), ids.RunID(uid(132))
	rAssistRun                       = ids.RunID(uid(133))

	rAccepted, rExistingUnit, rDeclined = ids.ReportID(uid(141)), ids.ReportID(uid(142)), ids.ReportID(uid(143))
	rTriaging, rExistingTask, rNew      = ids.ReportID(uid(144)), ids.ReportID(uid(145)), ids.ReportID(uid(146))
	rSent                               = ids.ReportID(uid(147))
	rRequirement                        = ids.RequirementID(uid(161))

	pUnit, pWork, pTask, pReport = ids.PendingID(uid(151)), ids.PendingID(uid(152)), ids.PendingID(uid(153)), ids.PendingID(uid(154))
	pBranch, pCred, pArch, pEng  = ids.PendingID(uid(155)), ids.PendingID(uid(156)), ids.PendingID(uid(157)), ids.PendingID(uid(158))
)

// resolverFake answers a Resolver's reads from the project it holds; fail,
// when set, is every read's error.
type resolverFake struct {
	items    map[ids.ItemID]port.ItemInfo
	origins  map[ids.ItemID]port.Origin
	pendings map[ids.PendingID]port.PendingValue
	sessions map[ids.SessionID]port.SessionInfo
	runs     map[ids.RunID]ids.SessionID
	actions  map[ids.IdempotencyKey]core.ObjectRef
	issues   map[port.IssueRef]ids.ItemID
	sent     map[ids.ReportID]ids.ItemID
	units    []ids.ItemID
	tasks    []ids.ItemID
	reports  []core.ReportRef
	faults   []core.FaultRef
	matters  map[ids.RunID][]ids.ItemID
	trains   map[int64]ids.ItemID
	looks    map[ids.SessionID]string
	collated []ids.ItemID
	fail     error
}

func (f *resolverFake) Items(list []ids.ItemID) ([]port.ItemInfo, error) {
	var out []port.ItemInfo
	for _, id := range list {
		if in, ok := f.items[id]; ok {
			out = append(out, in)
		}
	}
	return out, f.fail
}

func (f *resolverFake) Origin(task ids.ItemID) (port.Origin, error) { return f.origins[task], f.fail }

func (f *resolverFake) OriginTasks(o port.Origin) ([]ids.ItemID, error) {
	var out []ids.ItemID
	for _, id := range slices.Sorted(maps.Keys(f.origins)) {
		if f.origins[id] == o {
			out = append(out, id)
		}
	}
	return out, f.fail
}

func (f *resolverFake) Pending(id ids.PendingID) (port.PendingValue, error) {
	return f.pendings[id], f.fail
}

func (f *resolverFake) Session(s ids.SessionID) (port.SessionKind, port.Owner, error) {
	return f.sessions[s].Kind, f.sessions[s].Owner, f.fail
}

func (f *resolverFake) Run(r ids.RunID) (ids.SessionID, port.SessionKind, port.Owner, error) {
	s := f.runs[r]
	return s, f.sessions[s].Kind, f.sessions[s].Owner, f.fail
}

func (f *resolverFake) Action(k ids.IdempotencyKey) (core.ObjectRef, error) {
	return f.actions[k], f.fail
}

func (f *resolverFake) Issue(i port.IssueRef) (ids.ItemID, bool, error) {
	id, ok := f.issues[i]
	return id, ok, f.fail
}

func (f *resolverFake) ReportTask(r ids.ReportID) (ids.ItemID, error) { return f.sent[r], f.fail }

func (f *resolverFake) Collating(u ids.ItemID) (bool, error) {
	return slices.Contains(f.collated, u), f.fail
}

func (f *resolverFake) Objects() ([]ids.ItemID, []ids.ItemID, error) { return f.units, f.tasks, f.fail }

func (f *resolverFake) Reports() ([]core.ReportRef, error) { return f.reports, f.fail }

func (f *resolverFake) Faults() ([]core.FaultRef, error) { return f.faults, f.fail }

func (f *resolverFake) Matter(task ids.ItemID, run ids.RunID) ([]ids.ItemID, error) {
	if task != rTask {
		return nil, fmt.Errorf("matter of task %s", task)
	}
	return f.matters[run], f.fail
}

func (f *resolverFake) TrainReport(no int64) (ids.ItemID, error) { return f.trains[no], f.fail }

func (f *resolverFake) Investigation(s ids.SessionID) (string, error) { return f.looks[s], f.fail }

func routingProject() *resolverFake {
	unit := func(id, task ids.ItemID, st port.Status) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: testProject, Task: task, Unit: id, Status: st}
	}
	task := func(id ids.ItemID) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: testProject, Task: id, Status: port.StatusStarted}
	}
	session := func(k port.SessionKind, o port.Owner) port.SessionInfo { return port.SessionInfo{Kind: k, Owner: o} }
	return &resolverFake{
		items: map[ids.ItemID]port.ItemInfo{
			rUnit: unit(rUnit, rTask, port.StatusStarted), rTask: task(rTask), rReportTask: task(rReportTask),
			rWork:    {ID: rWork, Kind: port.ItemKindWorkItem, Project: testProject, Task: rTask, Unit: rUnit},
			rRepair1: unit(rRepair1, rTaskB, port.StatusLanded), rRepair2: unit(rRepair2, rTaskB, port.StatusCancelled),
			rRepair3: unit(rRepair3, rTaskB, port.StatusLanded), rRepair4: unit(rRepair4, rTaskB, port.StatusStarted),
		},
		origins: map[ids.ItemID]port.Origin{
			rTask: {Requirement: rRequirement}, rEndedTask: {Requirement: rRequirement}, rReportTask: {Report: rAccepted},
		},
		pendings: map[ids.PendingID]port.PendingValue{
			pUnit:   {Subject: port.PendingSubject{Project: testProject, Item: rUnit}},
			pWork:   {Subject: port.PendingSubject{Project: testProject, Item: rWork}},
			pTask:   {Subject: port.PendingSubject{Project: testProject, Item: rTask}},
			pReport: {Subject: port.PendingSubject{Project: testProject, Report: rTriaging}},
			pBranch: {Subject: port.PendingSubject{Project: testProject, TargetBranch: "main"}},
			pCred:   {Subject: port.PendingSubject{Project: testProject, Credential: "npm-token"}},
			pArch:   {Subject: port.PendingSubject{Project: testProject, Item: rUnit}, Raiser: rArchitectRun},
			pEng:    {Subject: port.PendingSubject{Project: testProject, Item: rTask}, Raiser: rEngineerRun},
		},
		sessions: map[ids.SessionID]port.SessionInfo{
			rEngineer:   session(port.SessionKindEngineer, port.Owner{Project: testProject, Item: rUnit}),
			rReviewer:   session(port.SessionKindReviewer, port.Owner{Project: testProject, Item: rUnit, Submission: testSubmission}),
			rArchitect:  session(port.SessionKindArchitect, port.Owner{Project: testProject, Item: rTask}),
			rTriager:    session(port.SessionKindTriager, port.Owner{Project: testProject, Report: rTriaging}),
			rDispatcher: session(port.SessionKindDispatcher, port.Owner{Project: testProject}),
			rAssist:     session(port.SessionKindAssistant, port.Owner{Conversation: testConversation}),
			rForeign:    session(port.SessionKindArchitect, port.Owner{Project: testOtherProject, Item: ids.ItemID(uid(112))}),
		},
		runs: map[ids.RunID]ids.SessionID{rEngineerRun: rEngineer, rArchitectRun: rArchitect, rAssistRun: rAssist},
		actions: map[ids.IdempotencyKey]core.ObjectRef{
			"start-engineer:u": {Kind: core.ObjectUnit, ID: string(rUnit)},
			"check:r":          {Kind: core.ObjectRequirement, ID: string(rRequirement)},
		},
		issues: map[port.IssueRef]ids.ItemID{{Ref: "issue-u"}: rUnit, {Ref: "issue-t"}: rTask},
		sent:   map[ids.ReportID]ids.ItemID{rSent: rTask},
		units:  []ids.ItemID{rUnit, rClosing},
		tasks:  []ids.ItemID{rTask},
		reports: []core.ReportRef{
			{ID: rAccepted, Progress: flow.ReportAccepted},
			{ID: rExistingUnit, Progress: flow.ReportExistingItem, Item: rUnit},
			{ID: rDeclined, Progress: flow.ReportDeclined},
			{ID: rTriaging, Progress: flow.ReportTriaging},
			{ID: rExistingTask, Progress: flow.ReportExistingItem, Item: rReportTask},
			{ID: ids.ReportID(uid(148)), Progress: flow.ReportCompleted},
			{ID: ids.ReportID(uid(149)), Progress: flow.ReportWithdrawn},
		},
		faults: []core.FaultRef{
			{Branch: "main", Task: rTask, RepairUnits: []ids.ItemID{rRepair1, rRepair2}},
			{Branch: "dev", Task: rTaskB, RepairUnits: []ids.ItemID{rRepair3, rRepair4}},
		},
		matters:  map[ids.RunID][]ids.ItemID{rArchitectRun: {rUnit, rClosing}},
		trains:   map[int64]ids.ItemID{7: rUnit},
		looks:    map[ids.SessionID]string{rDispatcher: "dev"},
		collated: []ids.ItemID{rCollated},
	}
}

func routed(k core.InputKind, p core.Payload) core.Input {
	return core.Input{Kind: k, Identity: p.Identity(), Project: testProject, At: inputAt, Payload: p}
}

func controlIn(c flow.Control) core.Input {
	req := flow.ControlRequest{ID: "conversation-1:call", Conversation: testConversation, Control: c}
	if c.Kind() == flow.ControlDiscardConversation {
		req.Conversation = ""
	}
	return routed(core.ControlInputKind(c.Kind()), core.ControlInput{Request: req})
}

func ledgerIn(kind port.LedgerChangeKind, item ids.ItemID, d port.ChangeDetail) core.Input {
	c := port.LedgerChange{Number: 9, Project: testProject, Item: item, Kind: kind, Detail: d}
	return routed(core.LedgerInputKind(kind), core.LedgerInput{Change: c})
}

func trainIn(p port.TrainPayload) core.Input {
	e := port.TrainEvent{Project: testProject, Seq: 4, Kind: p.Kind(), Entry: &port.EntryRef{Unit: rUnit}, Payload: p}
	return routed(core.TrainInputKind(e.Kind), core.TrainInput{Event: e})
}

func externalIn(kind port.ExternalChangeKind, issue string) core.Input {
	c := port.ExternalChange{Number: 3, Project: testProject, Kind: kind, Issue: port.IssueRef{Ref: issue}}
	return routed(core.ExternalInputKind(kind), core.ExternalInput{Change: c})
}

func timerIn(k core.InputKind, o core.ObjectRef) core.Input {
	return routed(k, core.TimerInput{Key: "timer:" + string(o.Kind), Object: o, Due: inputAt})
}

func serviceLevel(in core.Input) core.Input {
	in.Project = ""
	return in
}

func rows(t core.Table, in core.TableInput, kind core.ObjectKind, list ...string) []core.Route {
	out := make([]core.Route, len(list))
	for i, id := range list {
		out[i] = core.Route{Table: t, Input: in, Object: core.ObjectRef{Kind: kind, ID: id}}
	}
	return out
}

func unitRoute(in core.TableInput, id ids.ItemID) core.Route {
	return rows(core.TableUnits, in, core.ObjectUnit, string(id))[0]
}

func taskRoute(in core.TableInput, id ids.ItemID) core.Route {
	return rows(core.TableTasks, in, core.ObjectTask, string(id))[0]
}

func reportRoute(in core.TableInput, id ids.ReportID) core.Route {
	return rows(core.TableReports, in, core.ObjectReport, string(id))[0]
}

func faultRoute(in core.TableInput, branch string) core.Route {
	return rows(core.TableFaults, in, core.ObjectTargetBranch, branch)[0]
}

func otherRoute(in core.TableInput, o core.ObjectRef) core.Route {
	return core.Route{Table: core.TableOther, Input: in, Object: o}
}

func triggerRoute(kind core.ObjectKind, id ids.ItemID) core.Route {
	return core.Route{Table: core.TableTrigger, Object: core.ObjectRef{Kind: kind, ID: string(id)}}
}

func objectOf(kind core.ObjectKind, id string) core.ObjectRef {
	return core.ObjectRef{Kind: kind, ID: id}
}

type routeCase struct {
	name string
	in   core.Input
	want []core.Route
}

func controlCases() []routeCase {
	reason := "waits for the schema unit"
	project := objectOf(core.ObjectProject, "")
	stop := core.TableInput("重试、丢弃会话、中断和终止运行")
	dependency := flow.DependencySpec{On: rTaskB, Until: "approved", Blocks: "start", Reason: "needs the schema"}
	withPlan := func(in core.TableInput) []core.Route {
		return []core.Route{otherRoute(in, project), unitRoute("名额或策略参数变化", rUnit), unitRoute("名额或策略参数变化", rClosing)}
	}
	paused := func(in core.TableInput) []core.Route {
		const row = "暂停和恢复项目"
		return slices.Concat([]core.Route{otherRoute(in, project)},
			rows(core.TableUnits, row, core.ObjectUnit, string(rUnit), string(rClosing)),
			rows(core.TableTasks, row, core.ObjectTask, string(rTask)),
			rows(core.TableReports, row, core.ObjectReport, string(rAccepted), string(rExistingUnit), string(rTriaging), string(rExistingTask)))
	}
	answer := func(p ids.PendingID) core.Input { return controlIn(flow.AnswerPending{Pending: p, Choice: "continue"}) }
	return []routeCase{
		{"register project", controlIn(flow.RegisterProject{Directory: "/srv/app"}), []core.Route{otherRoute("登记项目", project)}},
		{"submit requirement", controlIn(flow.SubmitRequirement{Project: testProject, Statement: "a page"}), []core.Route{otherRoute("提交需求", project)}},
		{
			"withdraw requirement to its tasks and the faults they repair", controlIn(flow.WithdrawRequirement{Requirement: rRequirement}),
			[]core.Route{
				taskRoute("撤回需求，只对出自这个需求的任务", rTask), taskRoute("撤回需求，只对出自这个需求的任务", rEndedTask),
				faultRoute("修复所在任务的需求撤回", "main"),
			},
		},
		{"answer about a unit", answer(pUnit), []core.Route{unitRoute("engineer 的待定事项和用户的答复", rUnit)}},
		{"answer about a work item", answer(pWork), []core.Route{unitRoute("engineer 的待定事项和用户的答复", rUnit)}},
		{"answer about a task", answer(pTask), []core.Route{taskRoute("用户答复待定事项", rTask)}},
		{"answer about a report", answer(pReport), []core.Route{reportRoute("用户答复待定事项", rTriaging)}},
		{"answer about a target branch", answer(pBranch), []core.Route{faultRoute("用户答复待定事项", "main")}},
		{"answer about a credential", answer(pCred), []core.Route{otherRoute("答复待定事项", project)}},
		{"answer to an architect", answer(pArch), []core.Route{taskRoute("用户答复待定事项", rTask)}},
		{"answer to an engineer", answer(pEng), []core.Route{unitRoute("engineer 的待定事项和用户的答复", rUnit)}},
		{
			"give grant", controlIn(flow.GiveGrant{Project: testProject, Terms: flow.GrantTerms{Scope: "publish", UntilRevoked: true}}),
			[]core.Route{otherRoute("授予授权", project)},
		},
		{"revoke grant", controlIn(flow.RevokeGrant{Grant: flow.GrantID(uid(171))}), []core.Route{otherRoute("收回授权", project)}},
		{"add instruction", controlIn(flow.AddInstruction{Project: testProject, Words: "use tabs"}), []core.Route{otherRoute("增加和删除项目的指示", project)}},
		{
			"delete instruction", controlIn(flow.DeleteInstruction{Instruction: flow.InstructionID(uid(172))}),
			[]core.Route{otherRoute("增加和删除项目的指示", project)},
		},
		{
			"correct ledger", controlIn(flow.CorrectLedger{Event: ids.EventID(uid(173)), Reason: "wrong", EventFix: &flow.EventFix{Reason: &reason}}),
			[]core.Route{otherRoute("更正账上的内容", project)},
		},
		{"delete event", controlIn(flow.DeleteEvent{Event: ids.EventID(uid(173)), Reason: "wrong"}), []core.Route{otherRoute("删除账上的事件", project)}},
		{"tell an engineer", controlIn(flow.TellSession{Session: rEngineer, Text: "hi"}), []core.Route{unitRoute("用户的话和对它的答复", rUnit)}},
		{"tell an architect", controlIn(flow.TellSession{Session: rArchitect, Text: "hi"}), []core.Route{taskRoute("用户对 architect 说的话", rTask)}},
		{"tell a triage session", controlIn(flow.TellSession{Session: rTriager, Text: "hi"}), []core.Route{reportRoute("用户的话和对它的答复", rTriaging)}},
		{
			"tell a dispatcher", controlIn(flow.TellSession{Session: rDispatcher, Text: "hi"}),
			[]core.Route{{Table: core.TableDispatcher, Input: "用户的话", Object: project}},
		},
		{
			"tell an assistant", controlIn(flow.TellSession{Session: rAssist, Text: "hi"}),
			[]core.Route{otherRoute("向会话发话", objectOf(core.ObjectSession, string(rAssist)))},
		},
		{"hold a unit", controlIn(flow.HoldItem{Item: rUnit}), []core.Route{unitRoute("搁置条目", rUnit)}},
		{"hold a task", controlIn(flow.HoldItem{Item: rTask}), []core.Route{taskRoute("搁置条目", rTask)}},
		{"release a task", controlIn(flow.ReleaseHold{Item: rTask}), []core.Route{taskRoute("解除条目", rTask)}},
		{
			"release a unit, which has no row", controlIn(flow.ReleaseHold{Item: rUnit}),
			[]core.Route{otherRoute("解除条目", objectOf(core.ObjectUnit, string(rUnit)))},
		},
		{"pause to the project and its open objects", controlIn(flow.PauseProject{Project: testProject}), paused("暂停项目")},
		{"resume to the project and its open objects", controlIn(flow.ResumeProject{Project: testProject}), paused("恢复项目")},
		{"halt", controlIn(flow.HaltUnit{Unit: rUnit}), []core.Route{unitRoute("叫停单元", rUnit)}},
		{"alight", controlIn(flow.AlightUnit{Unit: rUnit}), []core.Route{unitRoute("让单元下车", rUnit)}},
		{"priority", controlIn(flow.SetPriority{Unit: rUnit, Priority: flow.PriorityHigh}), []core.Route{unitRoute("改优先级", rUnit)}},
		{"dependency", controlIn(flow.ChangeDependency{Unit: rUnit, Add: []flow.DependencySpec{dependency}}), []core.Route{unitRoute("修改单元", rUnit)}},
		{"cancel", controlIn(flow.CancelUnit{Unit: rUnit}), []core.Route{unitRoute("撤销单元", rUnit)}},
		{
			"cancel a unit in a batch under collation, also to the dispatcher queue", controlIn(flow.CancelUnit{Unit: rCollated}),
			[]core.Route{unitRoute("撤销单元", rCollated), {Table: core.TableDispatcher, Input: "对照期间批里的单元撤销、计划收回，或写明按原计划继续", Object: project}},
		},
		{"reopen", controlIn(flow.ReopenTask{Task: rTask}), []core.Route{taskRoute("重开任务", rTask)}},
		{"retry a unit's action", controlIn(flow.Retry{Target: flow.RetryTarget{Action: "start-engineer:u"}}), []core.Route{unitRoute(stop, rUnit)}},
		{
			"retry a requirement's action", controlIn(flow.Retry{Target: flow.RetryTarget{Action: "check:r"}}),
			[]core.Route{otherRoute("重试", objectOf(core.ObjectRequirement, string(rRequirement)))},
		},
		{"retry a reviewer", controlIn(flow.Retry{Target: flow.RetryTarget{Session: rReviewer}}), []core.Route{unitRoute(stop, rUnit)}},
		{
			"retry an architect", controlIn(flow.Retry{Target: flow.RetryTarget{Session: rArchitect}}),
			[]core.Route{otherRoute("重试", objectOf(core.ObjectTask, string(rTask)))},
		},
		{"retry dispatch", controlIn(flow.Retry{Target: flow.RetryTarget{Dispatch: testProject}}), []core.Route{otherRoute("重试", project)}},
		{"discard an engineer", controlIn(flow.DiscardSession{Session: rEngineer}), []core.Route{unitRoute(stop, rUnit)}},
		{
			"discard a triage session", controlIn(flow.DiscardSession{Session: rTriager}),
			[]core.Route{otherRoute("丢弃会话", objectOf(core.ObjectReport, string(rTriaging)))},
		},
		{"interrupt an engineer's run", controlIn(flow.InterruptRun{Run: rEngineerRun}), []core.Route{unitRoute(stop, rUnit)}},
		{
			"interrupt an architect's run", controlIn(flow.InterruptRun{Run: rArchitectRun}),
			[]core.Route{otherRoute("中断运行", objectOf(core.ObjectTask, string(rTask)))},
		},
		{
			"terminate an assistant's run", serviceLevel(controlIn(flow.TerminateRun{Run: rAssistRun})),
			[]core.Route{otherRoute("终止运行", objectOf(core.ObjectSession, string(rAssist)))},
		},
		{
			"discard a conversation", serviceLevel(controlIn(flow.DiscardConversation{Conversation: testConversation, Session: rAssist})),
			[]core.Route{otherRoute("丢弃助理对话", objectOf(core.ObjectSession, string(rAssist)))},
		},
		{
			"policy to the project and its units", controlIn(flow.SetPolicy{Project: testProject, Parameters: json.RawMessage(`{"engineers":3}`)}),
			withPlan("设定策略参数"),
		},
	}
}

func eventCases() []routeCase {
	project := objectOf(core.ObjectProject, "")
	report := port.ReportPayload{Report: 7, ReportKind: port.ReportKindNeedsAuthor}
	judge := report
	judge.ReportKind = port.ReportKindNeedsJudgement
	plan := &port.Dependency{Kind: port.ConstraintKindDependency, Waiting: rUnit, Counterpart: rTaskB, Until: port.UntilApproved, Blocks: port.BlocksPlan}
	wait := &port.Dependency{Kind: port.ConstraintKindWait, Waiting: rWork, Counterpart: rTaskB}
	event := func(item ids.ItemID, e port.EventKind) core.Input {
		return ledgerIn(port.LedgerChangeEvent, item, port.ChangeDetail{EventKind: e})
	}
	return []routeCase{
		{"boarded", trainIn(port.BoardedPayload{}), []core.Route{unitRoute("上车", rUnit)}},
		{"voided", trainIn(port.VoidedPayload{}), []core.Route{unitRoute("作废", rUnit)}},
		{"landed", trainIn(port.LandedPayload{}), []core.Route{unitRoute("落地", rUnit)}},
		{"needs author", trainIn(report), []core.Route{unitRoute("需要作者处理", rUnit)}},
		{"needs judgement", trainIn(judge), []core.Route{unitRoute("需要判断", rUnit)}},
		{"yielded", trainIn(port.YieldedPayload{Cause: port.YieldCauseHold}), []core.Route{unitRoute("已让出", rUnit)}},
		{"target broken", trainIn(port.TargetBrokenPayload{Target: "main"}), []core.Route{faultRoute("目标分支故障", "main")}},
		{"target recovered", trainIn(port.TargetRecoveredPayload{Target: "main"}), []core.Route{faultRoute("目标分支恢复", "main")}},
		{"landed content gone", trainIn(port.LandedContentGonePayload{Target: "main"}), []core.Route{otherRoute("已落地的内容不在了", project)}},
		{"sandbox unusable", trainIn(port.SandboxUnusablePayload{Cause: port.SandboxCauseMountRejected}), []core.Route{otherRoute("专用沙箱不能用", project)}},

		{
			"plan dependency met, to the unit and its task", ledgerIn(port.LedgerChangeConstraintMet, rUnit, port.ChangeDetail{Constraint: plan}),
			[]core.Route{unitRoute("依赖或等待变为满足", rUnit), taskRoute("名下单元限制写计划的依赖满足", rTask)},
		},
		{
			"wait of a work item met", ledgerIn(port.LedgerChangeConstraintMet, rWork, port.ChangeDetail{Constraint: wait}),
			[]core.Route{unitRoute("依赖或等待变为满足", rUnit)},
		},
		{"unmet", ledgerIn(port.LedgerChangeConstraintUnmet, rUnit, port.ChangeDetail{Constraint: plan}), []core.Route{unitRoute("依赖或等待不再满足", rUnit)}},
		{
			"never met", ledgerIn(port.LedgerChangeConstraintNeverMet, rUnit, port.ChangeDetail{Constraint: plan}),
			[]core.Route{unitRoute("依赖或等待不会满足", rUnit)},
		},
		{"counterpart of a unit's hold ended", ledgerIn(port.LedgerChangeHoldItemEnded, rUnit, port.ChangeDetail{}), []core.Route{unitRoute("定义冲突的对方结束", rUnit)}},
		{
			"counterpart of a task's hold ended", ledgerIn(port.LedgerChangeHoldItemEnded, rTask, port.ChangeDetail{}),
			[]core.Route{otherRoute("定义冲突的对方结束", objectOf(core.ObjectTask, string(rTask)))},
		},
		{"units ended", ledgerIn(port.LedgerChangeUnitsEnded, rTask, port.ChangeDetail{}), []core.Route{taskRoute("名下一个单元结束", rTask)}},
		{"unit's hold released", ledgerIn(port.LedgerChangeHoldReleased, rUnit, port.ChangeDetail{}), []core.Route{unitRoute("一条搁置解除", rUnit)}},
		{
			"task's hold released", ledgerIn(port.LedgerChangeHoldReleased, rTask, port.ChangeDetail{}),
			[]core.Route{otherRoute("一条搁置解除", objectOf(core.ObjectTask, string(rTask)))},
		},
		{"work item started triggers its unit", event(rWork, port.EventStarted), []core.Route{triggerRoute(core.ObjectUnit, rUnit)}},
		{"work item completed is no unit's end", event(rWork, port.EventCompleted), []core.Route{triggerRoute(core.ObjectUnit, rUnit)}},
		{"decision without an item", ledgerIn(port.LedgerChangeDecisionRecorded, "", port.ChangeDetail{}), nil},
		{"pending raised on a task", ledgerIn(port.LedgerChangePendingRaised, rTask, port.ChangeDetail{}), []core.Route{triggerRoute(core.ObjectTask, rTask)}},
		{
			"unit landed, to the reports pointing to it", event(rUnit, port.EventLanded),
			[]core.Route{triggerRoute(core.ObjectUnit, rUnit), reportRoute("一个任务或单元结束", rExistingUnit)},
		},
		{
			"last repair unit ended", event(rRepair2, port.EventCancelled),
			[]core.Route{triggerRoute(core.ObjectUnit, rRepair2), faultRoute("修复单元全部结束", "main")},
		},
		{"a repair unit ended with another open", event(rRepair3, port.EventLanded), []core.Route{triggerRoute(core.ObjectUnit, rRepair3)}},
		{
			"task completed, to its report and the reports pointing to it", event(rReportTask, port.EventCompleted),
			[]core.Route{
				triggerRoute(core.ObjectTask, rReportTask), reportRoute("一个任务或单元结束", rAccepted),
				reportRoute("一个任务或单元结束", rExistingTask),
			},
		},
		{
			"task reopened, to its report", event(rReportTask, port.EventReopened),
			[]core.Route{triggerRoute(core.ObjectTask, rReportTask), reportRoute("出自它的任务重开", rAccepted)},
		},

		{"issue of a unit closed", externalIn(port.ExternalChangeKindIssueClosed, "issue-u"), []core.Route{unitRoute("issue 关闭、重开和新评论", rUnit)}},
		{
			"issue of a task commented", externalIn(port.ExternalChangeKindIssueCommented, "issue-t"),
			[]core.Route{taskRoute("任务的 issue 关闭、重开和新评论", rTask)},
		},
		{"issue the service did not open", externalIn(port.ExternalChangeKindIssueReopened, "issue-x"), nil},
		{"branch moved", externalIn(port.ExternalChangeKindBranchMoved, ""), []core.Route{otherRoute("目标分支移动", project)}},
		{"token invalid", externalIn(port.ExternalChangeKindTokenInvalid, ""), []core.Route{otherRoute("平台的令牌失效", project)}},
		{"token restored", externalIn(port.ExternalChangeKindTokenRestored, ""), []core.Route{otherRoute("平台的令牌恢复", project)}},
	}
}

func laterCases() []routeCase {
	project := objectOf(core.ObjectProject, "")
	assistant := objectOf(core.ObjectSession, string(rAssist))
	situation := func(k core.InputKind, s ids.SessionID) core.Input {
		return routed(k, core.SituationInput{Run: rEngineerRun, Session: s})
	}
	delivery := func(k core.InputKind, p core.DeliveryInput) core.Input {
		p.Number, p.From = 1, testOtherProject
		return routed(k, p)
	}
	const silent, invalid = "运行没有输出或不肯停下", "`intake` 提出的，连续没有交回合法结果到上限，以及这种情形已经过去"
	unit := objectOf(core.ObjectUnit, string(rUnit))
	return []routeCase{
		{"engineer without output", situation(core.InputSituationNoOutput, rEngineer), []core.Route{unitRoute(silent, rUnit)}},
		{"architect not stopping passed", situation(core.InputSituationNotStoppingPassed, rArchitect), []core.Route{taskRoute(silent, rTask)}},
		{"triage session without output passed", situation(core.InputSituationNoOutputPassed, rTriager), []core.Route{reportRoute(silent, rTriaging)}},
		{
			"dispatcher not stopping", situation(core.InputSituationNotStopping, rDispatcher),
			[]core.Route{{Table: core.TableDispatcher, Input: silent, Object: project}},
		},
		{"assistant without output", serviceLevel(situation(core.InputSituationNoOutput, rAssist)), []core.Route{otherRoute("运行长时间没有输出", assistant)}},
		{
			"assistant not stopping", serviceLevel(situation(core.InputSituationNotStopping, rAssist)),
			[]core.Route{otherRoute("运行不肯停下，即要求停下之后过了时限还没有退出", assistant)},
		},
		{
			"assistant situation passed", serviceLevel(situation(core.InputSituationNotStoppingPassed, rAssist)),
			[]core.Route{otherRoute("这两种情形已经过去", assistant)},
		},
		{"assistant invalid", serviceLevel(situation(core.InputSituationAssistantInvalid, rAssist)), []core.Route{otherRoute(invalid, assistant)}},
		{"assistant invalid passed", serviceLevel(situation(core.InputSituationAssistantInvalidPassed, rAssist)), []core.Route{otherRoute(invalid, assistant)}},

		{
			"report delivered", delivery(core.InputDeliveryReport, core.DeliveryInput{Report: rNew, Task: rTaskB, Content: "add"}),
			[]core.Route{reportRoute("报告到达", rNew)},
		},
		{
			"conclusion to the sending task", delivery(core.InputDeliveryConclusion, core.DeliveryInput{Report: rSent, Conclusion: flow.ReportAccepted}),
			[]core.Route{taskRoute("受理的结论、完成的说明到达", rTask)},
		},
		{
			"completion to the sending task", delivery(core.InputDeliveryCompletion, core.DeliveryInput{Report: rSent, Content: "done"}),
			[]core.Route{taskRoute("受理的结论、完成的说明到达", rTask)},
		},
		{
			"withdrawal to the report and its tasks", delivery(core.InputDeliveryWithdrawal, core.DeliveryInput{Report: rAccepted}),
			[]core.Route{reportRoute("发起方已撤回的通知", rAccepted), taskRoute("发起方已撤回的通知，只对出自这份报告的任务", rReportTask)},
		},

		{"revisit", timerIn(core.InputTimerRevisit, unit), []core.Route{unitRoute("到点恢复", rUnit)}},
		{"dispatch retry", timerIn(core.InputTimerDispatchRetry, project), []core.Route{otherRoute("停止派发之后再试", project)}},
		{"deferred input retry", timerIn(core.InputTimerDeferredInputRetry, project), []core.Route{otherRoute("暂缓的输入重试", project)}},
		{"unboard again", timerIn(core.InputTimerUnboardAgain, unit), []core.Route{otherRoute("再次要求下车", unit)}},
		{"sandbox idle", timerIn(core.InputTimerSandboxIdle, project), []core.Route{otherRoute("专用沙箱空闲", project)}},
		{
			"fetch target branch", timerIn(core.InputTimerFetchTargetBranch, objectOf(core.ObjectTargetBranch, "main")),
			[]core.Route{otherRoute("定时抓取目标分支", objectOf(core.ObjectTargetBranch, "main"))},
		},
		{"action records expired", timerIn(core.InputTimerActionRecordsExpired, project), []core.Route{otherRoute("动作记录保留期满", project)}},
	}
}

func runIn(s ids.SessionID, r kinds.Result) core.Input {
	raw, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	out := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(r.ResultKind()), Raw: raw}}
	return routed(core.InputRunOutcome, core.RunInput{Run: rArchitectRun, Session: s, Outcome: out, Result: r})
}

func endedIn(s ids.SessionID, out port.Outcome) core.Input {
	return routed(core.InputRunOutcome, core.RunInput{Run: rEngineerRun, Session: s, Outcome: out})
}

func questionIn(k core.InputKind, s ids.SessionID) core.Input {
	q := port.QuestionRecord{ID: "question-1", Run: rEngineerRun, Session: s, Target: rTask, Text: "which branch?"}
	if k != core.InputQuestionAsked {
		q.Answer = &port.Answer{Text: "main"}
	}
	return routed(k, core.QuestionInput{Question: q})
}

func resultCases() []routeCase {
	const (
		tellUnit, tellTask, tellReport = "用户的话和对它的答复", "用户对 architect 说的话", "用户的话和对它的答复"
		matter, credentials            = "对交办的事的结论", "凭证取不到而没有启动"
	)
	project, task := objectOf(core.ObjectProject, ""), objectOf(core.ObjectTask, string(rTask))
	dispatcher := func(in core.TableInput) core.Route {
		return core.Route{Table: core.TableDispatcher, Input: in, Object: project}
	}
	withTell := func(r core.Route) []core.Route {
		tell := map[core.Table]core.Route{
			core.TableUnits: unitRoute(tellUnit, rUnit), core.TableTasks: taskRoute(tellTask, rTask),
			core.TableReports: reportRoute(tellReport, rTriaging), core.TableDispatcher: dispatcher("用户的话"),
		}
		return []core.Route{tell[r.Table], r}
	}
	pending := []kinds.PendingItem{{Kind: "decision", Question: "which?"}}
	architect := &kinds.ArchitectResult{
		Conclusion: kinds.Conclusion{Matter: "7", Outcome: kinds.OutcomeVerify},
		Decisions:  []kinds.Decision{{Question: "which?"}}, AddUnits: []kinds.NewUnit{{Ref: "u1", Title: "new"}},
		Modify: []kinds.ItemChange{{Item: rWork, Title: "renamed"}}, Cancel: []kinds.Cancellation{{Item: rRepair4}, {Item: rWork}},
		Plans: []kinds.PlanFile{{Unit: rUnit, Path: "plan.md"}, {UnitRef: "u1", Path: "new.md"}}, WithdrawPlans: []ids.ItemID{rClosing},
		AddTasks: []kinds.NewTask{{Title: "more"}}, Task: &kinds.TaskUpdate{Scope: "less"},
		Halt: []kinds.UnitRequest{{Unit: rUnit}}, Unboard: []kinds.UnitRequest{{Unit: rUnit}}, Pending: pending,
		Reports: []kinds.Report{{Project: testOtherProject, Content: "needs"}}, TrainAnswer: &kinds.TrainAnswer{Report: 7, Answer: kinds.TrainAnswerKindRetry},
		Verification: &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "ok"}, NoMoreUnits: true,
	}
	architectRoutes := []core.Route{
		otherRoute("新的决策", task), taskRoute("新增、修改或撤销单元，交回计划", rTask), unitRoute("修改单元", rUnit),
		unitRoute("交回新计划", rUnit), unitRoute("收回计划", rClosing), taskRoute("登记任务", rTask),
		otherRoute("改本任务的范围和完成标准", task), taskRoute("待定事项", rTask), unitRoute("叫停单元", rUnit),
		unitRoute("撤销单元", rRepair4), unitRoute("让单元下车", rUnit),
		dispatcher("对照期间批里的单元撤销、计划收回，或写明按原计划继续"), taskRoute("architect 写出跨项目的报告", rTask),
		taskRoute(tellTask, rTask), unitRoute("对报告的答复", rUnit), unitRoute(matter, rUnit), unitRoute(matter, rClosing),
		taskRoute("验收通过", rTask), taskRoute("“没有后续”的声明", rTask),
	}
	fix := func(o kinds.Outcome) *kinds.ArchitectResult {
		return &kinds.ArchitectResult{Conclusion: kinds.Conclusion{Matter: "8", Outcome: o, Reason: "outside"}}
	}
	failed := &kinds.ArchitectResult{
		Conclusion:   kinds.Conclusion{Matter: "9", Outcome: kinds.OutcomeVerify},
		Verification: &kinds.Verification{Result: kinds.VerificationResultFailed, Text: "no"},
	}
	misplaced := &kinds.ArchitectResult{
		Conclusion:   kinds.Conclusion{Matter: "10", Outcome: kinds.OutcomeBreakdown},
		Verification: &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "ok"}, NoMoreUnits: true,
	}
	noMatter := runIn(rArchitect, failed).Payload.(core.RunInput)
	noMatter.Run = rEngineerRun
	cause := &kinds.DispatcherRootCause{Cause: kinds.CauseKindUnit, Explanation: "broke it", Unit: rRepair4}
	notStarted := func(r port.NotStartedReason) port.Outcome {
		return port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: r}
	}
	stoppedWith := func(s ids.SessionID, r kinds.Result) core.Input {
		p := runIn(s, r).Payload.(core.RunInput)
		p.Outcome.Kind = port.OutcomeStopped
		return routed(core.InputRunOutcome, p)
	}
	const (
		start   = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
		backend = "因沙箱后端连不上而没有执行的动作"
	)
	return []routeCase{
		{
			"engineer submits with a pending item", runIn(rEngineer, &kinds.EngineerSubmit{Pending: pending}),
			slices.Concat([]core.Route{unitRoute("engineer 的待定事项和用户的答复", rUnit)}, withTell(unitRoute("可以送审或报告", rUnit))),
		},
		{"engineer reports", runIn(rEngineer, &kinds.EngineerReport{}), withTell(unitRoute("可以送审或报告", rUnit))},
		{"engineer needs a worktree", runIn(rEngineer, &kinds.EngineerNeedWorktree{}), withTell(unitRoute("需要 worktree", rUnit))},
		{"engineer revisits", runIn(rEngineer, &kinds.EngineerRevisit{}), withTell(unitRoute("到点再看", rUnit))},
		{"engineer waits", runIn(rEngineer, &kinds.EngineerWait{}), withTell(unitRoute("等答复", rUnit))},
		{"engineer blocked", runIn(rEngineer, &kinds.EngineerBlocked{}), withTell(unitRoute("做不下去", rUnit))},
		{"engineer needs no rework", runIn(rEngineer, &kinds.EngineerNoRework{}), withTell(unitRoute("对照新计划的结论", rUnit))},
		{"engineer reworks", runIn(rEngineer, &kinds.EngineerRework{}), withTell(unitRoute("对照新计划的结论", rUnit))},
		{"engineer fixes mechanically", runIn(rEngineer, &kinds.EngineerMechanicalFix{}), withTell(unitRoute("机械修正或实质问题", rUnit))},
		{"engineer finds it substantive", runIn(rEngineer, &kinds.EngineerSubstantive{}), withTell(unitRoute("机械修正或实质问题", rUnit))},
		{"engineer only replies", runIn(rEngineer, &kinds.EngineerReplyOnly{}), []core.Route{unitRoute(tellUnit, rUnit)}},
		{"review approves", runIn(rReviewer, &kinds.ReviewerApprove{}), withTell(unitRoute("评审的结论", rUnit))},
		{"review returns", runIn(rReviewer, &kinds.ReviewerReturn{}), withTell(unitRoute("评审的结论", rUnit))},
		{"re-review passes", runIn(rReviewer, &kinds.ReviewerRereviewPass{}), withTell(unitRoute("重审的结论", rUnit))},
		{"re-review returns", runIn(rReviewer, &kinds.ReviewerRereviewReturn{}), withTell(unitRoute("重审的结论", rUnit))},
		{"fix check passes", runIn(rReviewer, &kinds.ReviewerFixPass{}), withTell(unitRoute("机械修正核对的结论", rUnit))},
		{"fix check fails", runIn(rReviewer, &kinds.ReviewerFixFail{}), withTell(unitRoute("机械修正核对的结论", rUnit))},
		{"triage accepts", runIn(rTriager, &kinds.TriagerAccept{}), withTell(reportRoute("受理", rTriaging))},
		{"triage recommends", runIn(rTriager, &kinds.TriagerRecommend{}), withTell(reportRoute("建议受理", rTriaging))},
		{"triage finds an item", runIn(rTriager, &kinds.TriagerExisting{}), withTell(reportRoute("本项目已有条目在做", rTriaging))},
		{"triage declines", runIn(rTriager, &kinds.TriagerDecline{}), withTell(reportRoute("不受理、信息不够", rTriaging))},
		{"triage lacks information", runIn(rTriager, &kinds.TriagerInsufficient{}), withTell(reportRoute("不受理、信息不够", rTriaging))},
		{"plan check", runIn(rDispatcher, &kinds.DispatcherPlanCheck{}), withTell(dispatcher("对照计划的结论"))},
		{
			"cause in a unit, to the fault looked into and the unit's task", runIn(rDispatcher, cause),
			append(withTell(dispatcher("目标分支故障的起因")), faultRoute("调度会话指出起因", "dev"), taskRoute("目标分支故障指向它的单元", rTaskB)),
		},
		{"architect result in the order of the input list, a duplicate route once", runIn(rArchitect, architect), architectRoutes},
		{
			"architect repairing a fault concludes it", runIn(rArchitect, fix(kinds.OutcomeNotCausedHere)),
			[]core.Route{taskRoute(tellTask, rTask), faultRoute("architect 认为不是本任务引起", "main")},
		},
		{
			"architect registers repair units", runIn(rArchitect, fix(kinds.OutcomeFixUnits)),
			[]core.Route{taskRoute(tellTask, rTask), faultRoute("architect 登记了修复单元", "main")},
		},
		{
			"architect gives the repair up", runIn(rArchitect, fix(kinds.OutcomeNoFix)),
			[]core.Route{taskRoute(tellTask, rTask), faultRoute("architect 交回不再修复", "main")},
		},
		{
			"architect concludes a matter without units", routed(core.InputRunOutcome, noMatter),
			[]core.Route{taskRoute(tellTask, rTask), otherRoute(matter, task), taskRoute("验收不通过", rTask)},
		},
		{
			"architect gives a verification with the conclusion of another matter", runIn(rArchitect, misplaced),
			[]core.Route{taskRoute("architect 没有合法的结果", rTask)},
		},
		{"architect only replies", runIn(rArchitect, &kinds.ArchitectReplyOnly{}), []core.Route{taskRoute(tellTask, rTask)}},

		{"engineer stopped", endedIn(rEngineer, port.Outcome{Kind: port.OutcomeStopped}), []core.Route{unitRoute("已经停下", rUnit)}},
		{"architect stopped", endedIn(rArchitect, port.Outcome{Kind: port.OutcomeStopped}), []core.Route{taskRoute("architect 已经停下", rTask)}},
		{"triage stopped", endedIn(rTriager, port.Outcome{Kind: port.OutcomeStopped}), []core.Route{reportRoute("受理会话已经停下", rTriaging)}},
		{"dispatcher stopped", endedIn(rDispatcher, port.Outcome{Kind: port.OutcomeStopped}), []core.Route{dispatcher("已经停下")}},
		{
			"engineer stopped with a result", stoppedWith(rEngineer, &kinds.EngineerBlocked{}),
			append(withTell(unitRoute("做不下去", rUnit)), unitRoute("已经停下", rUnit)),
		},
		{
			"review stopped with a conclusion", stoppedWith(rReviewer, &kinds.ReviewerApprove{}),
			append(withTell(unitRoute("评审的结论", rUnit)), unitRoute("已经停下", rUnit)),
		},
		{
			"architect stopped with a result", stoppedWith(rArchitect, architect),
			append(slices.Clone(architectRoutes), taskRoute("architect 已经停下", rTask)),
		},
		{"engineer run lost", endedIn(rEngineer, port.Outcome{Kind: port.OutcomeLost}), []core.Route{unitRoute("没有合法的结果", rUnit)}},
		{
			"architect result invalid", endedIn(rArchitect, port.Outcome{Kind: port.OutcomeInvalidResult, Problems: []string{"x"}}),
			[]core.Route{taskRoute("architect 没有合法的结果", rTask)},
		},
		{"triage without result", endedIn(rTriager, port.Outcome{Kind: port.OutcomeNoResult}), []core.Route{reportRoute("受理会话没有合法的结果", rTriaging)}},
		{"dispatcher server error", endedIn(rDispatcher, port.Outcome{Kind: port.OutcomeServerError}), []core.Route{dispatcher("没有合法的结果")}},
		{
			"engineer login expired", endedIn(rEngineer, port.Outcome{Kind: port.OutcomeLoginExpired}),
			[]core.Route{otherRoute("因登录过期、限流或额度用完而失败", objectOf(core.ObjectUnit, string(rUnit)))},
		},
		{"architect rate limited", endedIn(rArchitect, port.Outcome{Kind: port.OutcomeRateLimited}), []core.Route{otherRoute("因登录过期、限流或额度用完而失败", task)}},
		{
			"engineer without credentials", endedIn(rEngineer, notStarted(port.NotStartedCredentialsMissing)),
			[]core.Route{unitRoute(credentials, rUnit)},
		},
		{
			"review without credentials", endedIn(rReviewer, notStarted(port.NotStartedCredentialsMissing)),
			[]core.Route{otherRoute("服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理", objectOf(core.ObjectUnit, string(rUnit)))},
		},
		{"architect without a place", endedIn(rArchitect, notStarted(port.NotStartedNoCapacity)), []core.Route{otherRoute(start, task)}},
		{
			"engineer whose sandbox backend is unreachable", endedIn(rEngineer, notStarted(port.NotStartedBackendUnreachable)),
			[]core.Route{otherRoute(backend, objectOf(core.ObjectUnit, string(rUnit)))},
		},
		{"architect whose sandbox backend is unreachable", endedIn(rArchitect, notStarted(port.NotStartedBackendUnreachable)), []core.Route{otherRoute(backend, task)}},

		{
			"engineer asks its task", questionIn(core.InputQuestionAsked, rEngineer),
			[]core.Route{unitRoute("engineer 的提问", rUnit), taskRoute("engineer 或别的 architect 的提问", rTask)},
		},
		{
			"another project's architect asks", questionIn(core.InputQuestionAsked, rForeign),
			[]core.Route{taskRoute("engineer 或别的 architect 的提问", rTask)},
		},
		{"answer to an engineer", questionIn(core.InputQuestionAnswered, rEngineer), []core.Route{unitRoute("对 engineer 提问的答复", rUnit)}},
		{"answer released to an architect", questionIn(core.InputQuestionAnswerReleased, rArchitect), []core.Route{taskRoute("对 architect 提问的答复", rTask)}},
		{
			"answer to another project's architect", questionIn(core.InputQuestionAnswered, rForeign),
			[]core.Route{otherRoute("对提问的答复，包括别的项目的处理线放行的", task)},
		},
		{
			"assistant run ended", serviceLevel(routed(core.InputAssistantRunEnded, core.AssistantInput{Run: rAssistRun, Session: rAssist})),
			[]core.Route{otherRoute("它的运行已经结束", objectOf(core.ObjectSession, string(rAssist)))},
		},
	}
}

func actionCases() []routeCase {
	unit, report := objectOf(core.ObjectUnit, string(rUnit)), objectOf(core.ObjectReport, string(rTriaging))
	task, project := objectOf(core.ObjectTask, string(rTask)), objectOf(core.ObjectProject, "")
	requirement := objectOf(core.ObjectRequirement, string(rRequirement))
	act := func(k core.ActionKind, st core.ActionStatus, o core.ObjectRef, want core.Route) routeCase {
		p := core.ActionResultInput{Action: core.ActionRef{Kind: k, Key: ids.IdempotencyKey(string(k) + ":1"), Object: o}, Outcome: core.ActionOutcome{Status: st}, Try: 1}
		return routeCase{string(k) + " " + string(st), routed(core.InputActionResult, p), []core.Route{want}}
	}
	onUnit := func(k core.ActionKind, st core.ActionStatus, in core.TableInput) routeCase {
		return act(k, st, unit, unitRoute(in, rUnit))
	}
	const (
		start = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
		check = "需求和受理结论的核对"
		issue = "任务 issue 的开、重新打开、关联和取消关联"
		fetch = "更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元"
	)
	return []routeCase{
		onUnit(core.ActionPrepareWorktree, core.StatusDone, "worktree 备好"),
		onUnit(core.ActionOpenUnitIssue, core.StatusFailed, "补开 issue 的结果"),
		onUnit(core.ActionCheckSubmission, core.StatusDone, "送审核对的结果"),
		onUnit(core.ActionExportAndCheckFix, core.StatusNotExecuted, "修正导出"),
		onUnit(core.ActionHandOver, core.StatusDone, "交来和更新单元的结果"),
		onUnit(core.ActionUpdateHandedUnit, core.StatusFailed, "交来和更新单元的结果"),
		onUnit(core.ActionAnswerReport, core.StatusDone, "答复报告的结果"),
		onUnit(core.ActionUnboardForRework, core.StatusDone, "下车的结果"),
		onUnit(core.ActionUnboardToWait, core.StatusDone, "下车的结果"),
		onUnit(core.ActionUnboardForCancel, core.StatusFailed, "下车的结果"),
		onUnit(core.ActionHoldOnTrain, core.StatusDone, "搁置和解除的结果"),
		onUnit(core.ActionReleaseOnTrain, core.StatusDone, "搁置和解除的结果"),
		onUnit(core.ActionCheckSubmission, core.StatusRetryLimit, "重试到上限"),
		onUnit(core.ActionStartEngineer, core.StatusRetryLimit, "重试到上限"),
		onUnit(core.ActionStartEngineer, core.StatusCredentialsMissing, "凭证取不到而没有启动"),
		act(core.ActionStartReview, core.StatusCredentialsMissing, unit, otherRoute(start, unit)),
		act(core.ActionStartEngineer, core.StatusNoSandboxPlace, unit, otherRoute(start, unit)),
		act(core.ActionStartEngineer, core.StatusDone, unit, otherRoute(start, unit)),
		act(core.ActionComputeChangeSize, core.StatusDone, unit, otherRoute("算出改动规模", unit)),
		act(core.ActionCleanUpBranchAndWorktree, core.StatusFailed, unit, otherRoute("清理分支和 worktree", unit)),
		act(core.ActionReopenUnitIssue, core.StatusDone, unit, otherRoute(issue, unit)),
		act(core.ActionLinkUnitIssue, core.StatusDone, unit, otherRoute(issue, unit)),
		act(core.ActionCloseUnitIssue, core.StatusDone, unit, otherRoute("关 issue", unit)),
		act(core.ActionCheckTriageConclusion, core.StatusDone, report, reportRoute("受理或建议受理核对的结果", rTriaging)),
		act(core.ActionCheckTriageConclusion, core.StatusRetryLimit, report, otherRoute(check, report)),
		act(core.ActionDeliverToProject, core.StatusDone, report, otherRoute("停下的消息，中断和终止，投递", report)),
		act(core.ActionCheckRequirement, core.StatusDone, requirement, otherRoute(check, requirement)),
		act(core.ActionCheckRequirement, core.StatusRetryLimit, requirement, otherRoute(check, requirement)),
		act(core.ActionStartArchitect, core.StatusRetryLimit, task, otherRoute(start, task)),
		act(core.ActionOpenTaskIssue, core.StatusDone, task, otherRoute(issue, task)),
		act(core.ActionAnswerQuestion, core.StatusDone, task, otherRoute("由引擎答复提问", task)),
		act(core.ActionAnswerQuestion, core.StatusRetryLimit, task, otherRoute("由引擎答复提问", task)),
		act(core.ActionSetTrainParams, core.StatusDone, project, otherRoute("设定列车参数", project)),
		act(core.ActionPauseProjectOnTrain, core.StatusDone, project, otherRoute("暂停和恢复", project)),
		act(core.ActionCreateProjectSandbox, core.StatusNoSandboxPlace, project,
			otherRoute("建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种", project)),
		act(core.ActionFetchTargetBranch, core.StatusDone, project, otherRoute(fetch, project)),
		act(core.ActionUpdateRemoteRefs, core.StatusDone, objectOf(core.ObjectTargetBranch, "main"), otherRoute(fetch, objectOf(core.ObjectTargetBranch, "main"))),
		act(core.ActionSetObservation, core.StatusDone, project, otherRoute("设定观察参数", project)),
		act(core.ActionStopRun, core.StatusDone, objectOf(core.ObjectSession, string(rEngineer)),
			otherRoute("停下的消息，中断和终止，投递", objectOf(core.ObjectSession, string(rEngineer)))),
	}
}

// unitWorkCases are results of the actions that prepare, check and use a
// started unit's worktree, the check's "gone" marker set where the name says
// so.
func unitWorkCases() []routeCase {
	unit := objectOf(core.ObjectUnit, string(rUnit))
	gone, err := json.Marshal(core.WorktreeChecked{WorkBranchGone: true})
	if err != nil {
		panic(err)
	}
	act := func(k core.ActionKind, st core.ActionStatus, data json.RawMessage, want core.Route) routeCase {
		name := string(k) + " " + string(st)
		if data != nil {
			name += " gone"
		}
		p := core.ActionResultInput{
			Action:  core.ActionRef{Kind: k, Key: ids.IdempotencyKey(string(k) + ":1"), Object: unit},
			Outcome: core.ActionOutcome{Status: st, Data: data}, Try: 1,
		}
		return routeCase{name, routed(core.InputActionResult, p), []core.Route{want}}
	}
	const start = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	prepared, checked := unitRoute("worktree 备好", rUnit), unitRoute("送审核对的结果", rUnit)
	branchGone := unitRoute("工作分支不在了", rUnit)
	return []routeCase{
		act(core.ActionPrepareWorktree, core.StatusDone, nil, prepared),
		act(core.ActionPrepareWorktree, core.StatusFailed, nil, prepared),
		act(core.ActionPrepareWorktree, core.StatusNoSandboxPlace, nil, prepared),
		act(core.ActionCheckSubmission, core.StatusDone, nil, checked),
		act(core.ActionCheckSubmission, core.StatusDone, gone, checked),
		act(core.ActionCheckSubmission, core.StatusFailed, nil, checked),
		act(core.ActionStartEngineer, core.StatusDone, gone, branchGone),
		act(core.ActionStartReview, core.StatusDone, gone, branchGone),
		act(core.ActionExportAndCheckFix, core.StatusDone, gone, branchGone),
		act(core.ActionStartEngineer, core.StatusDone, nil, otherRoute(start, unit)),
		act(core.ActionStartReview, core.StatusFailed, gone, otherRoute(start, unit)),
		act(core.ActionExportAndCheckFix, core.StatusDone, nil, unitRoute("修正导出", rUnit)),
		act(core.ActionStartEngineer, core.StatusRetryLimit, gone, unitRoute("重试到上限", rUnit)),
	}
}

// TestRouteUnitWorkResults checks that the results of preparing a worktree
// and of checking a submission route by their kind whatever their ending,
// the check's finding that the work branch is gone included, and that a done
// engineer start, review start or fix export whose worktree check found the
// work branch gone routes to 工作分支不在了, about the action's unit.
func TestRouteUnitWorkResults(t *testing.T) {
	for _, c := range unitWorkCases() {
		t.Run(c.name, func(t *testing.T) {
			if err := c.in.Validate(); err != nil {
				t.Fatalf("input: %v", err)
			}
			got, err := core.RouteInput(c.in, routingProject())
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("RouteInput = %+v, %v\nwant %+v", got, err, c.want)
			}
		})
	}
}

// TestRouteInputs checks that each input of a control, a train event, a
// ledger change, an external change, a situation, a delivery, a timer, a run,
// a question, an action or an assistant session routes to the rows
// design-flow's tables give it, about the objects the resolver finds, in
// order; that an input with no row for its object goes to the inputs outside
// the tables by its name in "输入的清单"; that a ledger registration
// triggers its item and reaches the reports and faults an ending or
// reopening concerns; that the items of one result route in the order of
// "输入的清单", each route once; and that a stopped run carrying a valid
// result routes as that result and then to its stopped row, and without one
// to its stopped row alone.
func TestRouteInputs(t *testing.T) {
	for _, c := range slices.Concat(controlCases(), eventCases(), laterCases(), resultCases(), actionCases()) {
		t.Run(c.name, func(t *testing.T) {
			if err := c.in.Validate(); err != nil {
				t.Fatalf("input: %v", err)
			}
			got, err := core.RouteInput(c.in, routingProject())
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("RouteInput = %+v, %v\nwant %+v", got, err, c.want)
			}
		})
	}
}

// everyActionResult returns a result of each action kind with each outcome.
func everyActionResult() []core.Input {
	var out []core.Input
	for _, k := range core.ActionKind("").Values() {
		for _, st := range core.ActionStatus("").Values() {
			o := objectOf(k.Props().Object, "object-1")
			if o.Kind == core.ObjectProject {
				o.ID = ""
			}
			p := core.ActionResultInput{Action: core.ActionRef{Kind: k, Key: "key:1", Object: o}, Outcome: core.ActionOutcome{Status: st}, Try: 1}
			out = append(out, routed(core.InputActionResult, p))
		}
	}
	return out
}

// TestRouteEveryActionResult checks that every outcome of every action kind
// routes to one row, or to one name outside the tables.
func TestRouteEveryActionResult(t *testing.T) {
	for _, in := range everyActionResult() {
		got, err := core.RouteInput(in, routingProject())
		if err != nil || len(got) != 1 {
			p := in.Payload.(core.ActionResultInput)
			t.Errorf("%s %s: RouteInput = %+v, %v", p.Action.Kind, p.Outcome.Status, got, err)
		}
	}
}

// resultCase is the case of the result of an action of kind k about o with
// outcome out, on the project line, routed to want.
func resultCase(k core.ActionKind, o core.ObjectRef, out core.ActionOutcome, want core.Route) routeCase {
	p := core.ActionResultInput{Action: core.ActionRef{Kind: k, Key: ids.IdempotencyKey(string(k) + ":1"), Object: o}, Outcome: out, Try: 1}
	name := fmt.Sprintf("%s %s %s", k, out.Status, out.Cause)
	return routeCase{name, routed(core.InputActionResult, p), []core.Route{want}}
}

func checkRoutes(t *testing.T, cases []routeCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := c.in.Validate(); err != nil {
				t.Fatalf("input: %v", err)
			}
			got, err := core.RouteInput(c.in, routingProject())
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("RouteInput = %+v, %v\nwant %+v", got, err, c.want)
			}
		})
	}
}

// TestRouteCheckCredentialsResult checks that every outcome of reading the
// credential directory again goes to the input outside the tables named
// after it, about the project.
func TestRouteCheckCredentialsResult(t *testing.T) {
	const name = "用户答复凭证已经放好之后再读一次凭证目录"
	project := objectOf(core.ObjectProject, "")
	var cases []routeCase
	for _, st := range []core.ActionStatus{core.StatusDone, core.StatusFailed, core.StatusRetryLimit} {
		cases = append(cases, resultCase(core.ActionCheckCredentials, project, core.ActionOutcome{Status: st}, otherRoute(name, project)))
	}
	checkRoutes(t, cases)
}

// TestRouteSandboxBackendResults checks that an action of any kind that did
// not execute because the sandbox backend was unreachable, or whose start is
// unknown for that cause, goes to the one input outside the tables for it,
// about the action's object, and that a start unknown for no such cause
// keeps the action's own row or name.
func TestRouteSandboxBackendResults(t *testing.T) {
	const (
		backend = "因沙箱后端连不上而没有执行的动作"
		start   = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	)
	unit, project := objectOf(core.ObjectUnit, string(rUnit)), objectOf(core.ObjectProject, "")
	unreachable := core.ActionOutcome{Status: core.StatusSandboxBackendUnreachable, Cause: "sandbox-backend"}
	unknown := core.ActionOutcome{Status: core.StatusStartUnknown, Cause: "sandbox-backend"}
	checkRoutes(t, []routeCase{
		resultCase(core.ActionStartEngineer, unit, unreachable, otherRoute(backend, unit)),
		resultCase(core.ActionPrepareWorktree, unit, unreachable, otherRoute(backend, unit)),
		resultCase(core.ActionCreateProjectSandbox, project, unreachable, otherRoute(backend, project)),
		resultCase(core.ActionStartEngineer, unit, unknown, otherRoute(backend, unit)),
		resultCase(core.ActionCheckSubmission, unit, unknown, otherRoute(backend, unit)),
		resultCase(core.ActionStartEngineer, unit, core.ActionOutcome{Status: core.StatusStartUnknown}, otherRoute(start, unit)),
		resultCase(core.ActionCheckSubmission, unit, core.ActionOutcome{Status: core.StatusStartUnknown}, unitRoute("送审核对的结果", rUnit)),
	})
}

// TestRouteServiceLineEndSession checks that every outcome of ending a
// session on the service line, which ends only assistant sessions, goes to
// the discard of an assistant conversation, about the session, and that
// ending a session of a project keeps the name of session starts and ends.
func TestRouteServiceLineEndSession(t *testing.T) {
	const start = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	assistant, engineer := objectOf(core.ObjectSession, string(rAssist)), objectOf(core.ObjectSession, string(rEngineer))
	var cases []routeCase
	for _, st := range []core.ActionStatus{core.StatusDone, core.StatusFailed, core.StatusRetryLimit} {
		c := resultCase(core.ActionEndSession, assistant, core.ActionOutcome{Status: st}, otherRoute("丢弃助理对话", assistant))
		c.in = serviceLevel(c.in)
		cases = append(cases, c)
	}
	cases = append(cases, resultCase(core.ActionEndSession, engineer, core.ActionOutcome{Status: core.StatusDone}, otherRoute(start, engineer)))
	checkRoutes(t, cases)
}

// TestRouteProjectSandboxFailure checks that a failed action result whose
// cause is the project sandbox's marker routes to its own row and then to
// 专用沙箱不能用 about the project, and that another cause, another status and
// another project's marker route to the own row only.
func TestRouteProjectSandboxFailure(t *testing.T) {
	project := objectOf(core.ObjectProject, "")
	const (
		sandbox = "建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种"
		fetch   = "更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元"
		marker  = "project-sandbox:" + string(testProject)
	)
	unit := objectOf(core.ObjectUnit, string(rUnit))
	result := func(k core.ActionKind, o core.ObjectRef, st core.ActionStatus, cause string) core.Input {
		p := core.ActionResultInput{
			Action:  core.ActionRef{Kind: k, Key: ids.IdempotencyKey(string(k) + ":1"), Object: o},
			Outcome: core.ActionOutcome{Status: st, Cause: cause}, Try: 1,
		}
		return routed(core.InputActionResult, p)
	}
	unusable := otherRoute("专用沙箱不能用", project)
	for _, c := range []struct {
		name string
		in   core.Input
		want []core.Route
	}{
		{
			"step action failed", result(core.ActionPrepareWorktree, unit, core.StatusFailed, marker),
			[]core.Route{unitRoute("worktree 备好", rUnit), unusable},
		},
		{
			"fetch failed", result(core.ActionFetchTargetBranch, project, core.StatusFailed, marker),
			[]core.Route{otherRoute(fetch, project), unusable},
		},
		{
			"sandbox action failed", result(core.ActionResumeProjectSandbox, project, core.StatusFailed, marker),
			[]core.Route{otherRoute(sandbox, project), unusable},
		},
		{
			"another cause", result(core.ActionPrepareWorktree, unit, core.StatusFailed, "sandbox-capacity"),
			[]core.Route{unitRoute("worktree 备好", rUnit)},
		},
		{
			"another project", result(core.ActionPrepareWorktree, unit, core.StatusFailed, "project-sandbox:other"),
			[]core.Route{unitRoute("worktree 备好", rUnit)},
		},
		{
			"retry limit", result(core.ActionResumeProjectSandbox, project, core.StatusRetryLimit, marker),
			[]core.Route{otherRoute(sandbox, project)},
		},
		{
			"done", result(core.ActionPrepareWorktree, unit, core.StatusDone, marker),
			[]core.Route{unitRoute("worktree 备好", rUnit)},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := core.RouteInput(c.in, routingProject())
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("RouteInput = %+v, %v\nwant %+v", got, err, c.want)
			}
		})
	}
}

// TestRouteInputErrors checks that an invalid input and a failing read are
// returned as errors.
func TestRouteInputErrors(t *testing.T) {
	bad := controlIn(flow.HaltUnit{Unit: rUnit})
	bad.Identity = "other"
	if _, err := core.RouteInput(bad, routingProject()); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("invalid input: %v, want ErrInvalid", err)
	}
	failing := routingProject()
	failing.fail = errors.New("read failed")
	if _, err := core.RouteInput(controlIn(flow.HoldItem{Item: rUnit}), failing); !errors.Is(err, failing.fail) {
		t.Errorf("failing read: %v, want its error", err)
	}
	unknown := controlIn(flow.HoldItem{Item: ids.ItemID(uid(199))})
	if _, err := core.RouteInput(unknown, routingProject()); !errors.Is(err, core.ErrUnknownItem) {
		t.Errorf("unknown item: %v, want ErrUnknownItem", err)
	}
}
