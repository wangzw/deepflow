package core_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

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

// TestRouteInputs checks that each input of a control, a train event, a
// ledger change, an external change, a situation, a delivery or a timer
// routes to the rows design-flow's tables give it, about the objects the
// resolver finds, in order; that an input with no row for its object goes to
// the inputs outside the tables by its name in "输入的清单"; and that a
// ledger registration triggers its item and reaches the reports and faults
// an ending or reopening concerns.
func TestRouteInputs(t *testing.T) {
	for _, c := range slices.Concat(controlCases(), eventCases(), laterCases()) {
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
