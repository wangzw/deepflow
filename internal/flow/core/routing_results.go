package core

import (
	"encoding/json"
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The rows and names in "输入的清单" of results that several inputs share.
const (
	rowNotStarted TableInput = "凭证取不到而没有启动"
	rowSubmit     TableInput = "可以送审或报告"
	rowRework     TableInput = "对照新计划的结论"
	rowTrainFix   TableInput = "机械修正或实质问题"
	rowReview     TableInput = "评审的结论"
	rowRereview   TableInput = "重审的结论"
	rowFixCheck   TableInput = "机械修正核对的结论"
	rowDecline    TableInput = "不受理、信息不够"
	rowHanded     TableInput = "交来和更新单元的结果"
	rowUnboarded  TableInput = "下车的结果"
	rowTrainHold  TableInput = "搁置和解除的结果"
	rowAsked      TableInput = "engineer 或别的 architect 的提问"

	nameMatter  TableInput = "对交办的事的结论"
	nameInvalid TableInput = "没有合法的结果，包括没有交回、不合法、丢失和服务端错误"
	nameStart   TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	nameCheck   TableInput = "需求和受理结论的核对"
	nameIssue   TableInput = "任务 issue 的开、重新打开、关联和取消关联"
	nameClose   TableInput = "关 issue"
	namePause   TableInput = "暂停和恢复"
	nameSend    TableInput = "停下的消息，中断和终止，投递"
	nameFetch   TableInput = "更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元"
	nameSandbox TableInput = "建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种"
	nameBackend TableInput = "因沙箱后端连不上而没有执行的动作"
	nameReread  TableInput = "用户答复凭证已经放好之后再读一次凭证目录"

	// causeSandboxBackend is the marker of an unreachable sandbox backend in
	// the column 原因的标记 of design-flow "执行和结局".
	causeSandboxBackend = "sandbox-backend"
)

var (
	stoppedRows = map[Table]TableInput{
		TableUnits: "已经停下", TableTasks: "architect 已经停下", TableReports: "受理会话已经停下", TableDispatcher: "已经停下",
	}
	invalidRows = map[Table]TableInput{
		TableUnits: "没有合法的结果", TableTasks: "architect 没有合法的结果", TableReports: "受理会话没有合法的结果",
		TableDispatcher: "没有合法的结果",
	}
	answerRows = map[Table]TableInput{TableUnits: "对 engineer 提问的答复", TableTasks: "对 architect 提问的答复"}
	// resultRows are the rows of the conclusions of sessions other than an
	// architect, in the table of the session's owner.
	resultRows = map[kinds.Name]TableInput{
		kinds.KindEngineerSubmit: rowSubmit, kinds.KindEngineerReport: rowSubmit, kinds.KindEngineerNeedWorktree: "需要 worktree",
		kinds.KindEngineerRevisit: "到点再看", kinds.KindEngineerWait: "等答复", kinds.KindEngineerBlocked: "做不下去",
		kinds.KindEngineerNoRework: rowRework, kinds.KindEngineerRework: rowRework,
		kinds.KindEngineerMechanicalFix: rowTrainFix, kinds.KindEngineerSubstantive: rowTrainFix,
		kinds.KindReviewerApprove: rowReview, kinds.KindReviewerReturn: rowReview, kinds.KindReviewerRereviewPass: rowRereview,
		kinds.KindReviewerRereviewReturn: rowRereview, kinds.KindReviewerFixPass: rowFixCheck, kinds.KindReviewerFixFail: rowFixCheck,
		kinds.KindDispatcherPlanCheck: "对照计划的结论", kinds.KindDispatcherRootCause: "目标分支故障的起因",
		kinds.KindTriagerAccept: "受理", kinds.KindTriagerRecommend: "建议受理", kinds.KindTriagerExisting: "本项目已有条目在做",
		kinds.KindTriagerDecline: rowDecline, kinds.KindTriagerInsufficient: rowDecline,
	}
	faultRows = map[kinds.Outcome]TableInput{
		kinds.OutcomeFixUnits: "architect 登记了修复单元", kinds.OutcomeNoFix: "architect 交回不再修复",
		kinds.OutcomeNotCausedHere: "architect 认为不是本任务引起",
	}
	// actionRows are the rows of action results in the table of the action's
	// object.
	actionRows = map[ActionKind]TableInput{
		ActionPrepareWorktree: "worktree 备好", ActionOpenUnitIssue: "补开 issue 的结果", ActionCheckSubmission: "送审核对的结果",
		ActionExportAndCheckFix: "修正导出", ActionHandOver: rowHanded, ActionUpdateHandedUnit: rowHanded,
		ActionAnswerReport: "答复报告的结果", ActionUnboardForRework: rowUnboarded, ActionUnboardToWait: rowUnboarded,
		ActionUnboardForCancel: rowUnboarded, ActionHoldOnTrain: rowTrainHold, ActionReleaseOnTrain: rowTrainHold,
		ActionCheckTriageConclusion: "受理或建议受理核对的结果",
	}
	// branchCheckers are the kinds other than check-submission whose
	// execution starts with the worktree check of a started unit.
	branchCheckers = []ActionKind{ActionStartEngineer, ActionStartReview, ActionExportAndCheckFix}
	// actionNames are the names in "输入的清单" of the action results that
	// have no row.
	actionNames = map[ActionKind]TableInput{
		ActionCheckRequirement: nameCheck, ActionCheckTriageConclusion: nameCheck, ActionStartEngineer: nameStart,
		ActionStartReview: nameStart, ActionStartArchitect: nameStart, ActionStartDispatcher: nameStart,
		ActionStartTriage: nameStart, ActionEndSession: nameStart, ActionOpenTaskIssue: nameIssue,
		ActionReopenTaskIssue: nameIssue, ActionReopenUnitIssue: nameIssue, ActionLinkUnitIssue: nameIssue,
		ActionUnlinkUnitIssue: nameIssue, ActionCloseUnitIssue: nameClose, ActionCloseTaskIssue: nameClose,
		ActionComputeChangeSize: "算出改动规模", ActionCleanUpBranchAndWorktree: "清理分支和 worktree",
		ActionPauseProjectOnTrain: namePause, ActionResumeProjectOnTrain: namePause, ActionSetTrainParams: "设定列车参数",
		ActionSetObservation: "设定观察参数",
		ActionStopRun:        nameSend, ActionInterruptRun: nameSend, ActionTerminateRun: nameSend, ActionDeliverUserMessage: nameSend,
		ActionDeliverToProject: nameSend, ActionUpdateRemoteRefs: nameFetch, ActionFetchTargetBranch: nameFetch,
		ActionCreateProjectSandbox: nameSandbox, ActionResumeProjectSandbox: nameSandbox,
		ActionSuspendProjectSandbox: nameSandbox, ActionRebuildProjectSandbox: nameSandbox,
		ActionCheckCredentials: nameReread, ActionAnswerQuestion: "由引擎答复提问",
	}
)

// outcome routes how a run ended to the row of its session's owner; a start
// without credentials has a row only for an engineer. A stopped run carrying
// a valid result routes as that result and then to its stopped row.
func (rt router) outcome(p RunInput) ([]Route, error) {
	kind, o, err := rt.r.Session(p.Session)
	if err != nil {
		return nil, err
	}
	route := func(name TableInput, rows map[Table]TableInput) ([]Route, error) {
		return one(ownedRoute(p.Session, kind, o, name, rows))
	}
	switch out := p.Outcome; {
	case out.Kind == port.OutcomeValidResult:
		return rt.result(p, kind, o)
	case out.Kind == port.OutcomeStopped && p.Result != nil:
		routes, err := rt.result(p, kind, o)
		return append(routes, ownedRoute(p.Session, kind, o, "已经停下", stoppedRows)), err
	case out.Kind == port.OutcomeStopped:
		return route("已经停下", stoppedRows)
	case out.Kind == port.OutcomeLoginExpired, out.Kind == port.OutcomeRateLimited:
		return route("因登录过期、限流或额度用完而失败", nil)
	case out.Kind != port.OutcomeNotStarted:
		return route(nameInvalid, invalidRows)
	case out.NotStartedReason == port.NotStartedBackendUnreachable:
		return route(nameBackend, nil)
	case out.NotStartedReason != port.NotStartedCredentialsMissing:
		return route(nameStart, nil)
	case kind == port.SessionKindEngineer:
		return one(unitRoute(rowNotStarted, o.Item))
	}
	return route("服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理", nil)
}

// result routes the items of a valid result in the order of "输入的清单": an
// engineer's pending items; the replies, whose row also handles a user
// message the result left unanswered; the conclusion, with the fault a
// dispatcher looked into and the task of the unit it found the cause in. An
// architect's result that carries a verification but concludes another
// matter than the verification (design-agent "结论的标识") is no valid
// result: it goes to the row of architect 没有合法的结果.
func (rt router) result(p RunInput, kind port.SessionKind, o port.Owner) ([]Route, error) {
	var routes []Route
	if kind == port.SessionKindEngineer {
		var v struct{ Pending []json.RawMessage }
		if err := json.Unmarshal(p.Outcome.Result.Raw, &v); err != nil {
			return nil, invalid("result of run %s: %v", p.Run, err)
		}
		if len(v.Pending) > 0 {
			routes = append(routes, unitRoute("engineer 的待定事项和用户的答复", o.Item))
		}
	}
	reply := ownedRoute(p.Session, kind, o, "结果里另带的对提问的答复和对用户的话的答复", tellRows)
	if a, ok := p.Result.(*kinds.ArchitectResult); ok {
		if a.Verification != nil && a.Conclusion.Outcome != kinds.OutcomeVerify {
			return one(ownedRoute(p.Session, kind, o, nameInvalid, invalidRows))
		}
		return rt.architect(p.Run, o.Item, a, reply)
	}
	routes = append(routes, reply)
	if row, ok := resultRows[p.Result.ResultKind()]; ok {
		t, obj := owner(p.Session, kind, o)
		routes = append(routes, Route{Table: t, Input: row, Object: obj})
	}
	c, ok := p.Result.(*kinds.DispatcherRootCause)
	if !ok {
		return routes, nil
	}
	branch, err := rt.r.Investigation(p.Session)
	if err != nil {
		return nil, err
	}
	routes = append(routes, faultRoute("调度会话指出起因", branch))
	if c.Unit == "" {
		return routes, nil
	}
	in, err := rt.info(c.Unit)
	return append(routes, taskRoute("目标分支故障指向它的单元", in.Task)), err
}

// architect routes the items of the result of task's architect in the order
// of "输入的清单", reply standing for its replies. A cancelled work item
// changes its unit.
func (rt router) architect(run ids.RunID, task ids.ItemID, a *kinds.ArchitectResult, reply Route) ([]Route, error) {
	self := ref(ObjectTask, string(task))
	var routes []Route
	add := func(ok bool, r ...Route) {
		if ok {
			routes = append(routes, r...)
		}
	}
	item := func(id ids.ItemID, cancel bool) error {
		in, err := rt.info(id)
		row := TableInput("修改单元")
		if cancel && in.Kind == port.ItemKindUnit {
			row = "撤销单元"
		}
		add(err == nil, itemRoute(in, row, ""))
		return err
	}
	add(len(a.Decisions) > 0, otherRoute("新的决策", self))
	changed := len(a.AddUnits)+len(a.Modify)+len(a.Cancel)+len(a.Plans)+len(a.WithdrawPlans) > 0 || a.InterfaceList != nil
	add(changed, taskRoute("新增、修改或撤销单元，交回计划", task))
	for _, m := range a.Modify {
		if err := item(m.Item, false); err != nil {
			return nil, err
		}
	}
	for _, p := range a.Plans {
		add(p.Unit != "", unitRoute("交回新计划", p.Unit))
	}
	for _, u := range a.WithdrawPlans {
		add(true, unitRoute("收回计划", u))
	}
	add(len(a.AddTasks) > 0, taskRoute("登记任务", task))
	add(a.Task != nil, otherRoute("改本任务的范围和完成标准", self))
	add(len(a.Pending) > 0, taskRoute("待定事项", task))
	for _, h := range a.Halt {
		add(true, unitRoute("叫停单元", h.Unit))
	}
	for _, c := range a.Cancel {
		if err := item(c.Item, true); err != nil {
			return nil, err
		}
	}
	for _, u := range a.Unboard {
		add(true, unitRoute("让单元下车", u.Unit))
	}
	add(len(a.Cancel)+len(a.WithdrawPlans)+len(a.KeepPlans) > 0,
		Route{Table: TableDispatcher, Input: "对照期间批里的单元撤销、计划收回，或写明按原计划继续", Object: projectRef})
	add(len(a.Reports) > 0, taskRoute("architect 写出跨项目的报告", task))
	add(true, reply)
	if a.TrainAnswer != nil {
		u, err := rt.r.TrainReport(a.TrainAnswer.Report)
		if err != nil {
			return nil, err
		}
		add(true, unitRoute("对报告的答复", u))
	}
	concluded, err := rt.conclusion(run, task, a.Conclusion.Outcome)
	add(true, concluded...)
	if v := a.Verification; v != nil {
		add(v.Result == kinds.VerificationResultPassed, taskRoute("验收通过", task))
		add(v.Result != kinds.VerificationResultPassed, taskRoute("验收不通过", task))
	}
	add(a.NoMoreUnits, taskRoute("“没有后续”的声明", task))
	return routes, err
}

// conclusion routes the conclusion on the matter run was given: an outcome
// of repairing a fault to the faults task repairs, any other to the units of
// the matter; with neither, to TableOther by name about task.
func (rt router) conclusion(run ids.RunID, task ids.ItemID, o kinds.Outcome) ([]Route, error) {
	var routes []Route
	if row, ok := faultRows[o]; ok {
		faults, err := rt.r.Faults()
		if err != nil {
			return nil, err
		}
		for _, f := range faults {
			if f.Task == task {
				routes = append(routes, faultRoute(row, f.Branch))
			}
		}
	} else {
		units, err := rt.r.Matter(task, run)
		if err != nil {
			return nil, err
		}
		for _, u := range units {
			routes = append(routes, unitRoute(nameMatter, u))
		}
	}
	if len(routes) == 0 {
		routes = append(routes, otherRoute(nameMatter, ref(ObjectTask, string(task))))
	}
	return routes, nil
}

// question routes a question to the engineer who asked it and to the task
// asked; an answer to its asker, or, before its release to an architect of
// another project, to TableOther by name about the task that answered.
func (rt router) question(k InputKind, q port.QuestionRecord, project ids.ProjectID) ([]Route, error) {
	kind, o, err := rt.r.Session(q.Session)
	if err != nil {
		return nil, err
	}
	const name TableInput = "对提问的答复，包括别的项目的处理线放行的"
	switch {
	case k == InputQuestionAsked && kind == port.SessionKindEngineer:
		return []Route{unitRoute("engineer 的提问", o.Item), taskRoute(rowAsked, q.Target)}, nil
	case k == InputQuestionAsked:
		return one(taskRoute(rowAsked, q.Target))
	case k == InputQuestionAnswered && o.Project != project:
		return one(otherRoute(name, ref(ObjectTask, string(q.Target))))
	}
	return one(ownedRoute(q.Session, kind, o, name, answerRows))
}

// actionRoute routes an action's result on the line of project to its row in
// the table of the action's object. An action of any kind that did not
// execute because the sandbox backend was unreachable, or whose start is
// unknown for that cause, goes to TableOther by the name for it; the end of
// a session on the service line, which ends only assistant sessions, to the
// discard of an assistant conversation. At the retry limit only a unit has a
// row, and without credentials only an engineer's start; a done result of one
// of branchCheckers whose check found the work branch gone has the row
// 工作分支不在了; any other result goes to TableOther by the action's name.
func actionRoute(p ActionResultInput, project ids.ProjectID) Route {
	a, st := p.Action, p.Outcome.Status
	switch {
	case a.Kind == ActionEndSession && project == "":
		return otherRoute(controlNames[flow.ControlDiscardConversation], a.Object)
	case st == StatusSandboxBackendUnreachable, st == StatusStartUnknown && p.Outcome.Cause == causeSandboxBackend:
		return otherRoute(nameBackend, a.Object)
	}
	row, ok := actionRows[a.Kind]
	switch {
	case st == StatusRetryLimit:
		row, ok = "重试到上限", a.Object.Kind == ObjectUnit
	case st == StatusCredentialsMissing && a.Kind == ActionStartEngineer:
		row, ok = rowNotStarted, true
	case slices.Contains(branchCheckers, a.Kind) && WorkBranchGone(p.Outcome):
		row, ok = "工作分支不在了", true
	}
	if !ok {
		return otherRoute(actionNames[a.Kind], a.Object)
	}
	t := TableUnits
	if a.Object.Kind == ObjectReport {
		t = TableReports
	}
	return Route{Table: t, Input: row, Object: a.Object}
}

// actionRoutes routes an action's result to its own route and, for a failed
// result whose cause marks the project's dedicated sandbox as unusable, also
// to 专用沙箱不能用 about the project.
func actionRoutes(project ids.ProjectID, p ActionResultInput) []Route {
	routes := []Route{actionRoute(p, project)}
	if p.Outcome.Status == StatusFailed && p.Outcome.Cause == "project-sandbox:"+string(project) {
		routes = append(routes, otherRoute("专用沙箱不能用", projectRef))
	}
	return routes
}
