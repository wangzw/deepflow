package core

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Resolver answers the reads RouteInput needs besides the input: the lookups
// from what an input names to the objects whose rows handle it. It reads the
// project of the input being routed. Looking up something that does not
// exist is an error unless the method's doc says otherwise.
type Resolver interface {
	// Items returns what the ledger holds of the items it knows among items.
	Items(items []ids.ItemID) ([]port.ItemInfo, error)
	// Origin returns where task came from.
	Origin(task ids.ItemID) (port.Origin, error)
	// OriginTasks returns the tasks of o, ended ones included.
	OriginTasks(o port.Origin) ([]ids.ItemID, error)
	// Pending returns the pending item id with its subject.
	Pending(id ids.PendingID) (port.PendingValue, error)
	// Session returns the kind and the owner of session.
	Session(session ids.SessionID) (port.SessionKind, port.Owner, error)
	// Run returns the session of run with its kind and owner.
	Run(run ids.RunID) (ids.SessionID, port.SessionKind, port.Owner, error)
	// Action returns the object of the action recorded under key.
	Action(key ids.IdempotencyKey) (ObjectRef, error)
	// Issue returns the item of an issue the service opened, false for any
	// other issue.
	Issue(issue port.IssueRef) (ids.ItemID, bool, error)
	// ReportTask returns the task a report the project sent came from.
	ReportTask(report ids.ReportID) (ids.ItemID, error)
	// Collating reports whether unit is in a batch whose collation a
	// dispatcher session is working on.
	Collating(unit ids.ItemID) (bool, error)
	// Objects returns the units and tasks an input about the whole project
	// reaches: the open ones and the ended ones whose close-out is
	// unfinished, for a task those whose TaskView.Recorded holds.
	Objects() (units, tasks []ids.ItemID, err error)
	// Reports returns every report the project received.
	Reports() ([]ReportRef, error)
	// Faults returns the current faults of the project's target branches.
	Faults() ([]FaultRef, error)
	// Matter returns the units of the entry of task's architect queue that
	// run was given, none when it was given none.
	Matter(task ids.ItemID, run ids.RunID) ([]ids.ItemID, error)
	// TrainReport returns the unit of the merge train report numbered no.
	TrainReport(no int64) (ids.ItemID, error)
	// Investigation returns the target branch whose fault the dispatcher
	// session is looking into.
	Investigation(session ids.SessionID) (string, error)
}

// ReportRef is a report the project received as routing reads it.
type ReportRef struct {
	ID       ids.ReportID
	Progress flow.ReportProgress
	// Item is the item of the project that a conclusion 本项目已有条目在做
	// points to, empty for any other conclusion.
	Item ids.ItemID
}

// FaultRef is the current fault of a target branch as routing reads it: the
// task whose architect was given the repair and the repair units.
type FaultRef struct {
	Branch      string
	Task        ids.ItemID
	RepairUnits []ids.ItemID
}

// RouteInput returns the routes of in in the order registration applies
// them (design-flow "输入的清单", first paragraph): for each table with a row
// for the input, a route per object the row is about, found through r. An
// input with no row in the table of its object goes to TableOther by its
// name in "输入的清单", about that object; so does the part of a control
// about the project, before the rows it fans out to. A ledger registration,
// which the text after that table names as only making the engine decide
// again, gives a TableTrigger route about its item, a work item standing for
// its unit, and the rows of reports and faults that the end of a unit or
// task or the reopening of a task concerns. A route equal to an earlier one
// is left out. It returns ErrInvalid for an input that fails Input.Validate,
// whose kind it does not route, or whose route fails Route.Validate, and the
// errors of r.
func RouteInput(in Input, r Resolver) ([]Route, error) {
	if err := in.Validate(); err != nil {
		return nil, err
	}
	rt := router{r}
	var routes []Route
	var err error
	switch p := in.Payload.(type) {
	case ControlInput:
		routes, err = rt.control(p.Request.Control)
	case TrainInput:
		routes, err = trainRoutes(p.Event)
	case LedgerInput:
		routes, err = rt.ledger(p.Change)
	case ExternalInput:
		routes, err = rt.external(p.Change)
	case SituationInput:
		routes, err = rt.situation(in.Kind, p.Session)
	case DeliveryInput:
		routes, err = rt.delivery(in.Kind, p.Report)
	case TimerInput:
		routes = []Route{timerRoute(in.Kind, p.Object)}
	case RunInput:
		routes, err = rt.outcome(p)
	case QuestionInput:
		routes, err = rt.question(in.Kind, p.Question, in.Project)
	case ActionResultInput:
		routes = actionRoutes(in.Project, p)
	case AssistantInput:
		routes = []Route{otherRoute("它的运行已经结束", ref(ObjectSession, string(p.Session)))}
	default:
		return nil, invalid("input %s has no route", in.Kind)
	}
	if err != nil {
		return nil, err
	}
	var out []Route
	for _, route := range routes {
		if err := route.Validate(); err != nil {
			return nil, invalid("route of input %s: %v", in.Kind, err)
		}
		if !slices.Contains(out, route) {
			out = append(out, route)
		}
	}
	return out, nil
}

// The rows, and the names in "输入的清单", that several inputs share.
const (
	rowAnswerUnit TableInput = "engineer 的待定事项和用户的答复"
	rowAnswer     TableInput = "用户答复待定事项"
	rowStop       TableInput = "重试、丢弃会话、中断和终止运行"
	rowSilent     TableInput = "运行没有输出或不肯停下"
	rowEnded      TableInput = "一个任务或单元结束"

	nameSituationOver TableInput = "这两种情形已经过去"
	nameAssistant     TableInput = "`intake` 提出的，连续没有交回合法结果到上限，以及这种情形已经过去"
)

var (
	projectRef = ObjectRef{Kind: ObjectProject}

	// controlNames are the controls' names in "输入的清单".
	controlNames = map[flow.ControlKind]TableInput{
		flow.ControlRegisterProject: "登记项目", flow.ControlSubmitRequirement: "提交需求",
		flow.ControlAnswerPending: "答复待定事项", flow.ControlGiveGrant: "授予授权", flow.ControlRevokeGrant: "收回授权",
		flow.ControlAddInstruction: "增加和删除项目的指示", flow.ControlDeleteInstruction: "增加和删除项目的指示",
		flow.ControlTellSession: "向会话发话", flow.ControlReleaseHold: "解除条目", flow.ControlPauseProject: "暂停项目",
		flow.ControlResumeProject: "恢复项目", flow.ControlRetry: "重试", flow.ControlDiscardSession: "丢弃会话",
		flow.ControlInterruptRun: "中断运行", flow.ControlTerminateRun: "终止运行",
		flow.ControlDiscardConversation: "丢弃助理对话", flow.ControlSetPolicy: "设定策略参数",
		flow.ControlCorrectLedger: "更正账上的内容", flow.ControlDeleteEvent: "删除账上的事件",
	}
	tellRows = map[Table]TableInput{
		TableUnits: "用户的话和对它的答复", TableTasks: "用户对 architect 说的话",
		TableReports: "用户的话和对它的答复", TableDispatcher: "用户的话",
	}
	stopRows      = map[Table]TableInput{TableUnits: rowStop}
	situationRows = map[Table]TableInput{TableUnits: rowSilent, TableTasks: rowSilent, TableReports: rowSilent, TableDispatcher: rowSilent}
	// situationNames are the situations' names in "输入的清单", for a session
	// no table holds.
	situationNames = map[InputKind]TableInput{
		InputSituationNoOutput:               "运行长时间没有输出",
		InputSituationNotStopping:            "运行不肯停下，即要求停下之后过了时限还没有退出",
		InputSituationNoOutputPassed:         nameSituationOver,
		InputSituationNotStoppingPassed:      nameSituationOver,
		InputSituationAssistantInvalid:       nameAssistant,
		InputSituationAssistantInvalidPassed: nameAssistant,
	}
	trainRows = map[port.TrainEventKind]TableInput{
		port.TrainEventBoarded: "上车", port.TrainEventVoided: "作废", port.TrainEventLanded: "落地",
		port.TrainEventNeedsAuthor: "需要作者处理", port.TrainEventNeedsJudgement: "需要判断", port.TrainEventYielded: "已让出",
	}
	constraintRows = map[port.LedgerChangeKind]TableInput{
		port.LedgerChangeConstraintMet:      "依赖或等待变为满足",
		port.LedgerChangeConstraintUnmet:    "依赖或等待不再满足",
		port.LedgerChangeConstraintNeverMet: "依赖或等待不会满足",
	}
	externalNames = map[port.ExternalChangeKind]TableInput{
		port.ExternalChangeKindBranchMoved:   "目标分支移动",
		port.ExternalChangeKindTokenInvalid:  "平台的令牌失效",
		port.ExternalChangeKindTokenRestored: "平台的令牌恢复",
	}
	timerNames = map[InputKind]TableInput{
		InputTimerDispatchRetry: "停止派发之后再试", InputTimerDeferredInputRetry: "暂缓的输入重试",
		InputTimerUnboardAgain: "再次要求下车", InputTimerSandboxIdle: "专用沙箱空闲",
		InputTimerFetchTargetBranch: "定时抓取目标分支", InputTimerActionRecordsExpired: "动作记录保留期满",
	}
	endedReports = []flow.ReportProgress{flow.ReportDeclined, flow.ReportCompleted, flow.ReportWithdrawn}
)

func one(r Route) ([]Route, error) { return []Route{r}, nil }

func ref(kind ObjectKind, id string) ObjectRef { return ObjectRef{Kind: kind, ID: id} }

func unitRoute(in TableInput, id ids.ItemID) Route {
	return Route{Table: TableUnits, Input: in, Object: ref(ObjectUnit, string(id))}
}

func taskRoute(in TableInput, id ids.ItemID) Route {
	return Route{Table: TableTasks, Input: in, Object: ref(ObjectTask, string(id))}
}

func reportRoute(in TableInput, id ids.ReportID) Route {
	return Route{Table: TableReports, Input: in, Object: ref(ObjectReport, string(id))}
}

func faultRoute(in TableInput, branch string) Route {
	return Route{Table: TableFaults, Input: in, Object: ref(ObjectTargetBranch, branch)}
}

func otherRoute(in TableInput, o ObjectRef) Route {
	return Route{Table: TableOther, Input: in, Object: o}
}

type router struct{ r Resolver }

func (rt router) control(c flow.Control) ([]Route, error) {
	name := controlNames[c.Kind()]
	switch c := c.(type) {
	case flow.RegisterProject, flow.SubmitRequirement, flow.GiveGrant, flow.RevokeGrant,
		flow.AddInstruction, flow.DeleteInstruction, flow.CorrectLedger, flow.DeleteEvent:
		return one(otherRoute(name, projectRef))
	case flow.WithdrawRequirement:
		return rt.withdraw(c.Requirement)
	case flow.AnswerPending:
		return rt.pending(c.Pending)
	case flow.TellSession:
		return rt.owned(c.Session, name, tellRows)
	case flow.HoldItem:
		return rt.item(c.Item, "搁置条目", "搁置条目")
	case flow.ReleaseHold:
		return rt.item(c.Item, "", name)
	case flow.PauseProject, flow.ResumeProject:
		return rt.project(name, "暂停和恢复项目", true)
	case flow.SetPolicy:
		return rt.project(name, "名额或策略参数变化", false)
	case flow.HaltUnit:
		return one(unitRoute("叫停单元", c.Unit))
	case flow.AlightUnit:
		return one(unitRoute("让单元下车", c.Unit))
	case flow.SetPriority:
		return one(unitRoute("改优先级", c.Unit))
	case flow.ChangeDependency:
		return one(unitRoute("修改单元", c.Unit))
	case flow.CancelUnit:
		return rt.cancel(c.Unit)
	case flow.ReopenTask:
		return one(taskRoute("重开任务", c.Task))
	case flow.Retry:
		return rt.retry(c.Target, name)
	case flow.DiscardSession:
		return rt.owned(c.Session, name, stopRows)
	case flow.InterruptRun:
		return rt.run(c.Run, name)
	case flow.TerminateRun:
		return rt.run(c.Run, name)
	case flow.DiscardConversation:
		return one(otherRoute(name, ref(ObjectSession, string(c.Session))))
	}
	return nil, invalid("control %s of type %T", c.Kind(), c)
}

// cancel routes the cancelling of unit to its row and, when the unit is in a
// batch under collation, to the dispatcher queue's row.
func (rt router) cancel(unit ids.ItemID) ([]Route, error) {
	routes := []Route{unitRoute("撤销单元", unit)}
	collating, err := rt.r.Collating(unit)
	if collating {
		routes = append(routes, Route{Table: TableDispatcher, Input: "对照期间批里的单元撤销、计划收回，或写明按原计划继续", Object: projectRef})
	}
	return routes, err
}

// info returns what the ledger holds of item, ErrUnknownItem when nothing.
func (rt router) info(item ids.ItemID) (port.ItemInfo, error) {
	infos, err := rt.r.Items([]ids.ItemID{item})
	if err != nil {
		return port.ItemInfo{}, err
	}
	if len(infos) == 0 {
		return port.ItemInfo{}, unknownItem("item %s", item)
	}
	return infos[0], nil
}

// itemRoute routes to the row unitRow of the unit in is or belongs to, or to
// the row taskRow of the task it is; a missing row sends the input to
// TableOther by the other row's text, which is then its name in
// "输入的清单".
func itemRoute(in port.ItemInfo, unitRow, taskRow TableInput) Route {
	r := unitRoute(unitRow, in.Unit)
	if in.Kind == port.ItemKindTask {
		r = taskRoute(taskRow, in.ID)
	}
	if r.Input == "" {
		r = otherRoute(unitRow+taskRow, r.Object)
	}
	return r
}

func (rt router) item(item ids.ItemID, unitRow, taskRow TableInput) ([]Route, error) {
	in, err := rt.info(item)
	if err != nil {
		return nil, err
	}
	return one(itemRoute(in, unitRow, taskRow))
}

// owner returns the table and object of a session of kind and owner o: the
// unit of an engineer or reviewer, the task of an architect, the report of a
// triage session, the dispatcher queue of the project, and for an assistant
// session the session in TableOther.
func owner(session ids.SessionID, kind port.SessionKind, o port.Owner) (Table, ObjectRef) {
	switch kind {
	case port.SessionKindEngineer, port.SessionKindReviewer:
		return TableUnits, ref(ObjectUnit, string(o.Item))
	case port.SessionKindArchitect:
		return TableTasks, ref(ObjectTask, string(o.Item))
	case port.SessionKindTriager:
		return TableReports, ref(ObjectReport, string(o.Report))
	case port.SessionKindDispatcher:
		return TableDispatcher, projectRef
	}
	return TableOther, ref(ObjectSession, string(session))
}

// ownedRoute routes an input about session, of kind and owner, to the row
// rows give the table of the session's owner. Without such a row it goes to
// TableOther by name about the owner.
func ownedRoute(session ids.SessionID, kind port.SessionKind, o port.Owner, name TableInput, rows map[Table]TableInput) Route {
	t, obj := owner(session, kind, o)
	if row, ok := rows[t]; ok {
		return Route{Table: t, Input: row, Object: obj}
	}
	return otherRoute(name, obj)
}

func (rt router) owned(session ids.SessionID, name TableInput, rows map[Table]TableInput) ([]Route, error) {
	kind, o, err := rt.r.Session(session)
	if err != nil {
		return nil, err
	}
	return one(ownedRoute(session, kind, o, name, rows))
}

func (rt router) run(run ids.RunID, name TableInput) ([]Route, error) {
	session, kind, o, err := rt.r.Run(run)
	if err != nil {
		return nil, err
	}
	return one(ownedRoute(session, kind, o, name, stopRows))
}

func (rt router) retry(t flow.RetryTarget, name TableInput) ([]Route, error) {
	switch {
	case t.Action != "":
		o, err := rt.r.Action(t.Action)
		if err != nil {
			return nil, err
		}
		if o.Kind == ObjectUnit {
			return one(Route{Table: TableUnits, Input: rowStop, Object: o})
		}
		return one(otherRoute(name, o))
	case t.Session != "":
		return rt.owned(t.Session, name, stopRows)
	}
	return one(otherRoute(name, projectRef))
}

// withdraw routes the withdrawal of a requirement to its tasks and to the
// faults whose repair is in one of them.
func (rt router) withdraw(req ids.RequirementID) ([]Route, error) {
	tasks, err := rt.r.OriginTasks(port.Origin{Requirement: req})
	if err != nil {
		return nil, err
	}
	faults, err := rt.r.Faults()
	if err != nil {
		return nil, err
	}
	var routes []Route
	for _, t := range tasks {
		routes = append(routes, taskRoute("撤回需求，只对出自这个需求的任务", t))
	}
	for _, f := range faults {
		if f.Task != "" && slices.Contains(tasks, f.Task) {
			routes = append(routes, faultRoute("修复所在任务的需求撤回", f.Branch))
		}
	}
	return routes, nil
}

// pending routes an answer to the row of the architect or engineer who
// raised the pending item, otherwise to the row of what it is about.
func (rt router) pending(id ids.PendingID) ([]Route, error) {
	p, err := rt.r.Pending(id)
	if err != nil {
		return nil, err
	}
	if p.Raiser != "" {
		_, kind, o, err := rt.r.Run(p.Raiser)
		if err != nil {
			return nil, err
		}
		switch kind {
		case port.SessionKindArchitect:
			return one(taskRoute(rowAnswer, o.Item))
		case port.SessionKindEngineer:
			return one(unitRoute(rowAnswerUnit, o.Item))
		}
	}
	switch s := p.Subject; {
	case s.Item != "":
		return rt.item(s.Item, rowAnswerUnit, rowAnswer)
	case s.Report != "":
		return one(reportRoute(rowAnswer, s.Report))
	case s.TargetBranch != "":
		return one(faultRoute(rowAnswer, s.TargetBranch))
	}
	return one(otherRoute(controlNames[flow.ControlAnswerPending], projectRef))
}

// project routes a control about the project to TableOther by name, then to
// the row unitRow of the units Objects gives, and with all also to its tasks
// and to the reports not declined, completed or withdrawn.
func (rt router) project(name, row TableInput, all bool) ([]Route, error) {
	units, tasks, err := rt.r.Objects()
	if err != nil {
		return nil, err
	}
	routes := []Route{otherRoute(name, projectRef)}
	for _, u := range units {
		routes = append(routes, unitRoute(row, u))
	}
	if !all {
		return routes, nil
	}
	for _, t := range tasks {
		routes = append(routes, taskRoute(row, t))
	}
	reports, err := rt.r.Reports()
	if err != nil {
		return nil, err
	}
	for _, rep := range reports {
		if !slices.Contains(endedReports, rep.Progress) {
			routes = append(routes, reportRoute(row, rep.ID))
		}
	}
	return routes, nil
}

func trainRoutes(e port.TrainEvent) ([]Route, error) {
	if row, ok := trainRows[e.Kind]; ok {
		if e.Entry == nil {
			return nil, invalid("train event %s without an entry", e.Kind)
		}
		return one(unitRoute(row, e.Entry.Unit))
	}
	switch p := e.Payload.(type) {
	case port.TargetBrokenPayload:
		return one(faultRoute("目标分支故障", p.Target))
	case port.TargetRecoveredPayload:
		return one(faultRoute("目标分支恢复", p.Target))
	case port.LandedContentGonePayload:
		return one(otherRoute("已落地的内容不在了", projectRef))
	}
	return one(otherRoute("专用沙箱不能用", projectRef))
}

func (rt router) ledger(c port.LedgerChange) ([]Route, error) {
	switch c.Kind {
	case port.LedgerChangeConstraintMet, port.LedgerChangeConstraintUnmet, port.LedgerChangeConstraintNeverMet:
		d := c.Detail.Constraint
		waiting := c.Item
		if d != nil {
			waiting = d.Waiting
		}
		in, err := rt.info(waiting)
		if err != nil {
			return nil, err
		}
		routes := []Route{itemRoute(in, constraintRows[c.Kind], "")}
		if c.Kind == port.LedgerChangeConstraintMet && d != nil && d.Blocks == port.BlocksPlan {
			routes = append(routes, taskRoute("名下单元限制写计划的依赖满足", in.Task))
		}
		return routes, nil
	case port.LedgerChangeHoldItemEnded:
		return rt.item(c.Item, "定义冲突的对方结束", "")
	case port.LedgerChangeHoldReleased:
		return rt.item(c.Item, "一条搁置解除", "")
	case port.LedgerChangeUnitsEnded:
		return one(taskRoute("名下一个单元结束", c.Item))
	}
	if c.Item == "" {
		return nil, nil
	}
	in, err := rt.info(c.Item)
	if err != nil {
		return nil, err
	}
	trigger := Route{Table: TableTrigger, Object: ref(ObjectUnit, string(in.Unit))}
	if in.Kind == port.ItemKindTask {
		trigger.Object = ref(ObjectTask, string(in.ID))
	}
	routes := []Route{trigger}
	e := c.Detail.EventKind
	if c.Kind != port.LedgerChangeEvent || in.Kind == port.ItemKindWorkItem ||
		!slices.Contains([]port.EventKind{port.EventLanded, port.EventCompleted, port.EventCancelled, port.EventReopened}, e) ||
		(e == port.EventReopened && in.Kind != port.ItemKindTask) {
		return routes, nil
	}
	related, err := rt.related(in, e == port.EventReopened)
	return append(routes, related...), err
}

// related returns the rows of reports and faults about in ending or, with
// reopened, a task reopening: the report a task came from; the reports whose
// conclusion points to the item; the faults whose repair units have all
// ended with this unit.
func (rt router) related(in port.ItemInfo, reopened bool) ([]Route, error) {
	var routes []Route
	if in.Kind == port.ItemKindTask {
		o, err := rt.r.Origin(in.ID)
		if err != nil {
			return nil, err
		}
		if o.Report != "" && reopened {
			return one(reportRoute("出自它的任务重开", o.Report))
		}
		if o.Report != "" {
			routes = append(routes, reportRoute(rowEnded, o.Report))
		}
	}
	reports, err := rt.r.Reports()
	if err != nil {
		return nil, err
	}
	for _, rep := range reports {
		if rep.Item == in.ID {
			routes = append(routes, reportRoute(rowEnded, rep.ID))
		}
	}
	if in.Kind != port.ItemKindUnit {
		return routes, nil
	}
	faults, err := rt.r.Faults()
	if err != nil {
		return nil, err
	}
	for _, f := range faults {
		if !slices.Contains(f.RepairUnits, in.ID) {
			continue
		}
		units, err := rt.r.Items(f.RepairUnits)
		if err != nil {
			return nil, err
		}
		if len(units) == len(f.RepairUnits) && !slices.ContainsFunc(units, func(u port.ItemInfo) bool { return !u.Status.Ended() }) {
			routes = append(routes, faultRoute("修复单元全部结束", f.Branch))
		}
	}
	return routes, nil
}

func (rt router) external(c port.ExternalChange) ([]Route, error) {
	if name, ok := externalNames[c.Kind]; ok {
		return one(otherRoute(name, projectRef))
	}
	item, ok, err := rt.r.Issue(c.Issue)
	if err != nil || !ok {
		return nil, err
	}
	return rt.item(item, "issue 关闭、重开和新评论", "任务的 issue 关闭、重开和新评论")
}

func (rt router) situation(k InputKind, session ids.SessionID) ([]Route, error) {
	if k == InputSituationAssistantInvalid || k == InputSituationAssistantInvalidPassed {
		return one(otherRoute(situationNames[k], ref(ObjectSession, string(session))))
	}
	return rt.owned(session, situationNames[k], situationRows)
}

// delivery routes a report to itself, a withdrawal to the report and the
// tasks that came from it, and a conclusion or completion note to the task
// that sent the report.
func (rt router) delivery(k InputKind, report ids.ReportID) ([]Route, error) {
	switch k {
	case InputDeliveryReport:
		return one(reportRoute("报告到达", report))
	case InputDeliveryWithdrawal:
		tasks, err := rt.r.OriginTasks(port.Origin{Report: report})
		if err != nil {
			return nil, err
		}
		routes := []Route{reportRoute("发起方已撤回的通知", report)}
		for _, t := range tasks {
			routes = append(routes, taskRoute("发起方已撤回的通知，只对出自这份报告的任务", t))
		}
		return routes, nil
	}
	task, err := rt.r.ReportTask(report)
	if err != nil {
		return nil, err
	}
	return one(taskRoute("受理的结论、完成的说明到达", task))
}

func timerRoute(k InputKind, o ObjectRef) Route {
	if k == InputTimerRevisit {
		return Route{Table: TableUnits, Input: "到点恢复", Object: o}
	}
	return otherRoute(timerNames[k], o)
}
