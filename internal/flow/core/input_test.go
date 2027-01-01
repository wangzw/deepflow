package core_test

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const designFlow = "../../../docs/design/modules/design-flow.md"

// reach is what one segment of the table of design-flow "输入的清单", or one
// fragment of the text after it, stands for.
type reach struct {
	inputs  []core.InputKind
	actions []core.ActionKind
	results []kinds.Name
}

func in(ks ...core.InputKind) reach   { return reach{inputs: ks} }
func act(ks ...core.ActionKind) reach { return reach{actions: ks} }
func res(ns ...kinds.Name) reach      { return reach{results: ns} }

const actionRow = "动作的结果，每一种都有成功和失败，失败的有重试和到上限"

var sessionResultRows = []string{"architect 的结果", "engineer 的结果", "评审的结果", "调度会话的结果", "受理会话的结果"}

var engineerConclusions = []kinds.Name{
	kinds.KindEngineerSubmit, kinds.KindEngineerReport, kinds.KindEngineerNeedWorktree,
	kinds.KindEngineerRevisit, kinds.KindEngineerWait, kinds.KindEngineerBlocked,
	kinds.KindEngineerNoRework, kinds.KindEngineerRework, kinds.KindEngineerMechanicalFix,
	kinds.KindEngineerSubstantive,
}

var ledgerRegistrations = []core.InputKind{
	core.InputLedgerEvent, core.InputLedgerEventCorrected, core.InputLedgerEventDeleted,
	core.InputLedgerEventSized, core.InputLedgerItemUpdated, core.InputLedgerSubmissionUpdated,
	core.InputLedgerWaitStarted, core.InputLedgerWaitCancelled, core.InputLedgerHoldPlaced,
	core.InputLedgerHoldUpdated, core.InputLedgerDecisionRecorded, core.InputLedgerDecisionCorrected,
	core.InputLedgerPendingRaised, core.InputLedgerPendingAnswered, core.InputLedgerPendingWithdrawn,
	core.InputLedgerPendingNoted,
}

var issueActions = []core.ActionKind{
	core.ActionOpenUnitIssue, core.ActionOpenTaskIssue, core.ActionReopenUnitIssue,
	core.ActionReopenTaskIssue, core.ActionCloseUnitIssue, core.ActionCloseTaskIssue,
	core.ActionLinkUnitIssue, core.ActionUnlinkUnitIssue,
}

// inputList maps each row of the table of design-flow "输入的清单", by its
// first cell, and each segment of its second cell to what it stands for.
var inputList = map[string]map[string]reach{
	"用户的控制": {
		"登记项目":       in(core.InputControlRegisterProject),
		"提交需求":       in(core.InputControlSubmitRequirement),
		"撤回需求":       in(core.InputControlWithdrawRequirement),
		"答复待定事项":     in(core.InputControlAnswerPending),
		"授予授权":       in(core.InputControlGiveGrant),
		"收回授权":       in(core.InputControlRevokeGrant),
		"增加和删除项目的指示": in(core.InputControlAddInstruction, core.InputControlDeleteInstruction),
		"向会话发话":      in(core.InputControlTellSession),
		"搁置条目":       in(core.InputControlHoldItem),
		"解除条目":       in(core.InputControlReleaseHold),
		"暂停项目":       in(core.InputControlPauseProject),
		"恢复项目":       in(core.InputControlResumeProject),
		"叫停单元":       in(core.InputControlHaltUnit),
		"让单元下车":      in(core.InputControlAlightUnit),
		"改优先级":       in(core.InputControlSetPriority),
		"改单元的依赖":     in(core.InputControlChangeDependency),
		"撤销单元":       in(core.InputControlCancelUnit),
		"重开任务":       in(core.InputControlReopenTask),
		"重试":         in(core.InputControlRetry),
		"丢弃会话":       in(core.InputControlDiscardSession),
		"中断运行":       in(core.InputControlInterruptRun),
		"终止运行":       in(core.InputControlTerminateRun),
		"丢弃助理对话":     in(core.InputControlDiscardConversation),
		"设定策略参数":     in(core.InputControlSetPolicy),
		"更正账上的内容":    in(core.InputControlCorrectLedger),
		"删除账上的事件":    in(core.InputControlDeleteEvent),
	},
	"architect 的结果": {
		"新的决策":         res(kinds.KindArchitectResult),
		"新增单元":         res(kinds.KindArchitectResult),
		"修改单元":         res(kinds.KindArchitectResult),
		"撤销单元":         res(kinds.KindArchitectResult),
		"交回新计划":        res(kinds.KindArchitectResult),
		"收回计划":         res(kinds.KindArchitectResult),
		"登记任务":         res(kinds.KindArchitectResult),
		"改本任务的范围和完成标准": res(kinds.KindArchitectResult),
		"叫停单元":         res(kinds.KindArchitectResult),
		"让单元下车":        res(kinds.KindArchitectResult),
		"待定事项":         res(kinds.KindArchitectResult),
		"跨项目的报告":       res(kinds.KindArchitectResult),
		"对报告的答复":       res(kinds.KindArchitectResult),
		"验收的结论":        res(kinds.KindArchitectResult),
		"“没有后续”的声明":    res(kinds.KindArchitectResult),
		"对交办的事的结论":     res(kinds.KindArchitectResult),
	},
	"engineer 的结果": {
		"可以送审":        res(kinds.KindEngineerSubmit),
		"没有提交的报告":     res(kinds.KindEngineerReport),
		"需要 worktree": res(kinds.KindEngineerNeedWorktree),
		"到点再看":        res(kinds.KindEngineerRevisit),
		"等答复":         res(kinds.KindEngineerWait),
		"待定事项":        res(engineerConclusions...),
		"做不下去":        res(kinds.KindEngineerBlocked),
		"不需要返工":       res(kinds.KindEngineerNoRework),
		"需要返工":        res(kinds.KindEngineerRework),
		"机械修正":        res(kinds.KindEngineerMechanicalFix),
		"实质问题":        res(kinds.KindEngineerSubstantive),
	},
	"评审的结果": {
		"批准":       res(kinds.KindReviewerApprove),
		"退回":       res(kinds.KindReviewerReturn),
		"重审通过":     res(kinds.KindReviewerRereviewPass),
		"重审退回":     res(kinds.KindReviewerRereviewReturn),
		"机械修正核对通过": res(kinds.KindReviewerFixPass),
		"机械修正核对不过。材料不够的，是写明缺什么的退回或不过": res(kinds.KindReviewerFixFail, kinds.KindReviewerReturn),
	},
	"调度会话的结果": {
		"对照计划的结论":   res(kinds.KindDispatcherPlanCheck),
		"目标分支故障的起因": res(kinds.KindDispatcherRootCause),
	},
	"受理会话的结果": {
		"受理":        res(kinds.KindTriagerAccept),
		"建议受理":      res(kinds.KindTriagerRecommend),
		"本项目已有条目在做": res(kinds.KindTriagerExisting),
		"不受理":       res(kinds.KindTriagerDecline),
		"信息不够":      res(kinds.KindTriagerInsufficient),
	},
	"任何一次运行": {
		"结果里另带的对提问的答复和对用户的话的答复": in(core.InputRunOutcome),
		"已经停下": in(core.InputRunOutcome),
		"没有合法的结果，包括没有交回、不合法、丢失和服务端错误":                         in(core.InputRunOutcome),
		"因登录过期、限流或额度用完而失败":                                    in(core.InputRunOutcome),
		"服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理":                      in(core.InputActionResult),
		"因沙箱后端连不上而没有启动，包括启动的结果未知之后才知道的结局，按因沙箱后端连不上而没有执行的动作处理": in(core.InputRunOutcome),
	},
	"提问和答复": {
		"engineer 的提问":          in(core.InputQuestionAsked),
		"architect 的提问，包括别的项目的": in(core.InputQuestionAsked),
		"对提问的答复，包括别的项目的处理线放行的":  in(core.InputQuestionAnswered, core.InputQuestionAnswerReleased),
	},
	actionRow: {
		"需求和受理结论的核对":                   act(core.ActionCheckRequirement, core.ActionCheckTriageConclusion),
		"备 worktree，要改代码的包括开单元的 issue": act(core.ActionPrepareWorktree),
		"补开单元的 issue":                  act(core.ActionOpenUnitIssue),
		"任务 issue 的开、重新打开、关联和取消关联": act(core.ActionOpenTaskIssue, core.ActionReopenTaskIssue,
			core.ActionLinkUnitIssue, core.ActionUnlinkUnitIssue),
		"关 issue": act(core.ActionCloseUnitIssue, core.ActionCloseTaskIssue),
		"送审的核对":   act(core.ActionCheckSubmission),
		"算出改动规模":  act(core.ActionComputeChangeSize),
		"工作分支在不在的核对，不在的单列为工作分支不在了": act(core.ActionCheckSubmission, core.ActionStartEngineer,
			core.ActionStartReview, core.ActionExportAndCheckFix),
		"修正的导出": act(core.ActionExportAndCheckFix),
		"启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知": act(
			core.ActionStartEngineer, core.ActionStartReview, core.ActionStartArchitect,
			core.ActionStartDispatcher, core.ActionStartTriage, core.ActionEndSession),
		"用户答复凭证已经放好之后再读一次凭证目录": act(core.ActionCheckCredentials),
		"因沙箱后端连不上而没有执行的动作":     act(backendKinds()...),
		"交来单元":    act(core.ActionHandOver),
		"更新单元":    act(core.ActionUpdateHandedUnit),
		"答复报告":    act(core.ActionAnswerReport),
		"下车":      act(core.ActionUnboardForRework, core.ActionUnboardToWait, core.ActionUnboardForCancel),
		"搁置和解除":   act(core.ActionHoldOnTrain, core.ActionReleaseOnTrain),
		"暂停和恢复":   act(core.ActionPauseProjectOnTrain, core.ActionResumeProjectOnTrain),
		"设定列车参数":  act(core.ActionSetTrainParams),
		"设定观察参数":  act(core.ActionSetObservation),
		"由引擎答复提问": act(core.ActionAnswerQuestion),
		"停下的消息，中断和终止，投递": act(core.ActionStopRun, core.ActionInterruptRun, core.ActionTerminateRun, core.ActionDeliverUserMessage, core.ActionDeliverToProject),
		"清理分支和 worktree": act(core.ActionCleanUpBranchAndWorktree),
		"更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元": act(core.ActionUpdateRemoteRefs, core.ActionFetchTargetBranch),
		"建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种": act(
			core.ActionCreateProjectSandbox, core.ActionResumeProjectSandbox,
			core.ActionSuspendProjectSandbox, core.ActionRebuildProjectSandbox),
	},
	"合并列车的事件": {
		"上车":        in(core.InputTrainBoarded),
		"作废":        in(core.InputTrainVoided),
		"落地":        in(core.InputTrainLanded),
		"需要作者处理":    in(core.InputTrainNeedsAuthor),
		"需要判断":      in(core.InputTrainNeedsJudgement),
		"已让出":       in(core.InputTrainYielded),
		"目标分支故障":    in(core.InputTrainTargetBroken),
		"目标分支恢复":    in(core.InputTrainTargetRecovered),
		"已落地的内容不在了": in(core.InputTrainLandedContentGone),
		"专用沙箱不能用":   in(core.InputTrainSandboxUnusable),
	},
	"账的变化": {
		"登记、更正和删除的事件": in(ledgerRegistrations...),
		"依赖或等待变为满足":   in(core.InputLedgerConstraintMet),
		"依赖或等待不再满足":   in(core.InputLedgerConstraintUnmet),
		"依赖或等待不会满足":   in(core.InputLedgerConstraintNeverMet),
		"定义冲突的对方结束":   in(core.InputLedgerHoldItemEnded),
		"任务的单元全部结束":   in(core.InputLedgerUnitsEnded),
		"一条搁置解除":      in(core.InputLedgerHoldReleased),
	},
	"外部变化": {
		"issue 上的新评论": in(core.InputExternalIssueCommented),
		"issue 关闭":    in(core.InputExternalIssueClosed),
		"issue 重开":    in(core.InputExternalIssueReopened),
		"目标分支移动":      in(core.InputExternalBranchMoved),
		"平台的令牌失效":     in(core.InputExternalTokenInvalid),
		"平台的令牌恢复":     in(core.InputExternalTokenRestored),
	},
	"`reconcile` 提出的情形": {
		"运行长时间没有输出":               in(core.InputSituationNoOutput),
		"运行不肯停下，即要求停下之后过了时限还没有退出": in(core.InputSituationNotStopping),
		"这两种情形已经过去":               in(core.InputSituationNoOutputPassed, core.InputSituationNotStoppingPassed),
	},
	"助理会话": {
		"它的运行已经结束": in(core.InputAssistantRunEnded),
		"`intake` 提出的，连续没有交回合法结果到上限，以及这种情形已经过去": in(
			core.InputSituationAssistantInvalid, core.InputSituationAssistantInvalidPassed),
	},
	"别的项目投递来的": {
		"跨项目的报告":    in(core.InputDeliveryReport),
		"受理的结论":     in(core.InputDeliveryConclusion),
		"完成的说明":     in(core.InputDeliveryCompletion),
		"发起方已撤回的通知": in(core.InputDeliveryWithdrawal),
	},
	"到点的时限": {
		"到点恢复":     in(core.InputTimerRevisit),
		"停止派发之后再试": in(core.InputTimerDispatchRetry),
		"暂缓的输入重试":  in(core.InputTimerDeferredInputRetry),
		"再次要求下车":   in(core.InputTimerUnboardAgain),
		"专用沙箱空闲":   in(core.InputTimerSandboxIdle),
		"定时抓取目标分支": in(core.InputTimerFetchTargetBranch),
		"动作记录保留期满": in(core.InputTimerActionRecordsExpired),
	},
}

// outsideTables lists the fragments of the text after the table that name
// whole input kinds outside the decision tables, and the actions whose
// results the text names that no segment of the table reaches.
var outsideTables = []struct {
	fragment string
	reach
}{
	{"暂缓的输入重试只让原来的输入再处理一次", in(core.InputTimerDeferredInputRetry)},
	{"动作记录保留期满只清理动作记录和控制的结果", in(core.InputTimerActionRecordsExpired)},
	{"目标分支移动不引起动作", in(core.InputExternalBranchMoved)},
	{"更正账上的内容只改不影响推导的文字", in(core.InputControlCorrectLedger)},
	{"账上由引擎自己登记的事件和由 `agent` 登记的工作项的开工、完成与决策只触发重新判断", in(ledgerRegistrations...)},
	{"登记项目见“登记项目”", in(core.InputControlRegisterProject)},
	{"授予和收回授权、增加和删除项目的指示只影响以后派发时交给会话的内容", in(
		core.InputControlGiveGrant, core.InputControlRevokeGrant,
		core.InputControlAddInstruction, core.InputControlDeleteInstruction)},
	{"平台的令牌失效和恢复", in(core.InputExternalTokenInvalid, core.InputExternalTokenRestored)},
	{"停止派发之后再试只派发一个等着的会话", in(core.InputTimerDispatchRetry)},
	{"专用沙箱空闲的，里面没有脚本步骤在运行就挂起", in(core.InputTimerSandboxIdle)},
	{"读到专用沙箱不能用时", in(core.InputTrainSandboxUnusable)},
	{"助理会话的各种输入由服务一级的处理线处理，丢弃助理对话的结束这个会话", in(
		core.InputAssistantRunEnded, core.InputSituationAssistantInvalid,
		core.InputSituationAssistantInvalidPassed, core.InputControlDiscardConversation)},
	{"已落地的内容不在了的，提出待定事项", in(core.InputTrainLandedContentGone)},
	{"删除账上的事件。", in(core.InputControlDeleteEvent)},
	{"issue 的动作因平台上已经没有这个 issue 而失败的，按 issue 关闭处理", act(issueActions...)},
}

// inputListSection returns the rows of the table under "### 输入的清单" as
// their first cell and the segments of their second, and the text between
// the table and the next heading.
func inputListSection(t *testing.T) (map[string][]string, string) {
	t.Helper()
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read the design: %v", err)
	}
	lines := strings.Split(string(data), "\n")
	i := slices.Index(lines, "### 输入的清单")
	if i < 0 {
		t.Fatal(`heading "### 输入的清单" not found`)
	}
	for i < len(lines) && !strings.HasPrefix(lines[i], "|") {
		i++
	}
	rows := make(map[string][]string)
	for n := 0; i < len(lines) && strings.HasPrefix(lines[i], "|"); i, n = i+1, n+1 {
		if n < 2 {
			continue
		}
		cells := strings.Split(strings.Trim(lines[i], "|"), "|")
		if len(cells) != 2 {
			t.Fatalf("row %q has %d cells", lines[i], len(cells))
		}
		rows[strings.TrimSpace(cells[0])] = strings.Split(strings.TrimSpace(cells[1]), "；")
	}
	var after []string
	for ; i < len(lines) && !strings.HasPrefix(lines[i], "#"); i++ {
		after = append(after, lines[i])
	}
	return rows, strings.Join(after, "\n")
}

// TestInputKindsExhaustive checks that every input of design-flow
// "输入的清单" maps to an input kind, an action kind or a result kind, and
// that every input kind and action kind is reached by the table or the text
// after it.
func TestInputKindsExhaustive(t *testing.T) {
	rows, after := inputListSection(t)
	reachedInputs := make(map[core.InputKind]bool)
	reachedActions := make(map[core.ActionKind]bool)
	add := func(r reach) {
		for _, k := range r.inputs {
			if !k.Valid() {
				t.Errorf("input kind %q is not valid", k)
			}
			reachedInputs[k] = true
		}
		for _, k := range r.actions {
			if !k.Valid() {
				t.Errorf("action kind %q is not valid", k)
			}
			reachedActions[k] = true
		}
		for _, n := range r.results {
			if _, ok := kinds.Lookup(n); !ok {
				t.Errorf("result kind %q is not registered", n)
			}
		}
	}

	for row, segments := range rows {
		mapped, ok := inputList[row]
		if !ok {
			t.Errorf("design row %q is not mapped", row)
			continue
		}
		for _, seg := range segments {
			r, ok := mapped[seg]
			switch {
			case !ok:
				t.Errorf("row %q: segment %q is not mapped", row, seg)
				continue
			case row == actionRow && len(r.actions) == 0:
				t.Errorf("row %q: segment %q maps to no action kind", row, seg)
			case slices.Contains(sessionResultRows, row) && len(r.results) == 0:
				t.Errorf("row %q: segment %q maps to no result kind", row, seg)
			case row != actionRow && !slices.Contains(sessionResultRows, row) && len(r.inputs) == 0:
				t.Errorf("row %q: segment %q maps to no input kind", row, seg)
			}
			add(r)
		}
		for seg := range mapped {
			if !slices.Contains(segments, seg) {
				t.Errorf("row %q: mapped segment %q is not in the design", row, seg)
			}
		}
	}
	for row := range inputList {
		if _, ok := rows[row]; !ok {
			t.Errorf("mapped row %q is not in the design", row)
		}
	}

	outside := make(map[core.InputKind]bool)
	for _, f := range outsideTables {
		if !strings.Contains(after, f.fragment) {
			t.Errorf("fragment %q is not in the text after the table", f.fragment)
		}
		add(f.reach)
		for _, k := range f.inputs {
			outside[k] = true
		}
	}

	for _, k := range core.InputKind("").Values() {
		if !reachedInputs[k] {
			t.Errorf("input kind %s is reached by no input of the design", k)
		}
		if k.EntersTables() == outside[k] {
			t.Errorf("%s: EntersTables %v, named outside the tables %v", k, k.EntersTables(), outside[k])
		}
	}
	for _, k := range core.ActionKind("").Values() {
		if !reachedActions[k] {
			t.Errorf("action kind %s is reached by no input of the design", k)
		}
	}
}

// TestInputKindSources checks that every input kind has one source named by
// its text, that the table covers the declared constants, and that the
// controls, train events, ledger changes and external changes map one to one
// to input kinds.
func TestInputKindSources(t *testing.T) {
	all := core.InputKind("").Values()
	declared := declaredConstants(t, "input.go", "InputKind")
	got := make([]string, len(all))
	for i, k := range all {
		got[i] = string(k)
	}
	if !slices.Equal(got, declared) {
		t.Fatalf("table kinds %v, declared constants %v", got, declared)
	}
	checkTexts(t, all, core.ParseInputKind)
	checkTexts(t, core.Source("").Values(), core.ParseSource)
	if core.InputKind("").Source() != "" || core.InputKind("").EntersTables() {
		t.Error("the zero kind has properties")
	}

	bySource := make(map[core.Source][]core.InputKind)
	for _, k := range all {
		s := k.Source()
		if !s.Valid() || !strings.HasPrefix(string(k), string(s)+"-") {
			t.Errorf("%s: source %q", k, s)
		}
		bySource[s] = append(bySource[s], k)
	}
	for _, s := range core.Source("").Values() {
		if len(bySource[s]) == 0 {
			t.Errorf("source %s has no input kind", s)
		}
	}

	oneToOne := func(s core.Source, texts []string, kindOf func(string) core.InputKind) {
		t.Helper()
		var mapped []core.InputKind
		for _, text := range texts {
			k := kindOf(text)
			if !k.Valid() || k.Source() != s {
				t.Errorf("%s %q: input kind %q", s, text, k)
			}
			mapped = append(mapped, k)
		}
		if !slices.Equal(mapped, bySource[s]) {
			t.Errorf("%s: mapped kinds %v, input kinds of the source %v", s, mapped, bySource[s])
		}
	}
	oneToOne(core.SourceControl, declaredConstants(t, "../control.go", "ControlKind"),
		func(s string) core.InputKind { return core.ControlInputKind(flow.ControlKind(s)) })
	oneToOne(core.SourceTrain, texts(port.TrainEventKind("").Values()),
		func(s string) core.InputKind { return core.TrainInputKind(port.TrainEventKind(s)) })
	oneToOne(core.SourceLedger, texts(port.LedgerChangeKind("").Values()),
		func(s string) core.InputKind { return core.LedgerInputKind(port.LedgerChangeKind(s)) })
	oneToOne(core.SourceExternal, texts(port.ExternalChangeKind("").Values()),
		func(s string) core.InputKind { return core.ExternalInputKind(port.ExternalChangeKind(s)) })
	if k := core.ControlInputKind("no-such-control"); k.Valid() {
		t.Errorf("an unknown control maps to the valid kind %s", k)
	}
}

func texts[T ~string](vs []T) []string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = string(v)
	}
	return out
}

const (
	testRun          = ids.RunID("0190a0b2-0000-7000-8000-000000000004")
	testConversation = ids.ConversationID("0190a0b2-0000-7000-8000-000000000005")
	testReport       = ids.ReportID("0190a0b2-0000-7000-8000-000000000006")
	testOtherProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000007")
	testSubmission   = ids.SubmissionID("0190a0b2-0000-7000-8000-000000000008")
)

var inputAt = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// validInputs returns one valid input per source, and service-level inputs
// without a project.
func validInputs() map[string]core.Input {
	project := func(k core.InputKind, p core.Payload) core.Input {
		return core.Input{Kind: k, Identity: p.Identity(), Project: testProject, At: inputAt, Payload: p}
	}
	service := func(k core.InputKind, p core.Payload) core.Input {
		in := project(k, p)
		in.Project = ""
		return in
	}
	return map[string]core.Input{
		"control": project(core.InputControlPauseProject, core.ControlInput{Request: flow.ControlRequest{
			ID: "conversation-1:pause", Conversation: testConversation, Control: flow.PauseProject{Project: testProject},
		}}),
		"run": project(core.InputRunOutcome, core.RunInput{
			Run: testRun, Session: testSession,
			Outcome: port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(kinds.KindEngineerWait), Raw: json.RawMessage(`{}`)}},
			Result:  &kinds.EngineerWait{},
		}),
		"review run": project(core.InputRunOutcome, core.RunInput{
			Run: testRun, Session: testSession, Submission: testSubmission, Outcome: port.Outcome{Kind: port.OutcomeStopped},
		}),
		"stopped run with a result": project(core.InputRunOutcome, core.RunInput{
			Run: testRun, Session: testSession,
			Outcome: port.Outcome{Kind: port.OutcomeStopped, Result: &port.Result{Kind: string(kinds.KindEngineerWait), Raw: json.RawMessage(`{}`)}},
			Result:  &kinds.EngineerWait{},
		}),
		"question": project(core.InputQuestionAsked, core.QuestionInput{Question: port.QuestionRecord{
			ID: "question-1", Run: testRun, Session: testSession, Text: "which branch?",
		}}),
		"answer": project(core.InputQuestionAnswerReleased, core.QuestionInput{Question: port.QuestionRecord{
			ID: "question-1", Run: testRun, Session: testSession, Answer: &port.Answer{Text: "main"},
		}}),
		"action": project(core.InputActionResult, core.ActionResultInput{
			Action:  core.ActionRef{Kind: core.ActionStartEngineer, Key: "start-engineer:unit-1", Object: core.ObjectRef{Kind: core.ObjectUnit, ID: testUnit}},
			Outcome: core.ActionOutcome{Status: core.StatusNoSandboxPlace, Data: json.RawMessage(`{"place":0}`)},
			Try:     1,
		}),
		"train report": project(core.InputTrainNeedsAuthor, core.TrainInput{Event: port.TrainEvent{
			Project: testProject, Seq: 7, Kind: port.TrainEventNeedsAuthor,
			Payload: port.ReportPayload{Report: 12, ReportKind: port.ReportKindNeedsAuthor},
		}}),
		"train event": project(core.InputTrainYielded, core.TrainInput{Event: port.TrainEvent{
			Project: testProject, Seq: 8, Kind: port.TrainEventYielded, Payload: port.YieldedPayload{},
		}}),
		"ledger": project(core.InputLedgerConstraintMet, core.LedgerInput{Change: port.LedgerChange{
			Number: 41, Project: testProject, Kind: port.LedgerChangeConstraintMet,
		}}),
		"external": project(core.InputExternalIssueClosed, core.ExternalInput{Change: port.ExternalChange{
			Number: 3, Project: testProject, Kind: port.ExternalChangeKindIssueClosed,
		}}),
		"situation": project(core.InputSituationNotStopping, core.SituationInput{Run: testRun, Session: testSession}),
		"assistant situation without project": service(core.InputSituationAssistantInvalidPassed,
			core.SituationInput{Run: testRun, Session: testSession}),
		"assistant run without project": service(core.InputAssistantRunEnded,
			core.AssistantInput{Run: testRun, Session: testSession}),
		"delivered report": project(core.InputDeliveryReport, core.DeliveryInput{
			Report: testReport, Number: 1, From: testOtherProject, Task: testUnit, Content: "add an option",
		}),
		"delivered conclusion": project(core.InputDeliveryConclusion, core.DeliveryInput{
			Report: testReport, Number: 2, From: testOtherProject, Conclusion: flow.ReportDeclined, Content: "not ours",
		}),
		"withdrawal": project(core.InputDeliveryWithdrawal, core.DeliveryInput{
			Report: testReport, Number: 1, From: testOtherProject,
		}),
		"timer": project(core.InputTimerRevisit, core.TimerInput{
			Key: "revisit:unit-1:1", Object: core.ObjectRef{Kind: core.ObjectUnit, ID: testUnit}, Due: inputAt,
		}),
		"service line's deferred input retry without project": service(core.InputTimerDeferredInputRetry, core.TimerInput{
			Key: "deferred-input-retry/own/7", Object: core.ObjectRef{Kind: core.ObjectService}, Due: inputAt,
			Payload: json.RawMessage(`{"source":"own","position":7,"attempts":3,"delay":60000000000}`),
		}),
	}
}

func inputWithPayload(in core.Input, p core.Payload, identity string) core.Input {
	in.Payload, in.Identity = p, identity
	return in
}

// TestActionResultIdentity checks that each recorded outcome of one action is
// an input of its own, told apart by its ordinal, which must be at least 1.
func TestActionResultIdentity(t *testing.T) {
	valid := validInputs()["action"]
	first := valid.Payload.(core.ActionResultInput)
	second := first
	second.Try = 2
	if first.Identity() == second.Identity() {
		t.Errorf("tries 1 and 2 of action %s share the identity %q", first.Action.Key, first.Identity())
	}
	if got, want := second.Identity(), string(first.Action.Key)+"#2"; got != want {
		t.Errorf("identity %q, want %q", got, want)
	}
	refused := map[string]core.Input{
		"identity of another try": inputWithPayload(valid, second, first.Identity()),
	}
	for _, try := range []int{0, -1} {
		p := first
		p.Try = try
		refused["try "+strconv.Itoa(try)] = inputWithPayload(valid, p, p.Identity())
	}
	for name, in := range refused {
		t.Run(name, func(t *testing.T) {
			if err := in.Validate(); !errors.Is(err, core.ErrInvalid) {
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestTimerIdentity checks that an entry re-armed under its key is a new
// input each time it falls due, that the identity names the due time in UTC
// to the nanosecond, and that a due time is required.
func TestTimerIdentity(t *testing.T) {
	valid := validInputs()["timer"]
	first := valid.Payload.(core.TimerInput)
	first.Due = inputAt.Add(time.Nanosecond)
	later := first
	later.Due = first.Due.Add(time.Nanosecond)
	if first.Identity() == later.Identity() {
		t.Errorf("key %s due at %v and %v shares the identity %q", first.Key, first.Due, later.Due, first.Identity())
	}
	if got, want := first.Identity(), first.Key+"@2027-01-01T09:00:00.000000001Z"; got != want {
		t.Errorf("identity %q, want %q", got, want)
	}
	zoned := first
	zoned.Due = first.Due.In(time.FixedZone("UTC+8", 8*60*60))
	if zoned.Identity() != first.Identity() {
		t.Errorf("the same due time in another zone has the identity %q, want %q", zoned.Identity(), first.Identity())
	}
	zero := first
	zero.Due = time.Time{}
	if err := inputWithPayload(valid, zero, zero.Identity()).Validate(); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("zero due time: err %v, want ErrInvalid", err)
	}
}

func samePayload(a, b core.Payload) bool {
	switch x := a.(type) {
	case core.ActionResultInput:
		y, ok := b.(core.ActionResultInput)
		if !ok || !x.Outcome.RetryAt.Equal(y.Outcome.RetryAt) {
			return false
		}
		y.Outcome.RetryAt = x.Outcome.RetryAt
		return reflect.DeepEqual(x, y)
	case core.TimerInput:
		y, ok := b.(core.TimerInput)
		if !ok || !x.Due.Equal(y.Due) {
			return false
		}
		y.Due = x.Due
		return reflect.DeepEqual(x, y)
	}
	return false
}

// TestPayloadJSONRoundTrip checks that the payloads of the inputs the
// executor stores, an action's result and a fired timer, decode from their
// JSON encoding to what was encoded and remain valid with their identity.
func TestPayloadJSONRoundTrip(t *testing.T) {
	valid := validInputs()
	zone := time.FixedZone("UTC+8", 8*60*60)
	action := valid["action"].Payload.(core.ActionResultInput)
	timer := valid["timer"].Payload.(core.TimerInput)
	cases := map[string]core.Input{"timer without payload": valid["timer"]}
	for name, out := range map[string]core.ActionOutcome{
		"result without data": {Status: core.StatusDone},
		"result with data and retry time": {
			Status: core.StatusFailed, Detail: "rate limited", Data: json.RawMessage(`{"place":0}`),
			RetryAt: time.Date(2027, 1, 1, 17, 30, 0, 5, zone), Cause: "rate-limited",
		},
		"uncounted failure": {Status: core.StatusFailed, Detail: "lost before it started", Uncounted: true},
	} {
		p := action
		p.Outcome, p.Try = out, 3
		cases[name] = inputWithPayload(valid["action"], p, p.Identity())
	}
	withEntry := timer
	withEntry.Payload = json.RawMessage(`{"attempts":2}`)
	withEntry.Due = time.Date(2027, 1, 1, 17, 0, 0, 7, zone)
	cases["timer with payload"] = inputWithPayload(valid["timer"], withEntry, withEntry.Identity())

	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			data, err := json.Marshal(in.Payload)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			v := reflect.New(reflect.TypeOf(in.Payload))
			if err := json.Unmarshal(data, v.Interface()); err != nil {
				t.Fatalf("decode %s: %v", data, err)
			}
			got := v.Elem().Interface().(core.Payload)
			if !samePayload(in.Payload, got) {
				t.Fatalf("decoded %#v from %s, want %#v", got, data, in.Payload)
			}
			if err := inputWithPayload(in, got, got.Identity()).Validate(); err != nil {
				t.Fatalf("decoded payload: Validate: %v", err)
			}
			if got.Identity() != in.Identity {
				t.Fatalf("decoded identity %q, want %q", got.Identity(), in.Identity)
			}
		})
	}
}

// TestRunInputIdentity checks that two runs of review sessions that judged
// the same submission are two inputs: a review stopped and the one
// dispatched again, or a review and the re-review, each have their verdict.
func TestRunInputIdentity(t *testing.T) {
	first := core.RunInput{Run: testRun, Session: testSession, Submission: testSubmission}
	second := first
	second.Run = "0190a0b2-0000-7000-8000-000000000009"
	if first.Identity() == second.Identity() {
		t.Errorf("runs %s and %s of submission %s share the identity %q", first.Run, second.Run, testSubmission, first.Identity())
	}
	if got := first.Identity(); got != string(testRun) {
		t.Errorf("identity %q, want the run %q", got, testRun)
	}
}

// TestInputValidate checks that Validate accepts a valid input of every
// source, a stopped run with a result included, and refuses each missing or
// inconsistent field with ErrInvalid, a result on an outcome that is neither
// a valid result nor stopped among them.
func TestInputValidate(t *testing.T) {
	valid := validInputs()
	covered := make(map[core.Source]bool)
	for name, in := range valid {
		t.Run(name, func(t *testing.T) {
			if err := in.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
		})
		covered[in.Payload.Source()] = true
	}
	for _, s := range core.Source("").Values() {
		if !covered[s] {
			t.Errorf("no valid input of source %s", s)
		}
	}
	if got, want := valid["review run"].Identity, string(testRun); got != want {
		t.Errorf("identity of a review run %q, want the run %q", got, want)
	}
	if got := valid["train report"].Identity; got != "12" {
		t.Errorf("identity of a train report %q, want the report number", got)
	}

	with := func(base string, change func(in *core.Input)) core.Input {
		in := valid[base]
		change(&in)
		return in
	}
	withPayload := func(base string, p core.Payload) core.Input {
		return with(base, func(in *core.Input) { in.Payload, in.Identity = p, p.Identity() })
	}
	run := valid["run"].Payload.(core.RunInput)
	stopped := valid["stopped run with a result"].Payload.(core.RunInput)
	question := valid["question"].Payload.(core.QuestionInput)
	action := valid["action"].Payload.(core.ActionResultInput)
	report := valid["delivered report"].Payload.(core.DeliveryInput)
	cases := []struct {
		name string
		in   core.Input
	}{
		{"zero kind", with("control", func(in *core.Input) { in.Kind = "" })},
		{"missing identity", with("control", func(in *core.Input) { in.Identity = "" })},
		{"identity of another input", with("ledger", func(in *core.Input) { in.Identity = "42" })},
		{"missing project", with("control", func(in *core.Input) { in.Project = "" })},
		{"malformed project", with("situation", func(in *core.Input) { in.Project = "project-1" })},
		{"zero time", with("timer", func(in *core.Input) { in.At = time.Time{} })},
		{"missing payload", with("control", func(in *core.Input) { in.Payload = nil })},
		{"payload of another source", with("control", func(in *core.Input) { in.Payload = run })},
		{"control of another kind", with("control", func(in *core.Input) { in.Kind = core.InputControlResumeProject })},
		{"control request invalid", withPayload("control", core.ControlInput{Request: flow.ControlRequest{
			ID: "conversation-1:pause", Conversation: testConversation, Control: flow.PauseProject{},
		}})},
		{"stopped result without its decoded result", withPayload("run", func() core.RunInput {
			p := stopped
			p.Result = nil
			return p
		}())},
		{"decoded result of a stopped run without its result", withPayload("run", func() core.RunInput {
			p := stopped
			p.Outcome.Result = nil
			return p
		}())},
		{"decoded result of another kind for a stopped run", withPayload("run", func() core.RunInput {
			p := stopped
			p.Result = &kinds.EngineerBlocked{}
			return p
		}())},
		{"valid outcome without its decoded result", withPayload("run", func() core.RunInput {
			p := run
			p.Result = nil
			return p
		}())},
		{"decoded result of another kind", withPayload("run", func() core.RunInput {
			p := run
			p.Result = &kinds.EngineerBlocked{}
			return p
		}())},
		{"run missing", withPayload("run", func() core.RunInput {
			p := run
			p.Run = ""
			return p
		}())},
		{"asked question with an answer", withPayload("question", func() core.QuestionInput {
			p := question
			p.Question.Answer = &port.Answer{Text: "main"}
			return p
		}())},
		{"answer without an answer", with("question", func(in *core.Input) { in.Kind = core.InputQuestionAnswered })},
		{"action of an unknown kind", withPayload("action", func() core.ActionResultInput {
			p := action
			p.Action.Kind = "start-everything"
			return p
		}())},
		{"action status invalid", withPayload("action", func() core.ActionResultInput {
			p := action
			p.Outcome.Status = ""
			return p
		}())},
		{"action data not JSON", withPayload("action", func() core.ActionResultInput {
			p := action
			p.Outcome.Data = json.RawMessage(`{`)
			return p
		}())},
		{"train event of another kind", with("train report", func(in *core.Input) { in.Kind = core.InputTrainLanded })},
		{"train payload of another kind", withPayload("train event", core.TrainInput{Event: port.TrainEvent{
			Project: testProject, Seq: 8, Kind: port.TrainEventYielded, Payload: port.BoardedPayload{},
		}})},
		{"train sequence missing", withPayload("train event", core.TrainInput{Event: port.TrainEvent{
			Project: testProject, Kind: port.TrainEventYielded, Payload: port.YieldedPayload{},
		}})},
		{"ledger change of another kind", with("ledger", func(in *core.Input) { in.Kind = core.InputLedgerConstraintUnmet })},
		{"external change number missing", withPayload("external", core.ExternalInput{Change: port.ExternalChange{
			Project: testProject, Kind: port.ExternalChangeKindIssueClosed,
		}})},
		{"situation without a session", withPayload("situation", core.SituationInput{Run: testRun})},
		{"delivered report without content", withPayload("delivered report", func() core.DeliveryInput {
			p := report
			p.Content = ""
			return p
		}())},
		{"delivery number missing", withPayload("delivered report", func() core.DeliveryInput {
			p := report
			p.Number = 0
			return p
		}())},
		{"conclusion that is not final", withPayload("delivered conclusion", core.DeliveryInput{
			Report: testReport, Number: 2, From: testOtherProject, Conclusion: flow.ReportTriaging,
		})},
		{"timer without a key", withPayload("timer", core.TimerInput{Object: core.ObjectRef{Kind: core.ObjectUnit, ID: testUnit}})},
		{"timer payload not JSON", withPayload("timer", func() core.TimerInput {
			p := valid["timer"].Payload.(core.TimerInput)
			p.Payload = json.RawMessage(`{"attempts":`)
			return p
		}())},
	}
	for _, k := range port.OutcomeKind("").Values() {
		if k != port.OutcomeValidResult && k != port.OutcomeStopped {
			p := run
			p.Outcome.Kind = k
			cases = append(cases, struct {
				name string
				in   core.Input
			}{"result on outcome " + string(k), withPayload("run", p)})
		}
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := c.in.Validate(); !errors.Is(err, core.ErrInvalid) {
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

// TestActionResultProjectByLevel checks that the result of a service-level
// action is an input of the service-level line, which has no project, and that
// the result of a project-level action must name its project.
func TestActionResultProjectByLevel(t *testing.T) {
	result := func(a core.ActionRef, project ids.ProjectID) core.Input {
		p := core.ActionResultInput{Action: a, Outcome: core.ActionOutcome{Status: core.StatusDone}, Try: 1}
		return core.Input{Kind: core.InputActionResult, Identity: p.Identity(), Project: project, At: inputAt, Payload: p}
	}
	session := core.ActionRef{
		Kind: core.ActionStopRun, Key: "stop-run:session-1",
		Object: core.ObjectRef{Kind: core.ObjectSession, ID: testSession},
	}
	unit := core.ActionRef{
		Kind: core.ActionStartEngineer, Key: "start-engineer:unit-1",
		Object: core.ObjectRef{Kind: core.ObjectUnit, ID: testUnit},
	}

	t.Run("service-level action without project", func(t *testing.T) {
		in := result(session, "")
		if err := in.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if in.Project != "" {
			t.Errorf("project %q, want the service-level line's empty project", in.Project)
		}
	})
	t.Run("project-level action without project", func(t *testing.T) {
		if err := result(unit, "").Validate(); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("Validate = %v, want ErrInvalid", err)
		}
	})
	t.Run("project-level action with project", func(t *testing.T) {
		if err := result(unit, testProject).Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
	})
}

// TestInputValidateChecksPrepared checks that Input.Validate refuses an input
// whose preparation is invalid and accepts one without or with a valid one.
func TestInputValidateChecksPrepared(t *testing.T) {
	in := evalInput()
	if err := in.Validate(); err != nil {
		t.Fatalf("Validate without a preparation: %v", err)
	}
	in.Prepared = &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult}}}
	if err := in.Validate(); err != nil {
		t.Errorf("Validate with a valid preparation: %v", err)
	}
	in.Prepared = &core.Prepared{Copies: []core.PlanCopy{{Path: "a", Found: true}}}
	wantErr(t, in.Validate(), core.ErrInvalid, "invalid preparation")
	reg := core.Registration{Input: in}
	wantErr(t, reg.Validate(), core.ErrInvalid, "registration of an invalid preparation")
}

// backendKinds are the action kinds that can fail because the sandbox
// backend is unreachable: those that start a session or use the sandbox.
func backendKinds() []core.ActionKind {
	var ks []core.ActionKind
	for _, k := range core.ActionKind("").Values() {
		if p := k.Props(); p.StartsSession || p.NeedsSandbox {
			ks = append(ks, k)
		}
	}
	return ks
}
