// The current view's closed vocabularies as tables from a value of the
// blocks to its English text, and the Chinese table of every text of
// web/views/now/vocab.js, common.js and model.js.
//
// Exports: text, term, WAIT_KINDS, WAIT_OBJECTS, STEPS, HOLD_KINDS,
// UNIT_STATUSES, SESSION_KINDS, OBJECT_KINDS, DISPATCH_STOP_REASONS,
// DISPATCH_STOP_ACTIONS, ANOMALY_CAUSES, RECENT_KINDS, STAGES,
// TRAIN_ITEM_STATES, messages.

/**
 * Marks an English text the page shows; returns it unchanged.
 *
 * @param {string} english
 * @returns {string}
 */
export function text(english) {
  return english;
}

/**
 * Returns the translated text of `value` in `table`, or `fallback` unchanged
 * when the table has no entry for it.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {Object<string, string>} table
 * @param {string} value
 * @param {string} [fallback] Defaults to `value`.
 * @returns {string}
 */
export function term(ctx, table, value, fallback = value) {
  return Object.hasOwn(table, value) ? ctx.t(table[value]) : fallback;
}

/** What a wait of each kind waits for, without its object. */
export const WAIT_KINDS = Object.freeze({
  "action": text("Waits for an action"),
  "run": text("Waits for a run"),
  "session": text("Waits for a session"),
  "item": text("Waits for another item"),
  "pending": text("Waits for a pending item"),
  "hold": text("Waits for a hold to be lifted"),
  "user-pause": text("Paused by the user"),
  "dispatch-stop": text("Waits for dispatch to resume"),
  "scheduled-resume": text("Waits for the scheduled resume"),
  "engineer-quota": text("Waits for an engineer slot"),
  "check-capacity": text("Waits for check capacity"),
  "target-broken": text("Waits for the target branch to be repaired"),
  "train-entry": text("Waits for a boarding entry"),
  "segment": text("Waits for a segment"),
  "stall-record": text("Waits for a stall record to clear"),
  "other": text("Waits for something else"),
});

/** What a wait of each kind waits for, naming its object as `{object}`. */
export const WAIT_OBJECTS = Object.freeze({
  "action": text("Waits for the action {object}"),
  "run": text("Waits for the run {object}"),
  "session": text("Waits for the session {object}"),
  "item": text("Waits for {object}"),
  "pending": text("Waits for the pending item {object}"),
  "hold": text("Waits for the hold on {object} to be lifted"),
  "target-broken": text("Waits for the target branch {object} to be repaired"),
  "train-entry": text("Waits for the boarding entry {object}"),
  "segment": text("Waits for the segment {object}"),
  "stall-record": text("Waits for the stall record {object} to clear"),
});

/** The ledger's steps a wait or a dependency names. */
export const STEPS = Object.freeze({
  "started": text("started"),
  "submitted": text("submitted"),
  "approved": text("approved"),
  "boarded": text("boarded"),
  "landed": text("landed"),
  "completed": text("completed"),
});

/** Hold kinds. */
export const HOLD_KINDS = Object.freeze({
  "halted": text("Halted"),
  "re-review": text("Re-review"),
  "user-pause": text("User pause"),
  "conflict": text("Conflict"),
  "architect": text("Waiting for the architect"),
  "iteration-limit": text("Iteration limit"),
  "pending": text("Waiting for a pending item"),
  "other": text("Other hold"),
});

/** Unit statuses. */
export const UNIT_STATUSES = Object.freeze({
  "planning": text("Planning"),
  "plan-pending": text("Plan pending"),
  "to-start": text("To start"),
  "implementing": text("Implementing"),
  "in-review": text("In review"),
  "approved": text("Approved"),
  "on-train": text("On the merge train"),
  "boarding-problem": text("Boarding problem"),
  "ended": text("Ended"),
});

/** Session kinds. */
export const SESSION_KINDS = Object.freeze({
  "architect": text("Architect"),
  "engineer": text("Engineer"),
  "reviewer": text("Reviewer"),
  "triager": text("Triager"),
  "dispatcher": text("Dispatcher"),
  "assistant": text("Assistant"),
  "other": text("Other session"),
});

/** Object kinds. */
export const OBJECT_KINDS = Object.freeze({
  "item": text("Item"),
  "run": text("Run"),
  "session": text("Session"),
  "action": text("Action"),
  "train-entry": text("Boarding entry"),
  "segment": text("Segment"),
  "sandbox": text("Sandbox"),
  "project": text("Project"),
  "pending": text("Pending item"),
  "architect-queue": text("Architect queue"),
  "conversation": text("Conversation"),
});

/** Dispatch-stop reasons. */
export const DISPATCH_STOP_REASONS = Object.freeze({
  "platform-token": text("Forge token invalid"),
  "login-expired": text("Claude Code login expired"),
  "usage-limit": text("Rate or usage limit reached"),
  "sandbox-backend": text("Sandbox backend unreachable"),
});

/** What the user does about each dispatch-stop reason. */
export const DISPATCH_STOP_ACTIONS = Object.freeze({
  "platform-token": text("Log in to the forge again on the host"),
  "login-expired": text("Log in to Claude Code again on the host"),
  "usage-limit": text("Dispatch resumes by itself at the retry time"),
  "sandbox-backend": text("Restore the sandbox backend on the host; dispatch then resumes by itself"),
});

/** Anomaly causes, the part of an anomaly's key before its first colon. */
export const ANOMALY_CAUSES = Object.freeze({
  ...DISPATCH_STOP_REASONS,
  "run-silent": text("Run without output"),
  "run-not-stopping": text("Run does not stop"),
  "segment-build": text("Boarding entry builds too long"),
  "segment-check": text("Segment check takes too long"),
  "action-blocked": text("Action blocked"),
  "action-pending": text("Engine action not done"),
  "entry-mismatch": text("Unit and boarding entry disagree"),
  "platform-unreadable": text("Forge unreadable"),
  "platform-rate-limit": text("Forge rate limit"),
  "item-unexplained": text("Cannot tell what it waits for"),
  "never-met": text("Never met and nobody handles it"),
  "wait-cycle": text("Items wait for each other in a cycle"),
  "sandbox-unrecorded": text("Sandbox without a record"),
  "model-server-error": text("Model API server error"),
  "sandbox-capacity": text("No free sandbox slot"),
  "project-sandbox": text("Project sandbox refuses its mounts"),
  "credential": text("Credential cannot be read"),
});

/** Recent-event kinds. */
export const RECENT_KINDS = Object.freeze({
  "unit-landed": text("Unit landed"),
  "unit-ended": text("Unit ended"),
  "demand-done": text("Requirement done"),
  "pending-raised": text("Pending item raised"),
  "pending-answered": text("Pending item answered"),
  "anomaly-appeared": text("Anomaly appeared"),
  "anomaly-cleared": text("Anomaly cleared"),
  "report-concluded": text("Report concluded"),
  "control-not-applied": text("Control not applied"),
});

/** Stages. */
export const STAGES = Object.freeze({
  "queued": text("Queued"),
  "in-progress": text("In progress"),
  "in-review": text("In review"),
  "ready": text("Ready to land"),
  "done": text("Ended"),
});

/** States of a segment on the merge train or an entry in its queue. */
export const TRAIN_ITEM_STATES = Object.freeze({
  "queued": text("Queued"),
  "building": text("Building"),
  "awaiting-answer": text("Awaiting an answer"),
  "awaiting-check": text("Awaiting a check"),
  "checking": text("Checking"),
  "passed": text("Passed"),
  "failed": text("Failed"),
});

/** Chinese text of every English text of vocab.js, common.js and model.js. */
export const messages = Object.freeze({
  "Waits for an action": "在等一个动作",
  "Waits for a run": "在等一次运行",
  "Waits for a session": "在等一个会话",
  "Waits for another item": "在等别的条目",
  "Waits for a pending item": "在等待定事项",
  "Waits for a hold to be lifted": "在等搁置解除",
  "Paused by the user": "用户暂停着",
  "Waits for dispatch to resume": "在等恢复派发",
  "Waits for the scheduled resume": "在等到点恢复",
  "Waits for an engineer slot": "在等 engineer 的名额",
  "Waits for check capacity": "在等检查的容量",
  "Waits for the target branch to be repaired": "在等目标分支修好",
  "Waits for a boarding entry": "在等上车项",
  "Waits for a segment": "在等合并段",
  "Waits for a stall record to clear": "在等停滞记录撤掉",
  "Waits for something else": "在等别的事",
  "Waits for the action {object}": "在等动作 {object}",
  "Waits for the run {object}": "在等运行 {object}",
  "Waits for the session {object}": "在等会话 {object}",
  "Waits for {object}": "在等 {object}",
  "Waits for the pending item {object}": "在等待定事项 {object}",
  "Waits for the hold on {object} to be lifted": "在等 {object} 的搁置解除",
  "Waits for the target branch {object} to be repaired": "在等目标分支 {object} 修好",
  "Waits for the boarding entry {object}": "在等上车项 {object}",
  "Waits for the segment {object}": "在等合并段 {object}",
  "Waits for the stall record {object} to clear": "在等停滞记录 {object} 撤掉",
  "Waits for {object} to be {step}": "等 {object} {step}",
  "started": "开工",
  "submitted": "送审",
  "approved": "批准",
  "boarded": "上车",
  "landed": "落地",
  "completed": "完成",
  "Halted": "叫停",
  "Re-review": "等重审",
  "User pause": "用户暂停",
  "Conflict": "冲突",
  "Waiting for the architect": "等 architect",
  "Iteration limit": "迭代到上限",
  "Waiting for a pending item": "等待定事项",
  "Other hold": "别的搁置",
  "Planning": "待计划",
  "Plan pending": "计划待生效",
  "To start": "待开工",
  "Implementing": "实施中",
  "In review": "评审中",
  "Approved": "已批准",
  "On the merge train": "在合并列车上",
  "Boarding problem": "处理上车问题",
  "Ended": "已结束",
  "Architect": "architect",
  "Engineer": "engineer",
  "Reviewer": "评审",
  "Triager": "受理会话",
  "Dispatcher": "调度会话",
  "Assistant": "助理会话",
  "Other session": "别的会话",
  "Item": "条目",
  "Run": "运行",
  "Session": "会话",
  "Action": "动作",
  "Boarding entry": "上车项",
  "Segment": "合并段",
  "Sandbox": "沙箱",
  "Project": "项目",
  "Pending item": "待定事项",
  "Architect queue": "architect 的队列",
  "Conversation": "对话",
  "Forge token invalid": "平台的令牌失效",
  "Claude Code login expired": "Claude Code 的登录过期",
  "Rate or usage limit reached": "限流或账号额度用完",
  "Sandbox backend unreachable": "沙箱的后端连不上",
  "Log in to the forge again on the host": "在主机上重新登录代码托管平台",
  "Log in to Claude Code again on the host": "在主机上重新登录 Claude Code",
  "Dispatch resumes by itself at the retry time": "到时自动再试",
  "Restore the sandbox backend on the host; dispatch then resumes by itself": "在主机上恢复沙箱的后端，之后自动接着派发",
  "Run without output": "运行没有输出",
  "Run does not stop": "运行不肯停下",
  "Boarding entry builds too long": "上车项构建过久",
  "Segment check takes too long": "合并段检查过久",
  "Action blocked": "动作受阻",
  "Engine action not done": "引擎的动作没有做",
  "Unit and boarding entry disagree": "单元和上车项对不上",
  "Forge unreadable": "读不到平台",
  "Forge rate limit": "平台限流",
  "Cannot tell what it waits for": "说不出在等什么",
  "Never met and nobody handles it": "不会满足而没有人在管",
  "Items wait for each other in a cycle": "互相等成一圈",
  "Sandbox without a record": "没有记录的沙箱",
  "Model API server error": "模型接口的服务端错误",
  "No free sandbox slot": "沙箱没有名额",
  "Project sandbox refuses its mounts": "项目的专用沙箱不接受原来的挂载",
  "Credential cannot be read": "按名字备好的凭证取不到",
  "Unit landed": "单元落地",
  "Unit ended": "单元结束",
  "Requirement done": "需求做完",
  "Pending item raised": "待定事项提出",
  "Pending item answered": "待定事项答复",
  "Anomaly appeared": "异常出现",
  "Anomaly cleared": "异常消掉",
  "Report concluded": "报告有了结论",
  "Control not applied": "没有生效的控制",
  "Queued": "排队",
  "In progress": "进行中",
  "Ready to land": "待落地",
  "Building": "构建中",
  "Awaiting an answer": "等答复",
  "Awaiting a check": "等检查",
  "Checking": "检查中",
  "Passed": "已通过",
  "Failed": "没有通过",
  "Talk about it": "在对话里谈",
  "Show {n} more": "再显示 {n} 条",
  "{list}, {item}": "{list}、{item}",
});
