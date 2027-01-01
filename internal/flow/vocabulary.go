package flow

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Enum texts are stored and mapped by other modules: a landed text never changes.

func parseEnum[T ~string](name string, all []T, s string) (T, error) {
	if i := slices.Index(all, T(s)); i >= 0 {
		return all[i], nil
	}
	return "", invalid("unknown %s %q", name, s)
}

// ObjectKind is the kind of object a record or a query result refers to.
type ObjectKind string

// The object kinds.
const (
	ObjectUnit         ObjectKind = "unit"
	ObjectTask         ObjectKind = "task"
	ObjectReport       ObjectKind = "report"
	ObjectRequirement  ObjectKind = "requirement"
	ObjectProject      ObjectKind = "project"
	ObjectSession      ObjectKind = "session"
	ObjectRun          ObjectKind = "run"
	ObjectAction       ObjectKind = "action"
	ObjectTargetBranch ObjectKind = "target-branch"
	ObjectService      ObjectKind = "service"
)

var objectKinds = []ObjectKind{
	ObjectUnit, ObjectTask, ObjectReport, ObjectRequirement, ObjectProject,
	ObjectSession, ObjectRun, ObjectAction, ObjectTargetBranch, ObjectService,
}

// Valid reports whether k is one of the constants.
func (k ObjectKind) Valid() bool { return slices.Contains(objectKinds, k) }

// String returns the text of k.
func (k ObjectKind) String() string { return string(k) }

// ParseObjectKind accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseObjectKind(s string) (ObjectKind, error) { return parseEnum("object kind", objectKinds, s) }

// ObjectRef names one object. Project is empty for an object of the service
// level. ID is the identifier of the object within its kind, or the name of a
// target branch; it is empty for a project and for the service.
type ObjectRef struct {
	Kind    ObjectKind
	Project ids.ProjectID
	ID      string
}

// ItemKind is the kind of one of flow's items. Work items are not flow's items.
type ItemKind string

// The item kinds.
const (
	ItemTask ItemKind = "task"
	ItemUnit ItemKind = "unit"
)

var itemKinds = []ItemKind{ItemTask, ItemUnit}

// Valid reports whether k is one of the constants.
func (k ItemKind) Valid() bool { return slices.Contains(itemKinds, k) }

// String returns the text of k.
func (k ItemKind) String() string { return string(k) }

// ParseItemKind accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseItemKind(s string) (ItemKind, error) { return parseEnum("item kind", itemKinds, s) }

// UnitState is the derived state of a unit (design-flow "状态一览").
type UnitState string

// The unit states, in the order of design-flow "状态一览".
const (
	UnitAwaitingPlan        UnitState = "awaiting-plan"
	UnitPlanPending         UnitState = "plan-pending"
	UnitAwaitingStart       UnitState = "awaiting-start"
	UnitImplementing        UnitState = "implementing"
	UnitInReview            UnitState = "in-review"
	UnitApproved            UnitState = "approved"
	UnitOnTrain             UnitState = "on-train"
	UnitHandlingTrainReport UnitState = "handling-train-report"
	UnitEnded               UnitState = "ended"
)

var unitStates = []UnitState{
	UnitAwaitingPlan, UnitPlanPending, UnitAwaitingStart, UnitImplementing, UnitInReview,
	UnitApproved, UnitOnTrain, UnitHandlingTrainReport, UnitEnded,
}

// Valid reports whether s is one of the constants.
func (s UnitState) Valid() bool { return slices.Contains(unitStates, s) }

// String returns the text of s.
func (s UnitState) String() string { return string(s) }

// ParseUnitState accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseUnitState(s string) (UnitState, error) { return parseEnum("unit state", unitStates, s) }

// TaskState is the derived state of a task (design-flow "现状的构成", the
// table of task states).
type TaskState string

// The task states, in the order of that table.
const (
	TaskEnded         TaskState = "ended"
	TaskWithdrawing   TaskState = "withdrawing"
	TaskDecomposing   TaskState = "decomposing"
	TaskAwaitingUnits TaskState = "awaiting-units"
	TaskVerifying     TaskState = "verifying"
)

var taskStates = []TaskState{TaskEnded, TaskWithdrawing, TaskDecomposing, TaskAwaitingUnits, TaskVerifying}

// Valid reports whether s is one of the constants.
func (s TaskState) Valid() bool { return slices.Contains(taskStates, s) }

// String returns the text of s.
func (s TaskState) String() string { return string(s) }

// ParseTaskState accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseTaskState(s string) (TaskState, error) { return parseEnum("task state", taskStates, s) }

// ReportProgress is the progress of a cross-project report (design-flow
// "跨项目的报告和受理").
type ReportProgress string

// The report progress values, in the order of the design's table.
const (
	ReportTriaging     ReportProgress = "triaging"
	ReportAwaitingUser ReportProgress = "awaiting-user"
	ReportAccepted     ReportProgress = "accepted"
	ReportExistingItem ReportProgress = "existing-item"
	ReportDeclined     ReportProgress = "declined"
	ReportWithdrawn    ReportProgress = "withdrawn"
	ReportCompleted    ReportProgress = "completed"
)

var reportProgresses = []ReportProgress{
	ReportTriaging, ReportAwaitingUser, ReportAccepted, ReportExistingItem,
	ReportDeclined, ReportWithdrawn, ReportCompleted,
}

// Valid reports whether p is one of the constants.
func (p ReportProgress) Valid() bool { return slices.Contains(reportProgresses, p) }

// String returns the text of p.
func (p ReportProgress) String() string { return string(p) }

// ParseReportProgress accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseReportProgress(s string) (ReportProgress, error) {
	return parseEnum("report progress", reportProgresses, s)
}

// RequirementProgress is the progress of a requirement, derived from its
// tasks; a withdrawn requirement is never shown as done (design-flow
// "给 `intake`、`dashboard` 和 `reconcile` 的查询").
type RequirementProgress string

// The requirement progress values.
const (
	RequirementInProgress RequirementProgress = "in-progress"
	RequirementDone       RequirementProgress = "done"
	RequirementWithdrawn  RequirementProgress = "withdrawn"
)

var requirementProgresses = []RequirementProgress{RequirementInProgress, RequirementDone, RequirementWithdrawn}

// Valid reports whether p is one of the constants.
func (p RequirementProgress) Valid() bool { return slices.Contains(requirementProgresses, p) }

// String returns the text of p.
func (p RequirementProgress) String() string { return string(p) }

// ParseRequirementProgress accepts exactly the texts of the constants; any
// other text is ErrInvalidRequest.
func ParseRequirementProgress(s string) (RequirementProgress, error) {
	return parseEnum("requirement progress", requirementProgresses, s)
}

// RunState is the state of the run on a unit (design-flow "现状的构成", row
// 单元上的运行).
type RunState string

// The run states.
const (
	RunNone          RunState = "none"
	RunRunning       RunState = "running"
	RunStopRequested RunState = "stop-requested"
)

var runStates = []RunState{RunNone, RunRunning, RunStopRequested}

// Valid reports whether s is one of the constants.
func (s RunState) Valid() bool { return slices.Contains(runStates, s) }

// String returns the text of s.
func (s RunState) String() string { return string(s) }

// ParseRunState accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseRunState(s string) (RunState, error) { return parseEnum("run state", runStates, s) }

// HoldReason is the reason of a hold on a unit or a task (design-flow
// "停下来的办法"). A task's hold has only HoldUserPause, HoldIterationLimit
// and HoldAwaitingPending.
type HoldReason string

// The hold reasons, in the order of the design's table of unit reasons.
const (
	HoldHalted             HoldReason = "halted"
	HoldAwaitingReReview   HoldReason = "awaiting-re-review"
	HoldUserPause          HoldReason = "user-pause"
	HoldDefinitionConflict HoldReason = "definition-conflict"
	HoldAwaitingArchitect  HoldReason = "awaiting-architect"
	HoldIterationLimit     HoldReason = "iteration-limit"
	HoldAwaitingPending    HoldReason = "awaiting-pending"
)

var holdReasons = []HoldReason{
	HoldHalted, HoldAwaitingReReview, HoldUserPause, HoldDefinitionConflict,
	HoldAwaitingArchitect, HoldIterationLimit, HoldAwaitingPending,
}

// Valid reports whether r is one of the constants.
func (r HoldReason) Valid() bool { return slices.Contains(holdReasons, r) }

// String returns the text of r.
func (r HoldReason) String() string { return string(r) }

// ParseHoldReason accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseHoldReason(s string) (HoldReason, error) { return parseEnum("hold reason", holdReasons, s) }

// Priority is the priority of a unit (design-flow "单元的优先级"); the texts
// are those of the ledger and the merge train.
type Priority string

// The priorities.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

var priorities = []Priority{PriorityHigh, PriorityNormal}

// Valid reports whether p is one of the constants.
func (p Priority) Valid() bool { return slices.Contains(priorities, p) }

// String returns the text of p.
func (p Priority) String() string { return string(p) }

// ParsePriority accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParsePriority(s string) (Priority, error) { return parseEnum("priority", priorities, s) }

// DispatchStopReason is a reason why a project stops dispatch (design-flow
// "停下来的办法"). The texts are reconcile's shared markers (design-reconcile
// "停滞的清单").
type DispatchStopReason string

// The dispatch stop reasons.
const (
	DispatchStopLoginExpired   DispatchStopReason = "login-expired"
	DispatchStopUsageLimit     DispatchStopReason = "usage-limit"
	DispatchStopPlatformToken  DispatchStopReason = "platform-token"
	DispatchStopSandboxBackend DispatchStopReason = "sandbox-backend"
)

var dispatchStopReasons = []DispatchStopReason{
	DispatchStopLoginExpired, DispatchStopUsageLimit, DispatchStopPlatformToken, DispatchStopSandboxBackend,
}

// Valid reports whether r is one of the constants.
func (r DispatchStopReason) Valid() bool { return slices.Contains(dispatchStopReasons, r) }

// String returns the text of r.
func (r DispatchStopReason) String() string { return string(r) }

// ParseDispatchStopReason accepts exactly the texts of the constants; any
// other text is ErrInvalidRequest.
func ParseDispatchStopReason(s string) (DispatchStopReason, error) {
	return parseEnum("dispatch stop reason", dispatchStopReasons, s)
}

// StallKind is the kind of a stall record. Its text is lowercase letters,
// digits and hyphens, so reconcile can build the marker "stall-<kind>:<object>"
// from it (design-reconcile "停滞的清单").
type StallKind string

// The stall kinds, each with the design-flow sections that record it.
const (
	// StallDispatchStop: a project stops dispatch, one record per reason
	// ("停下来的办法").
	StallDispatchStop StallKind = "dispatch-stop"
	// StallRunSilent: reconcile proposed a run without output for too long
	// ("提出停住的运行").
	StallRunSilent StallKind = "run-silent"
	// StallRunNotStopping: reconcile proposed a run that did not exit in time
	// after it was asked to stop ("提出停住的运行").
	StallRunNotStopping StallKind = "run-not-stopping"
	// StallAssistantInvalid: intake proposed an assistant session that
	// reached the limit of runs without a valid result; recorded at the
	// service level ("提出停住的运行").
	StallAssistantInvalid StallKind = "assistant-invalid"
	// StallDeferredInput: an input whose handling failed repeatedly was
	// deferred ("处理一条输入").
	StallDeferredInput StallKind = "deferred-input"
	// StallRetryLimit: an action was retried to its limit ("上限和策略参数",
	// "错误与失败语义").
	StallRetryLimit StallKind = "retry-limit"
	// StallNoValidResult: a session reached the limit of runs without a
	// valid result ("启动、恢复和结束会话", "上限和策略参数").
	StallNoValidResult StallKind = "no-valid-result"
	// StallImpossible: an input arrived that the rules say cannot occur
	// ("不会出现的输入", "与合并列车交界的判定表").
	StallImpossible StallKind = "impossible"
	// StallTrainRefused: train refused an operation in a case the rules do
	// not cover ("错误与失败语义").
	StallTrainRefused StallKind = "train-refused"
	// StallPlanCopyMismatch: the content of a plan copy differs from the
	// ledger's digest ("计划的生效", "错误与失败语义").
	StallPlanCopyMismatch StallKind = "plan-copy-mismatch"
	// StallSandboxRebuildFailed: rebuilding a project sandbox that refused its
	// mounts failed ("输入的清单", "错误与失败语义").
	StallSandboxRebuildFailed StallKind = "sandbox-rebuild-failed"
)

var stallKinds = []StallKind{
	StallDispatchStop, StallRunSilent, StallRunNotStopping, StallAssistantInvalid,
	StallDeferredInput, StallRetryLimit, StallNoValidResult, StallImpossible,
	StallTrainRefused, StallPlanCopyMismatch, StallSandboxRebuildFailed,
}

// Valid reports whether k is one of the constants.
func (k StallKind) Valid() bool { return slices.Contains(stallKinds, k) }

// String returns the text of k.
func (k StallKind) String() string { return string(k) }

// ParseStallKind accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseStallKind(s string) (StallKind, error) { return parseEnum("stall kind", stallKinds, s) }

// InputSource is a source of the engine's inputs, each with its own order
// (design-flow "处理一条输入").
type InputSource string

// The input sources: changes of the ledger, external changes, events of the
// merge train, results of runs with questions and answers, and the engine's
// own inputs.
const (
	SourceLedger   InputSource = "ledger"
	SourceExternal InputSource = "external"
	SourceTrain    InputSource = "train"
	SourceAgent    InputSource = "agent"
	SourceOwn      InputSource = "own"
)

var inputSources = []InputSource{SourceLedger, SourceExternal, SourceTrain, SourceAgent, SourceOwn}

// Valid reports whether s is one of the constants.
func (s InputSource) Valid() bool { return slices.Contains(inputSources, s) }

// String returns the text of s.
func (s InputSource) String() string { return string(s) }

// ParseInputSource accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseInputSource(s string) (InputSource, error) {
	return parseEnum("input source", inputSources, s)
}

// QueueOrigin is where an entry of an architect's queue came from, one value
// per row of design-flow "交给 architect 的事和它的结论".
type QueueOrigin string

// The queue origins, in the order of the design's table.
const (
	OriginFaultFix              QueueOrigin = "fault-fix"
	OriginFaultNoUrgentFix      QueueOrigin = "fault-no-urgent-fix"
	OriginUrgentWaitsRegular    QueueOrigin = "urgent-waits-regular"
	OriginUserMessage           QueueOrigin = "user-message"
	OriginPendingAnswer         QueueOrigin = "pending-answer"
	OriginTrainReport           QueueOrigin = "train-report"
	OriginQuestion              QueueOrigin = "question"
	OriginEngineerStuck         QueueOrigin = "engineer-stuck"
	OriginWorkBranchGone        QueueOrigin = "work-branch-gone"
	OriginLandedContentGone     QueueOrigin = "landed-content-gone"
	OriginReviewPlanIssues      QueueOrigin = "review-plan-issues"
	OriginIterationLimit        QueueOrigin = "iteration-limit"
	OriginPlanCheckFailed       QueueOrigin = "plan-check-failed"
	OriginDefinitionConflict    QueueOrigin = "definition-conflict"
	OriginNewPlanAfterHalt      QueueOrigin = "new-plan-after-halt"
	OriginNeverMet              QueueOrigin = "never-met"
	OriginCrossProjectChange    QueueOrigin = "cross-project-change"
	OriginReportConclusion      QueueOrigin = "report-conclusion"
	OriginReportCompletion      QueueOrigin = "report-completion"
	OriginReportWithdrawn       QueueOrigin = "report-withdrawn"
	OriginGrantPendingAnswer    QueueOrigin = "grant-pending-answer"
	OriginExternalActionConsent QueueOrigin = "external-action-consent"
	OriginWritePlan             QueueOrigin = "write-plan"
	OriginDecompose             QueueOrigin = "decompose"
	OriginVerify                QueueOrigin = "verify"
	OriginEndedWithOpenPlan     QueueOrigin = "ended-with-open-plan"
	OriginCancelNotEffective    QueueOrigin = "cancel-not-effective"
	OriginFaultRecovered        QueueOrigin = "fault-recovered"
	OriginReopenReason          QueueOrigin = "reopen-reason"
)

var queueOrigins = []QueueOrigin{
	OriginFaultFix, OriginFaultNoUrgentFix, OriginUrgentWaitsRegular, OriginUserMessage,
	OriginPendingAnswer, OriginTrainReport, OriginQuestion, OriginEngineerStuck,
	OriginWorkBranchGone, OriginLandedContentGone, OriginReviewPlanIssues, OriginIterationLimit,
	OriginPlanCheckFailed, OriginDefinitionConflict, OriginNewPlanAfterHalt, OriginNeverMet,
	OriginCrossProjectChange, OriginReportConclusion, OriginReportCompletion, OriginReportWithdrawn,
	OriginGrantPendingAnswer, OriginExternalActionConsent, OriginWritePlan, OriginDecompose,
	OriginVerify, OriginEndedWithOpenPlan, OriginCancelNotEffective, OriginFaultRecovered,
	OriginReopenReason,
}

// Valid reports whether o is one of the constants.
func (o QueueOrigin) Valid() bool { return slices.Contains(queueOrigins, o) }

// String returns the text of o.
func (o QueueOrigin) String() string { return string(o) }

// ParseQueueOrigin accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseQueueOrigin(s string) (QueueOrigin, error) {
	return parseEnum("queue origin", queueOrigins, s)
}

// HeldBackKind is why an entry of a session's queue is held back: the
// architect waits for the answer to a question or to a pending item, or the
// entry concerns only items the user paused (design-flow "提问、答复、队列和信箱").
type HeldBackKind string

// The held-back kinds.
const (
	HeldBackQuestion  HeldBackKind = "question"
	HeldBackPending   HeldBackKind = "pending"
	HeldBackUserPause HeldBackKind = "user-pause"
)

var heldBackKinds = []HeldBackKind{HeldBackQuestion, HeldBackPending, HeldBackUserPause}

// Valid reports whether k is one of the constants.
func (k HeldBackKind) Valid() bool { return slices.Contains(heldBackKinds, k) }

// String returns the text of k.
func (k HeldBackKind) String() string { return string(k) }

// ParseHeldBackKind accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseHeldBackKind(s string) (HeldBackKind, error) {
	return parseEnum("held-back kind", heldBackKinds, s)
}

// MailboxKind is the kind of an entry in an architect's mailbox, the things
// only the architect needs to know (design-flow "提问、答复、队列和信箱").
type MailboxKind string

// The mailbox kinds, in the order of the design's list. MailboxNeverMet is a
// dependency or wait that will never be met and needs no place in a queue.
const (
	MailboxApproved           MailboxKind = "approved"
	MailboxReturned           MailboxKind = "returned"
	MailboxLanded             MailboxKind = "landed"
	MailboxPendingAnswer      MailboxKind = "pending-answer"
	MailboxUndeliveredAnswer  MailboxKind = "undelivered-answer"
	MailboxWithheldCredential MailboxKind = "withheld-credential"
	MailboxIssueComment       MailboxKind = "issue-comment"
	MailboxSizeExceeded       MailboxKind = "size-exceeded"
	MailboxBasicCheckFailing  MailboxKind = "basic-check-failing"
	MailboxNeverMet           MailboxKind = "never-met"
)

var mailboxKinds = []MailboxKind{
	MailboxApproved, MailboxReturned, MailboxLanded, MailboxPendingAnswer, MailboxUndeliveredAnswer,
	MailboxWithheldCredential, MailboxIssueComment, MailboxSizeExceeded, MailboxBasicCheckFailing,
	MailboxNeverMet,
}

// Valid reports whether k is one of the constants.
func (k MailboxKind) Valid() bool { return slices.Contains(mailboxKinds, k) }

// String returns the text of k.
func (k MailboxKind) String() string { return string(k) }

// ParseMailboxKind accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseMailboxKind(s string) (MailboxKind, error) {
	return parseEnum("mailbox kind", mailboxKinds, s)
}

// EngineerItemKind is the kind of a thing to hand to an engineer (design-flow
// "现状的构成", row 要交给 engineer 的事).
type EngineerItemKind string

// The engineer item kinds, in the order of the design's row.
const (
	EngineerItemWorkUnfinished      EngineerItemKind = "work-unfinished"
	EngineerItemMoveToNewStart      EngineerItemKind = "move-to-new-start"
	EngineerItemIssueList           EngineerItemKind = "issue-list"
	EngineerItemCheckFailure        EngineerItemKind = "check-failure"
	EngineerItemAnswers             EngineerItemKind = "answers"
	EngineerItemScheduledLook       EngineerItemKind = "scheduled-look"
	EngineerItemArchitectConclusion EngineerItemKind = "architect-conclusion"
	EngineerItemUserMessage         EngineerItemKind = "user-message"
	EngineerItemReworkReason        EngineerItemKind = "rework-reason"
)

var engineerItemKinds = []EngineerItemKind{
	EngineerItemWorkUnfinished, EngineerItemMoveToNewStart, EngineerItemIssueList,
	EngineerItemCheckFailure, EngineerItemAnswers, EngineerItemScheduledLook,
	EngineerItemArchitectConclusion, EngineerItemUserMessage, EngineerItemReworkReason,
}

// Valid reports whether k is one of the constants.
func (k EngineerItemKind) Valid() bool { return slices.Contains(engineerItemKinds, k) }

// String returns the text of k.
func (k EngineerItemKind) String() string { return string(k) }

// ParseEngineerItemKind accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseEngineerItemKind(s string) (EngineerItemKind, error) {
	return parseEnum("engineer item kind", engineerItemKinds, s)
}

// WaitEdge is what one thing an item or session waits for points to, the
// column 指向 of design-reconcile "条目在等什么的对照表".
type WaitEdge string

// The wait edges.
const (
	EdgeItem      WaitEdge = "item"
	EdgeSession   WaitEdge = "session"
	EdgeRun       WaitEdge = "run"
	EdgeAction    WaitEdge = "action"
	EdgeEntry     WaitEdge = "entry"
	EdgeSegment   WaitEdge = "segment"
	EdgeInstant   WaitEdge = "instant"
	EdgeQuota     WaitEdge = "quota"
	EdgeUserReply WaitEdge = "user-reply"
	EdgeNone      WaitEdge = "none"
)

var waitEdges = []WaitEdge{
	EdgeItem, EdgeSession, EdgeRun, EdgeAction, EdgeEntry,
	EdgeSegment, EdgeInstant, EdgeQuota, EdgeUserReply, EdgeNone,
}

// Valid reports whether e is one of the constants.
func (e WaitEdge) Valid() bool { return slices.Contains(waitEdges, e) }

// String returns the text of e.
func (e WaitEdge) String() string { return string(e) }

// ParseWaitEdge accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseWaitEdge(s string) (WaitEdge, error) { return parseEnum("wait edge", waitEdges, s) }

// WaitCause is the cause of a wait that may last for ever or that is already
// an anomaly, one value per end class of the groups 可以一直等 and 已经是异常
// of design-reconcile "终点的类别". flow returns no end class; reconcile
// derives it.
type WaitCause string

// The wait causes, in the order of the design's table.
const (
	CausePendingMatterReply     WaitCause = "pending-matter-reply"
	CauseHoldWithoutCounterpart WaitCause = "hold-without-counterpart"
	CauseUserPause              WaitCause = "user-pause"
	CauseStopDispatch           WaitCause = "stop-dispatch"
	CauseResumeAt               WaitCause = "resume-at"
	CauseEngineerQuota          WaitCause = "engineer-quota"
	CauseCheckCapacity          WaitCause = "check-capacity"
	CauseTargetBranchFault      WaitCause = "target-branch-fault"
	CauseEngineStallRecord      WaitCause = "engine-stall-record"
)

var waitCauses = []WaitCause{
	CausePendingMatterReply, CauseHoldWithoutCounterpart, CauseUserPause, CauseStopDispatch,
	CauseResumeAt, CauseEngineerQuota, CauseCheckCapacity, CauseTargetBranchFault, CauseEngineStallRecord,
}

// Valid reports whether c is one of the constants.
func (c WaitCause) Valid() bool { return slices.Contains(waitCauses, c) }

// String returns the text of c.
func (c WaitCause) String() string { return string(c) }

// ParseWaitCause accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseWaitCause(s string) (WaitCause, error) { return parseEnum("wait cause", waitCauses, s) }

// DependencyKind tells a dependency from a wait.
type DependencyKind string

// The dependency kinds.
const (
	DependencyKindDependency DependencyKind = "dependency"
	DependencyKindWait       DependencyKind = "wait"
)

var dependencyKinds = []DependencyKind{DependencyKindDependency, DependencyKindWait}

// Valid reports whether k is one of the constants.
func (k DependencyKind) Valid() bool { return slices.Contains(dependencyKinds, k) }

// String returns the text of k.
func (k DependencyKind) String() string { return string(k) }

// ParseDependencyKind accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseDependencyKind(s string) (DependencyKind, error) {
	return parseEnum("dependency kind", dependencyKinds, s)
}

var (
	untilSteps  = []string{"started", "submitted", "approved", "boarded", "landed", "completed"}
	blocksSteps = []string{"plan", "start", "board"}
)

// DependencyRef names one dependency or wait of the ledger by its parts, which
// identify it (design-reconcile "不会满足的依赖怎样对上 architect 的队列").
// Project is the project of the waiting item. Until is the counterpart's step
// waited for and Blocks the waiting item's step it limits, in the ledger's
// texts (design-ledger "依赖的写法"); a wait has neither.
type DependencyRef struct {
	Kind        DependencyKind
	Project     ids.ProjectID
	Waiting     ids.ItemID
	Counterpart ids.ItemID
	Until       string
	Blocks      string
}

// String writes r as "dependency:<waiting>:<counterpart>:<until>:<blocks>" or
// "wait:<waiting>:<counterpart>" (design-reconcile "不会满足的依赖怎样对上
// architect 的队列").
func (r DependencyRef) String() string {
	if r.Kind == DependencyKindWait {
		return fmt.Sprintf("%s:%s:%s", r.Kind, r.Waiting, r.Counterpart)
	}
	return fmt.Sprintf("%s:%s:%s:%s:%s", r.Kind, r.Waiting, r.Counterpart, r.Until, r.Blocks)
}

// Validate returns nil when r is well formed: a known kind; Project, Waiting
// and Counterpart are identifiers and the two items differ; a dependency has
// an Until among "started", "submitted", "approved", "boarded", "landed" and
// "completed" and a Blocks among "plan", "start" and "board"; a wait has
// neither. Otherwise it returns ErrInvalidRequest naming the field.
func (r DependencyRef) Validate() error {
	if !r.Kind.Valid() {
		return invalid("dependency: unknown kind %q", r.Kind)
	}
	if _, err := ids.Parse[ids.ProjectID](string(r.Project)); err != nil {
		return fmt.Errorf("%w: dependency: project: %w", ErrInvalidRequest, err)
	}
	if _, err := ids.Parse[ids.ItemID](string(r.Waiting)); err != nil {
		return fmt.Errorf("%w: dependency: waiting: %w", ErrInvalidRequest, err)
	}
	if _, err := ids.Parse[ids.ItemID](string(r.Counterpart)); err != nil {
		return fmt.Errorf("%w: dependency: counterpart: %w", ErrInvalidRequest, err)
	}
	if r.Waiting == r.Counterpart {
		return invalid("dependency: counterpart: equals the waiting item")
	}
	if r.Kind == DependencyKindWait {
		if r.Until != "" || r.Blocks != "" {
			return invalid("dependency: a wait has no until and no blocks")
		}
		return nil
	}
	if !slices.Contains(untilSteps, r.Until) {
		return invalid("dependency: until: unknown step %q", r.Until)
	}
	if !slices.Contains(blocksSteps, r.Blocks) {
		return invalid("dependency: blocks: unknown step %q", r.Blocks)
	}
	return nil
}

// IsZero reports whether r is the zero value, which names nothing.
func (r DependencyRef) IsZero() bool { return r == DependencyRef{} }

// GrantID identifies a grant. Its text is canonical UUID text, the rule of
// package ids; flow generates it.
type GrantID string

// ParseGrantID returns s as a GrantID when s is canonical UUID text; otherwise
// an error matching both ErrInvalidRequest and ids.ErrInvalid.
func ParseGrantID(s string) (GrantID, error) {
	id, err := parseUUID("grant id", s)
	return GrantID(id), err
}

// InstructionID identifies a project instruction. Its text is canonical UUID
// text, the rule of package ids; flow generates it.
type InstructionID string

// ParseInstructionID returns s as an InstructionID when s is canonical UUID
// text; otherwise an error matching both ErrInvalidRequest and ids.ErrInvalid.
func ParseInstructionID(s string) (InstructionID, error) {
	id, err := parseUUID("instruction id", s)
	return InstructionID(id), err
}

func parseUUID(field, s string) (string, error) {
	// ids.Parse applies one rule to every identifier type; ItemID only carries it.
	if _, err := ids.Parse[ids.ItemID](s); err != nil {
		return "", fmt.Errorf("%w: %s: %w", ErrInvalidRequest, field, err)
	}
	return s, nil
}
