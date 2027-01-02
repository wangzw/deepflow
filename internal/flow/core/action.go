package core

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// ObjectKind is the kind of object an action or a timer is about. Each text
// equals the text of the flow.ObjectKind of the same name.
type ObjectKind string

// The object kinds.
const (
	ObjectUnit         = ObjectKind(flow.ObjectUnit)
	ObjectTask         = ObjectKind(flow.ObjectTask)
	ObjectProject      = ObjectKind(flow.ObjectProject)
	ObjectReport       = ObjectKind(flow.ObjectReport)
	ObjectRequirement  = ObjectKind(flow.ObjectRequirement)
	ObjectSession      = ObjectKind(flow.ObjectSession)
	ObjectTargetBranch = ObjectKind(flow.ObjectTargetBranch)
	ObjectService      = ObjectKind(flow.ObjectService)
)

var objectKinds = []ObjectKind{
	ObjectUnit, ObjectTask, ObjectProject, ObjectReport, ObjectRequirement,
	ObjectSession, ObjectTargetBranch, ObjectService,
}

// Valid reports whether k is one of the constants.
func (k ObjectKind) Valid() bool { return slices.Contains(objectKinds, k) }

// String returns the text of k.
func (k ObjectKind) String() string { return string(k) }

// Values returns every object kind in declaration order.
func (ObjectKind) Values() []ObjectKind { return slices.Clone(objectKinds) }

// serviceLevel reports whether an action on an object of kind k belongs to
// the service-level line, so that it has no project.
func (k ObjectKind) serviceLevel() bool { return k == ObjectSession || k == ObjectService }

// ParseObjectKind accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseObjectKind(s string) (ObjectKind, error) {
	return parseEnum("object kind", objectKinds, s)
}

// ObjectRef names one object within a project, or the service. ID is the
// object's identifier within its kind (an item, report, requirement or
// session identifier, or a target branch's name); it is empty for a project
// and for the service, so each object has one spelling.
type ObjectRef struct {
	Kind ObjectKind
	ID   string
}

// Validate returns ErrInvalid when Kind is not valid, when ID is empty for an
// object other than a project or the service, or when ID is set for one of
// them.
func (r ObjectRef) Validate() error {
	if !r.Kind.Valid() {
		return invalid("object kind %q", r.Kind)
	}
	bare := r.Kind == ObjectProject || r.Kind == ObjectService
	switch {
	case bare && r.ID != "":
		return invalid("object id %q set for a %s", r.ID, r.Kind)
	case !bare && r.ID == "":
		return invalid("object id missing for a %s", r.Kind)
	}
	return nil
}

// ActionKind is the kind of an action the engine records: every action of
// design-flow "核心概念", the advancing actions of "现状的构成", the further
// actions of the row 动作的结果 of "输入的清单", and the project sandbox's
// operations of "启动、恢复和结束会话". For a kind that reaches the platform
// or the sandbox or starts a session, whether a failed retry counts is
// decided by the handler from the recorded cause (ActionProps.RetriesByCause).
type ActionKind string

// The advancing actions, in the order of the rows 单元上没做完的推进动作 and
// 其他对象上没做完的推进动作 of design-flow "现状的构成".
const (
	ActionPrepareWorktree       ActionKind = "prepare-worktree"
	ActionStartEngineer         ActionKind = "start-engineer"
	ActionCheckSubmission       ActionKind = "check-submission"
	ActionStartReview           ActionKind = "start-review"
	ActionOpenUnitIssue         ActionKind = "open-unit-issue"
	ActionHandOver              ActionKind = "hand-over"
	ActionExportAndCheckFix     ActionKind = "export-and-check-fix"
	ActionAnswerReport          ActionKind = "answer-report"
	ActionUnboardForRework      ActionKind = "unboard-for-rework"
	ActionUnboardToWait         ActionKind = "unboard-to-wait"
	ActionCheckRequirement      ActionKind = "check-requirement"
	ActionStartArchitect        ActionKind = "start-architect"
	ActionStartDispatcher       ActionKind = "start-dispatcher"
	ActionStartTriage           ActionKind = "start-triage"
	ActionCheckTriageConclusion ActionKind = "check-triage-conclusion"
)

// The actions that do not advance their object.
const (
	ActionStopRun                  ActionKind = "stop-run"
	ActionInterruptRun             ActionKind = "interrupt-run"
	ActionTerminateRun             ActionKind = "terminate-run"
	ActionDeliverUserMessage       ActionKind = "deliver-user-message"
	ActionEndSession               ActionKind = "end-session"
	ActionHoldOnTrain              ActionKind = "hold-on-train"
	ActionReleaseOnTrain           ActionKind = "release-on-train"
	ActionUpdateHandedUnit         ActionKind = "update-handed-unit"
	ActionUnboardForCancel         ActionKind = "unboard-for-cancel"
	ActionPauseProjectOnTrain      ActionKind = "pause-project-on-train"
	ActionResumeProjectOnTrain     ActionKind = "resume-project-on-train"
	ActionSetTrainParams           ActionKind = "set-train-params"
	ActionDeliverToProject         ActionKind = "deliver-to-project"
	ActionUpdateRemoteRefs         ActionKind = "update-remote-refs"
	ActionFetchTargetBranch        ActionKind = "fetch-target-branch"
	ActionComputeChangeSize        ActionKind = "compute-change-size"
	ActionCheckWorkBranch          ActionKind = "check-work-branch"
	ActionCleanUpBranchAndWorktree ActionKind = "clean-up-branch-and-worktree"
	ActionOpenTaskIssue            ActionKind = "open-task-issue"
	ActionReopenUnitIssue          ActionKind = "reopen-unit-issue"
	ActionReopenTaskIssue          ActionKind = "reopen-task-issue"
	ActionCloseUnitIssue           ActionKind = "close-unit-issue"
	ActionCloseTaskIssue           ActionKind = "close-task-issue"
	ActionLinkUnitIssue            ActionKind = "link-unit-issue"
	ActionUnlinkUnitIssue          ActionKind = "unlink-unit-issue"
	ActionCreateProjectSandbox     ActionKind = "create-project-sandbox"
	ActionResumeProjectSandbox     ActionKind = "resume-project-sandbox"
	ActionSuspendProjectSandbox    ActionKind = "suspend-project-sandbox"
	ActionRebuildProjectSandbox    ActionKind = "rebuild-project-sandbox"
	ActionCheckCredentials         ActionKind = "check-credentials" //nolint:gosec // G101: an action kind name, not a credential
	ActionSetObservation           ActionKind = "set-observation"
)

// ActionProps are the properties of an action kind that the engine and
// reconcile rely on.
type ActionProps struct {
	// Advancing reports whether the action advances its object; an object has
	// at most one unfinished advancing action (design-flow "核心概念").
	Advancing bool
	// StartsSession reports whether the action starts or resumes a session
	// the engine manages; the executor re-checks it before executing it
	// (design-flow "处理一条输入").
	StartsSession bool
	// NeedsPlatform reports whether the action reaches the code hosting
	// platform.
	NeedsPlatform bool
	// NeedsSandbox reports whether the action runs a script step in the
	// project sandbox or operates that sandbox.
	NeedsSandbox bool
	// HandsToTrain reports whether the action is one of the operations of
	// design-reconcile "运行和动作", row 交给 `train`.
	HandsToTrain bool
	// TrainOperation reports whether the action's handler calls `train`; the
	// operations on one unit or one project are executed one at a time in
	// the order they were recorded (design-flow "并发与事务边界").
	TrainOperation bool
	// RetriesByCause reports whether counting a failed execution toward the
	// retry limit depends on the failure's cause (design-flow "错误与失败语义"),
	// so the table fixes nothing for the kind: the handler decides from the
	// cause it records in the outcome's Status and Cause, and readers of the
	// action record decide from that record. When false, every failed
	// execution counts.
	RetriesByCause bool
	// Object is the kind of object the action is about.
	Object ObjectKind
}

var actionTable = []struct {
	kind  ActionKind
	props ActionProps
}{
	{ActionPrepareWorktree, ActionProps{Advancing: true, NeedsPlatform: true, NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionStartEngineer, ActionProps{Advancing: true, StartsSession: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionCheckSubmission, ActionProps{Advancing: true, NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionStartReview, ActionProps{Advancing: true, StartsSession: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionOpenUnitIssue, ActionProps{Advancing: true, NeedsPlatform: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionHandOver, ActionProps{Advancing: true, HandsToTrain: true, TrainOperation: true, Object: ObjectUnit}},
	{ActionExportAndCheckFix, ActionProps{Advancing: true, StartsSession: true, NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionAnswerReport, ActionProps{Advancing: true, HandsToTrain: true, TrainOperation: true, Object: ObjectUnit}},
	{ActionUnboardForRework, ActionProps{Advancing: true, HandsToTrain: true, TrainOperation: true, Object: ObjectUnit}},
	{ActionUnboardToWait, ActionProps{Advancing: true, HandsToTrain: true, TrainOperation: true, Object: ObjectUnit}},
	{ActionCheckRequirement, ActionProps{Advancing: true, NeedsSandbox: true, RetriesByCause: true, Object: ObjectRequirement}},
	{ActionStartArchitect, ActionProps{Advancing: true, StartsSession: true, RetriesByCause: true, Object: ObjectTask}},
	{ActionStartDispatcher, ActionProps{Advancing: true, StartsSession: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionStartTriage, ActionProps{Advancing: true, StartsSession: true, RetriesByCause: true, Object: ObjectReport}},
	{ActionCheckTriageConclusion, ActionProps{Advancing: true, NeedsSandbox: true, RetriesByCause: true, Object: ObjectReport}},

	{ActionStopRun, ActionProps{Object: ObjectSession}},
	{ActionInterruptRun, ActionProps{Object: ObjectSession}},
	{ActionTerminateRun, ActionProps{Object: ObjectSession}},
	{ActionDeliverUserMessage, ActionProps{Object: ObjectSession}},
	{ActionEndSession, ActionProps{Object: ObjectSession}},
	{ActionHoldOnTrain, ActionProps{TrainOperation: true, Object: ObjectUnit}},
	{ActionReleaseOnTrain, ActionProps{TrainOperation: true, Object: ObjectUnit}},
	{ActionUpdateHandedUnit, ActionProps{TrainOperation: true, Object: ObjectUnit}},
	{ActionUnboardForCancel, ActionProps{TrainOperation: true, Object: ObjectUnit}},
	{ActionPauseProjectOnTrain, ActionProps{TrainOperation: true, Object: ObjectProject}},
	{ActionResumeProjectOnTrain, ActionProps{TrainOperation: true, Object: ObjectProject}},
	{ActionSetTrainParams, ActionProps{TrainOperation: true, Object: ObjectProject}},
	{ActionDeliverToProject, ActionProps{Object: ObjectReport}},
	{ActionUpdateRemoteRefs, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectTargetBranch}},
	{ActionFetchTargetBranch, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionComputeChangeSize, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionCheckWorkBranch, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionCleanUpBranchAndWorktree, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionOpenTaskIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectTask}},
	{ActionReopenUnitIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionReopenTaskIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectTask}},
	{ActionCloseUnitIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionCloseTaskIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectTask}},
	{ActionLinkUnitIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionUnlinkUnitIssue, ActionProps{NeedsPlatform: true, RetriesByCause: true, Object: ObjectUnit}},
	{ActionCreateProjectSandbox, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionResumeProjectSandbox, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionSuspendProjectSandbox, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionRebuildProjectSandbox, ActionProps{NeedsSandbox: true, RetriesByCause: true, Object: ObjectProject}},
	{ActionCheckCredentials, ActionProps{Object: ObjectProject}},
	{ActionSetObservation, ActionProps{Object: ObjectProject}},
}

var (
	actionKinds = func() []ActionKind {
		ks := make([]ActionKind, len(actionTable))
		for i, row := range actionTable {
			ks[i] = row.kind
		}
		return ks
	}()
	actionProps = func() map[ActionKind]ActionProps {
		m := make(map[ActionKind]ActionProps, len(actionTable))
		for _, row := range actionTable {
			m[row.kind] = row.props
		}
		return m
	}()
)

// Valid reports whether k is one of the constants.
func (k ActionKind) Valid() bool { _, ok := actionProps[k]; return ok }

// String returns the text of k.
func (k ActionKind) String() string { return string(k) }

// Values returns every action kind in declaration order.
func (ActionKind) Values() []ActionKind { return slices.Clone(actionKinds) }

// Props returns the properties of k, or the zero ActionProps when k is not
// valid.
func (k ActionKind) Props() ActionProps { return actionProps[k] }

// ParseActionKind accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseActionKind(s string) (ActionKind, error) {
	return parseEnum("action kind", actionKinds, s)
}

// Action is one action the engine records in its transaction and the
// executor carries out after the commit.
type Action struct {
	Kind ActionKind
	// Project is the project the action belongs to. It is empty only for an
	// action of the service-level line, on a session or the service
	// (design-flow "提出停住的运行").
	Project ids.ProjectID
	// Object is the object the action is about; its kind is Kind's Object.
	Object ObjectRef
	// Key is the idempotency key; actions with the same key take effect at
	// most once (design-flow "错误与失败语义").
	Key ids.IdempotencyKey
	// For names what the action is for, such as a submission, a plan version
	// or a report number; empty when the kind needs none.
	For string
	// Payload holds the kind's arguments, encoded and decoded by the unit that
	// owns the kind: empty, or one JSON value.
	Payload json.RawMessage
}

// Validate returns ErrInvalid, naming the field, when Kind is not valid;
// when Project is not canonical identifier text, or is empty for an object
// other than a session or the service; when Object fails ObjectRef.Validate
// or its kind is not Kind's Object; when Key fails ids.ParseKey; or when
// Payload is set and is not one JSON value.
func (a Action) Validate() error {
	if !a.Kind.Valid() {
		return invalid("action kind %q", a.Kind)
	}
	if err := a.Object.Validate(); err != nil {
		return err
	}
	if want := a.Kind.Props().Object; a.Object.Kind != want {
		return invalid("object kind %q for action %s, want %q", a.Object.Kind, a.Kind, want)
	}
	switch {
	case a.Project != "":
		if _, err := ids.Parse[ids.ProjectID](string(a.Project)); err != nil {
			return invalid("project: %v", err)
		}
	case !a.Object.Kind.serviceLevel():
		return invalid("project missing for action %s", a.Kind)
	}
	if _, err := ids.ParseKey(string(a.Key)); err != nil {
		return invalid("key: %v", err)
	}
	if len(a.Payload) > 0 && !json.Valid(a.Payload) {
		return invalid("payload of action %s is not JSON", a.Kind)
	}
	return nil
}

// Ref returns the reference to a.
func (a Action) Ref() ActionRef {
	return ActionRef{Kind: a.Kind, Key: a.Key, Object: a.Object}
}

// ActionRef names a recorded action by its kind, key and object.
type ActionRef struct {
	Kind   ActionKind
	Key    ids.IdempotencyKey
	Object ObjectRef
}

// ActionStatus is how one execution of an action ended, as the row 动作的结果
// of design-flow "输入的清单" names the outcomes.
type ActionStatus string

// The action statuses.
const (
	// StatusDone means the action took effect.
	StatusDone ActionStatus = "done"
	// StatusFailed means the action failed and is retried.
	StatusFailed ActionStatus = "failed"
	// StatusRetryLimit means the action failed and reached its retry limit.
	StatusRetryLimit ActionStatus = "retry-limit"
	// StatusNotExecuted means the pre-execution re-check found the action no
	// longer due, so it was not executed.
	StatusNotExecuted ActionStatus = "not-executed"
	// StatusNoSandboxPlace means a session or script step did not start for
	// lack of a sandbox place.
	StatusNoSandboxPlace ActionStatus = "no-sandbox-place"
	// StatusSandboxBackendUnreachable means a session, script step or sandbox
	// operation did not start because the sandbox backend was unreachable.
	StatusSandboxBackendUnreachable ActionStatus = "sandbox-backend-unreachable"
	// StatusCredentialsMissing means a session did not start because a
	// credential could not be obtained.
	StatusCredentialsMissing ActionStatus = "credentials-missing"
	// StatusStartUnknown means a start was sent and its result is unknown.
	StatusStartUnknown ActionStatus = "start-unknown"
)

var actionStatuses = []ActionStatus{
	StatusDone, StatusFailed, StatusRetryLimit, StatusNotExecuted,
	StatusNoSandboxPlace, StatusSandboxBackendUnreachable,
	StatusCredentialsMissing, StatusStartUnknown,
}

// Valid reports whether s is one of the constants.
func (s ActionStatus) Valid() bool { return slices.Contains(actionStatuses, s) }

// String returns the text of s.
func (s ActionStatus) String() string { return string(s) }

// Values returns every action status in declaration order.
func (ActionStatus) Values() []ActionStatus { return slices.Clone(actionStatuses) }

// ParseActionStatus accepts exactly the texts of the constants; any other
// text is ErrInvalid.
func ParseActionStatus(s string) (ActionStatus, error) {
	return parseEnum("action status", actionStatuses, s)
}

// ActionOutcome is what one execution of an action returns; the engine reads
// it back as an action-result input.
type ActionOutcome struct {
	Status ActionStatus
	// Detail is the error or reason in words, empty for StatusDone.
	Detail string
	// Data holds the kind's result, encoded and decoded by the unit that owns
	// the kind: empty, or one JSON value.
	Data json.RawMessage `json:",omitempty"`
	// RetryAt is the earliest time to try again that the provider gave, such
	// as the end of a platform rate limit; zero when it gave none.
	RetryAt time.Time
	// Cause is the shared marker of design-reconcile "停滞的清单" that the
	// failure falls under, empty when it has none.
	Cause string
	// Uncounted says a StatusFailed execution does not count toward the retry
	// limit, as a step lost before it ever confirmed its start, which is
	// redone under a new execution key (design-flow "错误与失败语义"); false
	// for every other status.
	Uncounted bool
	// NothingStarted says a StatusFailed execution ended before anything
	// started under its key, as a start whose materials could not be taken
	// or that agent did not start, so the next execution keeps the key
	// (design-flow "错误与失败语义"). It is false for every other status a
	// handler returns; the executor keeps it on a failure it records as
	// StatusRetryLimit.
	NothingStarted bool
}

// Handler executes the actions of one kind.
type Handler interface {
	// Kind returns the kind the handler executes.
	Kind() ActionKind
	// Recheck reports whether a is still due on s, a snapshot the executor
	// reads in its own transaction just before executing a (design-flow
	// "处理一条输入"). The executor calls it only for a kind that starts a
	// session and records StatusNotExecuted when it returns false; a handler
	// of another kind returns true. It is pure; an error is a defect.
	Recheck(s *Snapshot, a Action) (bool, error)
	// Execute carries out a once under ex.Key, the key of this execution:
	// it is unchanged when the executor executes a again after a crash or a
	// failure that started nothing, and replaced once any other failure of a
	// is recorded (design-flow "错误与失败语义"), so the handler's steps
	// resume after a crash and run afresh after a failure. ctx carries the
	// tenant. An action failure is reported in the outcome's Status; a
	// returned error is a defect of the handler.
	Execute(ctx context.Context, a Action, ex Execution) (ActionOutcome, error)
}

// Execution describes one execution of an action for its handler.
type Execution struct {
	// Key is the key of the execution.
	Key string
	// Resend reports that the execution resends one whose end is not known:
	// one under way at a crash or one whose start is unknown. Its downstream
	// call may already have happened under Key.
	Resend bool
	// Attempt numbers the execution among those begun of the action, from
	// 1, resends included, so that it differs on every execution under Key.
	Attempt int
}

// Handlers maps each action kind to its handler. The zero value is empty and
// ready to use. Add is not safe for concurrent use; once the handlers are
// added, Lookup and Missing are.
type Handlers struct {
	byKind map[ActionKind]Handler
}

// Add registers h for h.Kind(). It returns ErrInvalid for a nil handler or an
// invalid kind, and ErrDuplicate when the kind already has a handler.
func (hs *Handlers) Add(h Handler) error {
	if h == nil {
		return invalid("nil handler")
	}
	k := h.Kind()
	if !k.Valid() {
		return invalid("handler for action kind %q", k)
	}
	if _, ok := hs.byKind[k]; ok {
		return duplicate("handler for action kind %s", k)
	}
	if hs.byKind == nil {
		hs.byKind = make(map[ActionKind]Handler)
	}
	hs.byKind[k] = h
	return nil
}

// Lookup returns the handler of k and whether there is one.
func (hs *Handlers) Lookup(k ActionKind) (Handler, bool) {
	h, ok := hs.byKind[k]
	return h, ok
}

// Missing returns the action kinds without a handler, in declaration order.
func (hs *Handlers) Missing() []ActionKind {
	var missing []ActionKind
	for _, k := range actionKinds {
		if _, ok := hs.byKind[k]; !ok {
			missing = append(missing, k)
		}
	}
	return missing
}
