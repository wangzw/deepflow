package reconcile

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Snapshot is everything the judging core reads: a plain value taken for one
// tenant in one read-only transaction. Judges treat it as read-only. Every
// fact carries its project; nothing carries a tenant. A time held by value is
// never the zero time unless its field says when it may be; a time that may
// be absent is a pointer.
type Snapshot struct {
	// Now is the instant of the check, strictly after the previous successful
	// check's instant.
	Now time.Time
	// Interval is the check interval, used by the rule for a service that was not running.
	Interval time.Duration

	Flow      FlowFacts
	Ledger    LedgerFacts
	Agent     AgentFacts
	Train     TrainFacts
	External  ExternalFacts
	Sandboxes SandboxFacts

	// Periods are the excluded periods the collector read or recorded; the
	// implementation of Elapsed is built from them.
	Periods []Period
	// Limits are the time limits per project and the service default.
	Limits LimitSet
	// Unprocessed lists, per project, the items and the train entries whose
	// ledger, agent or train changes lie after the engine's processing
	// position, each under its own Object: an entry is listed as the entry,
	// not as its unit.
	Unprocessed map[ids.ProjectID][]Object
}

// LimitSet holds the limits of every project and the service default.
type LimitSet struct {
	Default  Limits
	Projects map[ids.ProjectID]Limits
}

// For returns the limits of project, or the service default when the
// project has none of its own.
func (s LimitSet) For(project ids.ProjectID) Limits {
	if l, ok := s.Projects[project]; ok {
		return l
	}
	return s.Default
}

// Positions maps a project to the position up to which the engine has
// processed the changes of one source.
type Positions map[ids.ProjectID]uint64

// ProcessingPositions are the engine's read positions per change source. A
// project absent from a map has position 0.
type ProcessingPositions struct {
	Ledger   Positions
	Agent    Positions
	Train    Positions
	External Positions
}

// FlowFacts are the facts read from flow. Actions holds the actions flow
// recorded and has not done.
type FlowFacts struct {
	Items         []FlowItem
	SessionWaits  []SessionWaitFact
	Actions       []FlowAction
	QueueEntries  []QueueEntryFact
	Stalls        []StallFact
	DispatchStops []DispatchStopFact
	Pauses        []PauseFact
	Positions     ProcessingPositions
	// Limits are the policy limits of each project that sets its own.
	Limits map[ids.ProjectID]Limits
	// Unmeetable are the unmeetable dependencies and waits of flow's current
	// state: those the engine put into an architect's queue and whose
	// conclusion it still awaits.
	Unmeetable []UnmeetableFact
}

// ItemKind is the kind of an item. The zero value is ItemKindUnknown, which
// nothing produces.
type ItemKind int

// The kinds of item.
const (
	ItemKindUnknown ItemKind = iota
	ItemTask
	ItemUnit
	ItemWorkItem
)

var itemKindNames = [...]string{
	ItemKindUnknown: "unknown",
	ItemTask:        "task",
	ItemUnit:        "unit",
	ItemWorkItem:    "work-item",
}

// String returns the stable text of the kind.
func (k ItemKind) String() string { return enumName(itemKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k ItemKind) Valid() bool { return k > ItemKindUnknown && int(k) < len(itemKindNames) }

// FlowItem is an item as flow sees it.
type FlowItem struct {
	Object Object
	Kind   ItemKind
	// OnTrain reports whether the item is a unit in 在合并列车上 or 处理上车问题
	// (design-flow "现状的构成").
	OnTrain bool
	// State is the text of the state, for display.
	State string
	// Since is the time the item entered its current state.
	Since time.Time
	// Waits are the waits that flow records for the item. DirectWaits derives
	// the direct waits of the item from them and from other facts.
	Waits []WaitFact
	// HoldOrPause reports whether a hold or a pause applies to the item.
	HoldOrPause bool
}

// SessionWaitFact is the waits that flow records for a session. DirectWaits
// derives the direct waits of the session from them and from other facts.
// Waits name the action not done that starts or resumes the session, which
// no other fact ties to the session.
type SessionWaitFact struct {
	// Object is an object of kind ObjectSession.
	Object Object
	Waits  []WaitFact
}

// FlowAction is an engine action.
type FlowAction struct {
	ID string
	// HandsToTrain reports whether the action is in the group 交给 `train` of
	// design-reconcile "运行和动作": 交来单元, 答复报告, 为返工下车 or 为等待下车.
	HandsToTrain bool
	// AtRetryLimit reports whether the action was retried up to its limit and
	// flow recorded a stall record for it (design-reconcile "停滞的清单", row
	// 引擎的动作没有做).
	AtRetryLimit bool
	Item         Object
	CreatedAt    time.Time
	// StartsSession reports whether the action starts or resumes a session.
	StartsSession bool
	NeedsPlatform bool
	NeedsSandbox  bool
	// Running is the step or run the action is in, empty when none.
	Running string
	// Retrying reports whether the action is retrying; FirstFailureAt is
	// then the time of the first failure.
	Retrying       bool
	FirstFailureAt time.Time
	LastError      string
	// Cause is the cause key the action is blocked by, nil when none.
	Cause *CauseKey
	// CountsRetries reports whether retries of the action are counted.
	CountsRetries bool
}

// QueueEntryFact is an entry in the queue of an architect session.
type QueueEntryFact struct {
	Object  Object
	Session ids.SessionID
	// Item is the unit the entry concerns, read in the project of Object;
	// empty when the entry concerns no unit, such as a question from another
	// architect, and such an entry is a wait of no item.
	Item ids.ItemID
	// Origin says where the entry came from, as text.
	Origin string
	// Answers is the dependency or wait the entry is about, as flow's queue
	// names it; the zero DependencyRef when the entry names none.
	Answers DependencyRef
	Since   time.Time
}

// StallFact is a stall record of the engine. Key is built by the adapter
// (stall-<kind>:<object> or one of the dispatch-stopping shared markers).
type StallFact struct {
	Key           CauseKey
	Object        Object
	Since         time.Time
	StopsDispatch bool
	Affected      []Affected
	// DeferredInput reports whether flow's record is of a deferred input;
	// Affected then lists the items the input concerns, as flow names them.
	DeferredInput bool
}

// DispatchStopFact is a stop of dispatch.
type DispatchStopFact struct {
	Project ids.ProjectID
	// Reason is the shared marker that stops dispatch.
	Reason CauseKey
	Since  time.Time
	// End is nil while the stop lasts.
	End *time.Time
}

// PauseFact is a pause of a project by the user.
type PauseFact struct {
	// Project is never empty.
	Project ids.ProjectID
	Since   time.Time
	// End is nil while the pause lasts.
	End *time.Time
}

// LedgerFacts are the facts read from the ledger.
type LedgerFacts struct {
	// Open are the open tasks, units and work items.
	Open         []OpenItemFact
	Dependencies []DependencyFact
	Holds        []HoldFact
	Pending      []PendingFact
}

// OpenItemFact is an open task, unit or work item.
type OpenItemFact struct {
	Object Object
	State  string
	Since  time.Time
	// Type is the item's kind, from the ledger.
	Type ItemKind
}

// DependencyValue is the value of a dependency or wait. The zero value is
// DependencyUnknown, which nothing produces.
type DependencyValue int

// The values of a dependency or wait.
const (
	DependencyUnknown DependencyValue = iota
	Met
	NotMet
	NeverMet
)

var dependencyValueNames = [...]string{
	DependencyUnknown: "unknown",
	Met:               "met",
	NotMet:            "not-met",
	NeverMet:          "never-met",
}

// String returns the stable text of the value.
func (v DependencyValue) String() string { return enumName(dependencyValueNames[:], int(v)) }

// Valid reports whether v is a value other than the zero value.
func (v DependencyValue) Valid() bool {
	return v > DependencyUnknown && int(v) < len(dependencyValueNames)
}

// DependencyFact is a dependency or wait of an item.
type DependencyFact struct {
	Project ids.ProjectID
	From    ids.ItemID
	// To is the item depended on, the zero value when the dependency
	// refers to something else, named by Ref.
	To    ids.ItemID
	Ref   string
	Value DependencyValue
	Since time.Time
}

// HoldFact is a hold on an item.
type HoldFact struct {
	// Project is the project of the item, never empty.
	Project ids.ProjectID
	Item    ids.ItemID
	// Counterpart is the item the hold names, nil when it names none.
	Counterpart *ids.ItemID
	At          time.Time
	// ReleasedAt is nil while the hold lasts.
	ReleasedAt *time.Time
}

// PendingFact is a pending item for the user.
type PendingFact struct {
	Project ids.ProjectID
	ID      ids.PendingID
	// Items are the items the pending item concerns.
	Items []ids.ItemID
	// Unanswered means the pending item was neither answered nor withdrawn.
	Unanswered bool
	// Since is the time the pending item was raised, from the ledger.
	Since time.Time
	// Credential is the name of the credential that a pending item on the
	// project concerns (design-ledger "决策和待定事项", row 对象), empty
	// otherwise.
	Credential string
}

// AgentFacts are the facts read from agent.
type AgentFacts struct {
	Sessions []SessionFact
	Runs     []RunFact
}

// SessionFact is an agent session.
type SessionFact struct {
	Object Object
	// Kind is the kind of the session, as text.
	Kind  string
	Owner Object
	State string
	// EndedAt is nil while the session has not ended.
	EndedAt *time.Time
	Sandbox ids.SandboxID
}

// RunFact is a run in progress.
type RunFact struct {
	ID        ids.RunID
	Project   ids.ProjectID
	Session   ids.SessionID
	StartedAt time.Time
	// LastOutputAt is nil when the run has produced no output.
	LastOutputAt *time.Time
	// StopSentAt is nil when the run was not told to stop.
	StopSentAt *time.Time
}

// TrainFacts are the facts read from the merge train.
type TrainFacts struct {
	// Entries holds the entries that have not ended, an ended entry while a
	// step of it still runs, its Waits then naming that action, and for each
	// unit the entry of it that ended last. State tells the ended ones apart.
	Entries  []TrainEntryFact
	Segments []SegmentFact
	Blocked  []BlockedActionFact
	// BranchFaults are the periods in which a target branch was unavailable.
	BranchFaults []BranchFaultFact
}

// TrainEntryFact is an entry of the merge train.
type TrainEntryFact struct {
	Object Object
	// Unit is the unit the entry was handed in for (design-train "给 `flow`
	// 的操作", 交来单元).
	Unit ids.ItemID
	// Branch is the opaque name of the target branch handed in with the unit
	// (design-train "给 `flow` 的操作"), named as in BranchFaultFact.Branch and
	// in the ID of a branch-scoped Period.
	Branch string
	// State is the entry's state (design-train "状态一览").
	State EntryState
	// Since is the time the entry entered its current state.
	Since  time.Time
	Urgent bool
	// Behind is the unit the entry is queued behind, the zero value when none.
	Behind ids.ItemID
	Held   bool
	HeldAt *time.Time
	// Waits are the waits that train records for the entry. DirectWaits derives
	// the direct waits of the entry from them and from other facts.
	Waits []WaitFact
}

// SegmentFact is a merge segment.
type SegmentFact struct {
	Object Object
	// Entry is the train entry the segment belongs to (design-train "只读的状态":
	// an entry lists all its segments).
	Entry Object
	// State is the segment's state (design-train "状态一览").
	State SegmentState
	// Waits are the waits that train records for the segment. DirectWaits
	// derives the direct waits of the segment from them and from other facts.
	Waits []WaitFact
	// CheckStartedAt is nil until the check starts.
	CheckStartedAt *time.Time
	// BuildDurations are the durations of the project's past segment builds,
	// from which the usual duration is taken. A project's history is carried on
	// one of its segments only.
	BuildDurations []time.Duration
	// CheckDurations are the durations of the project's past segment checks,
	// from which the usual duration of a check is taken. A project's history is
	// carried on one of its segments only.
	CheckDurations []time.Duration
}

// BlockedActionFact is an action of the train that is blocked.
type BlockedActionFact struct {
	Entry Object
	// ID is the opaque reference of the action, the argument of its
	// action-blocked key (design-reconcile "停滞的清单", row 动作受阻).
	ID string
	// NeedsPlatform reports whether the action reaches the platform
	// (design-reconcile "停滞的清单", row 动作受阻).
	NeedsPlatform bool
	// NeedsSandbox reports whether the action uses a sandbox (design-reconcile
	// "停滞的清单", row 动作受阻).
	NeedsSandbox bool
	// Step is the step of train's work the action belongs to (design-reconcile
	// "停滞的清单", row 动作受阻: the build and the landing of a segment).
	Step           BlockedStep
	FirstFailureAt time.Time
	LastError      string
	// Cause is the cause key the action is blocked by, nil when none.
	Cause *CauseKey
}

// BranchFaultFact is a period in which a target branch was unavailable.
type BranchFaultFact struct {
	Project ids.ProjectID
	// Branch is the opaque name of the target branch.
	Branch string
	Start  time.Time
	// End is nil while the fault lasts.
	End *time.Time
}

// PlatformFailure says why the last round of observation of the platform
// did not succeed. The zero value is PlatformOK.
type PlatformFailure int

// The reasons a round of observation failed.
const (
	PlatformOK PlatformFailure = iota
	PlatformUnreadable
	PlatformRateLimit
	PlatformTokenInvalid
)

var platformFailureNames = [...]string{
	PlatformOK:           "ok",
	PlatformUnreadable:   "unreadable",
	PlatformRateLimit:    "rate-limit",
	PlatformTokenInvalid: "token-invalid",
}

// String returns the stable text of the reason.
func (f PlatformFailure) String() string { return enumName(platformFailureNames[:], int(f)) }

// Valid reports whether f is one of the defined reasons.
func (f PlatformFailure) Valid() bool { return f >= PlatformOK && int(f) < len(platformFailureNames) }

// ExternalFacts are the facts read from external.
type ExternalFacts struct {
	Projects []ExternalProjectFact
}

// ExternalProjectFact is the state of the observation of one project.
type ExternalProjectFact struct {
	Project ids.ProjectID
	// LastSuccessAt is the last successful observation, nil when there was none.
	LastSuccessAt *time.Time
	// LastRoundOK reports whether the last round succeeded; Failure says why not.
	LastRoundOK bool
	Failure     PlatformFailure
	// ChangesPending reports whether external changes are waiting for the
	// engine; the judgements made on reading are deferred while it is true.
	ChangesPending bool
}

// SandboxFacts are the facts read from the sandbox backend.
type SandboxFacts struct {
	Sandboxes []SandboxFact
	// BackendReachable is false when the backend could not be reached.
	BackendReachable bool
}

// SandboxRecordState is what the records say about a sandbox. The zero
// value is SandboxRecordUnknown, which nothing produces.
type SandboxRecordState int

// The record states of a sandbox.
const (
	SandboxRecordUnknown SandboxRecordState = iota
	// SandboxRecordValid means a valid record names the sandbox.
	SandboxRecordValid
	// SandboxRecordDestroyed means the record says the sandbox was destroyed.
	SandboxRecordDestroyed
	// SandboxRecordNone means no record names the sandbox.
	SandboxRecordNone
)

var sandboxRecordStateNames = [...]string{
	SandboxRecordUnknown:   "unknown",
	SandboxRecordValid:     "valid",
	SandboxRecordDestroyed: "destroyed",
	SandboxRecordNone:      "none",
}

// String returns the stable text of the state.
func (s SandboxRecordState) String() string {
	return enumName(sandboxRecordStateNames[:], int(s))
}

// Valid reports whether s is a state other than the zero value.
func (s SandboxRecordState) Valid() bool {
	return s > SandboxRecordUnknown && int(s) < len(sandboxRecordStateNames)
}

// SandboxFact is a sandbox of the backend with what the records say of it.
type SandboxFact struct {
	ID    ids.SandboxID
	Label string
	State SandboxRecordState
	// DestroyedAt is set when State is SandboxRecordDestroyed.
	DestroyedAt *time.Time
}
