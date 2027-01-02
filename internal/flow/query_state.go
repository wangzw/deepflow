package flow

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ItemView is the current state of one task or unit (design-flow "给
// `intake`、`dashboard` 和 `reconcile` 的查询", the bullets on each item's
// state and on each waiting unit; "现状的构成").
type ItemView struct {
	// Object names the item; its kind is ObjectTask or ObjectUnit.
	Object ObjectRef
	Kind   ItemKind
	// Task is the task a unit belongs to; it is empty for a task.
	Task ids.ItemID
	// UnitState is set for a unit and TaskState for a task; the other is
	// empty.
	UnitState UnitState
	TaskState TaskState
	// Since is when the item entered its current state.
	Since time.Time
	// Run is the state of the run on a unit; it is empty for a task.
	Run RunState
	// Advancing is the item's advancing action not yet done, nil when there
	// is none.
	Advancing *ActionRef
	// Holds are the item's holds, each with the time it was registered.
	Holds []HoldView
	// Waits lists each thing the item waits for, one record per thing.
	Waits []WaitRecord
	// Behind lists the items ahead of this one in the order of starting units
	// or in its architect's queue.
	Behind []ids.ItemID
	// HoldOrPause is true when a hold on the item, the user's pause of its
	// task or the user's pause of its project applies.
	HoldOrPause bool
	// NextLook is the time an engineer set to look at the unit again, nil when
	// none is pending (design-flow "到点恢复").
	NextLook *time.Time
}

// HoldView is one hold on a unit or a task (design-flow "停下来的办法";
// "现状的构成", rows 单元上的搁置 and 任务上的搁置).
type HoldView struct {
	Reason HoldReason
	// At is when the hold was registered.
	At time.Time
	// ForReport is true when the hold was registered for handling a report of
	// the merge train, and FromReReview when a re-review's return registered
	// it; both are false for the reasons other than HoldAwaitingArchitect,
	// HoldIterationLimit and HoldAwaitingPending.
	ForReport, FromReReview bool
	// Counterpart is the item the hold names, nil when it names none.
	Counterpart *ids.ItemID
}

// WaitRecord is one thing an item or a session waits for, a row of
// design-reconcile "条目在等什么的对照表": Edge is its column 指向, and Cause,
// when set, the end class the row reaches in the groups 可以一直等 and
// 已经是异常 of "终点的类别". reconcile derives every other class.
type WaitRecord struct {
	Edge WaitEdge
	// Counterpart identifies what the edge points to: the item, session, run,
	// action (its idempotency key), train entry or merge segment, or for
	// EdgeUserReply the pending item. It is empty for EdgeInstant, EdgeQuota
	// and EdgeNone.
	Counterpart string
	// Since is when the wait began.
	Since time.Time
	Cause WaitCause
	// Dependency names the dependency or wait of the ledger an EdgeItem record
	// comes from, nil for every other record.
	Dependency *DependencyRef
	// Detail is a short text for display; it may be empty.
	Detail string
}

// edgeCauses holds, for each edge that ends a wait, the causes it can end in:
// the column 终点类别 of design-reconcile "条目在等什么的对照表". EdgeNone also
// ends a wait with nothing left to wait for, which has no cause.
var edgeCauses = map[WaitEdge][]WaitCause{
	EdgeUserReply: {CausePendingMatterReply},
	EdgeInstant:   {CauseResumeAt},
	EdgeQuota:     {CauseEngineerQuota, CauseCheckCapacity},
	EdgeNone: {
		CauseHoldWithoutCounterpart, CauseUserPause, CauseStopDispatch, CauseTargetBranchFault,
		CauseEngineStallRecord,
	},
}

// Validate returns nil when w is well formed: a known edge; a Counterpart
// exactly on the edges that point to an object, an item, session, run or
// pending item in the form of its identifier and an action as an idempotency
// key; a start time; a Cause only on the edges that end a wait, always on
// EdgeUserReply, EdgeInstant and EdgeQuota, and only a cause that edge ends
// in; a Dependency only on EdgeItem, well formed and naming w's counterpart.
// Otherwise it returns ErrInvalidRequest naming the field.
func (w WaitRecord) Validate() error {
	if !w.Edge.Valid() {
		return invalid("wait: edge: unknown %q", w.Edge)
	}
	if err := w.validCounterpart(); err != nil {
		return err
	}
	if w.Since.IsZero() {
		return invalid("wait: since: required")
	}
	causes, ends := edgeCauses[w.Edge]
	switch {
	case w.Cause != "" && !w.Cause.Valid():
		return invalid("wait: cause: unknown %q", w.Cause)
	case w.Cause != "" && !slices.Contains(causes, w.Cause):
		return invalid("wait: cause: the edge %s does not end in %s", w.Edge, w.Cause)
	case w.Cause == "" && ends && w.Edge != EdgeNone:
		return invalid("wait: cause: required on the edge %s", w.Edge)
	}
	if w.Dependency == nil {
		return nil
	}
	if w.Edge != EdgeItem {
		return invalid("wait: dependency: only on the edge %s", EdgeItem)
	}
	if err := w.Dependency.Validate(); err != nil {
		return err
	}
	if string(w.Dependency.Counterpart) != w.Counterpart {
		return invalid("wait: dependency: counterpart %s differs from the wait's %s", w.Dependency.Counterpart, w.Counterpart)
	}
	return nil
}

func (w WaitRecord) validCounterpart() error {
	var err error
	switch w.Edge {
	case EdgeInstant, EdgeQuota, EdgeNone:
		if w.Counterpart != "" {
			return invalid("wait: counterpart: the edge %s points to no object", w.Edge)
		}
		return nil
	case EdgeItem:
		_, err = ids.Parse[ids.ItemID](w.Counterpart)
	case EdgeSession:
		_, err = ids.Parse[ids.SessionID](w.Counterpart)
	case EdgeRun:
		_, err = ids.Parse[ids.RunID](w.Counterpart)
	case EdgeUserReply:
		_, err = ids.Parse[ids.PendingID](w.Counterpart)
	case EdgeAction:
		_, err = ids.ParseKey(w.Counterpart)
	default:
		return required("wait: counterpart", w.Counterpart)
	}
	if err != nil {
		return fmt.Errorf("%w: wait: counterpart: %w", ErrInvalidRequest, err)
	}
	return nil
}

// ActionRef names an action by its idempotency key and the engine's name of
// its kind.
type ActionRef struct {
	Key  ids.IdempotencyKey
	Kind string
}

// ActionRecord is the record of one engine action, done ones still within
// their retention included (design-flow "核心数据结构", row 动作记录; "给
// `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on action records).
// The six properties at the end say what executing the action uses, the rows
// of design-reconcile "运行和动作".
type ActionRecord struct {
	Key ids.IdempotencyKey
	// Kind is the engine's stable name of the action's kind.
	Kind string
	// Project is empty for an action of the service level.
	Project ids.ProjectID
	// Object is the object the action is for.
	Object ObjectRef
	// For names what the action concerns besides its object, such as a
	// submission, a plan version or a report; it may be empty.
	For        string
	RecordedAt time.Time
	// Step names the script step of the action while that step executes; it
	// is empty before and after, and for an action that runs no script step.
	Step string
	// Run is the run the action started, empty when it started none.
	Run ids.RunID
	// Attempts is how many times the action has been tried.
	Attempts int
	// Retrying is true while the action is retried after failing;
	// FirstFailureAt is then the first of the consecutive failures.
	Retrying       bool
	FirstFailureAt *time.Time
	// LastError is the detail of the latest outcome as the executor keeps it,
	// one line of at most 512 bytes. Handlers write it as the class of the
	// failure, with no host path, no text of speed or the driver and no
	// credential.
	LastError string
	// Cause is the shared marker of design-reconcile "停滞的清单" the failure
	// falls under, empty when it falls under none.
	Cause string
	// AtRetryLimit is true when the action was retried to its limit and a
	// stall record was written.
	AtRetryLimit bool
	// DoneAt is when the action was done, nil while it is not.
	DoneAt *time.Time
	// Advancing is true for an advancing action; StartsSession when it starts
	// or resumes a session; NeedsPlatform when it reaches the code hosting
	// platform; NeedsSandbox when it uses a sandbox; HandsToTrain when it hands
	// work to train; CountsRetries when its retries count towards its limit.
	Advancing, StartsSession, NeedsPlatform, NeedsSandbox, HandsToTrain, CountsRetries bool
}

// ActionPage is one page of action records.
type ActionPage struct {
	Actions []ActionRecord
	// Next is the cursor of the next page, empty on the last page.
	Next string
}

// StallRecord is one stall record: a situation the engine cannot get past,
// deferred inputs included (design-flow "核心数据结构", row 停滞记录; "给
// `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on stall records).
type StallRecord struct {
	// ID identifies the record.
	ID   string
	Kind StallKind
	// Project is empty for a record of the service level.
	Project ids.ProjectID
	// Object is the object the record is about.
	Object ObjectRef
	// Run and Session are the run and the session the record is about, each
	// empty when it is about none.
	Run     ids.RunID
	Session ids.SessionID
	// Since is when the record was written.
	Since time.Time
	// StopsDispatch is true when the record is a reason why the project stops
	// dispatch; Reason is then that reason, and empty otherwise.
	StopsDispatch bool
	Reason        DispatchStopReason
	// Affected are the items a deferred input concerns, empty when the engine
	// cannot tell them (design-reconcile "停滞的清单").
	Affected []ObjectRef
	// Deferred describes the input of a StallDeferredInput record, nil for
	// every other kind.
	Deferred *DeferredInput
	// Detail is a short text for display; it may be empty.
	Detail string
}

// DeferredInput is an input whose handling failed repeatedly and that the
// engine put aside to retry later (design-flow "处理一条输入").
type DeferredInput struct {
	Source InputSource
	// Input identifies the input within its source.
	Input string
	// Attempts is how many times handling the input has been tried.
	Attempts int
	// RetryAt is when the engine tries the input again.
	RetryAt time.Time
}

// ProjectView is the state of one registered project (design-flow "给
// `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on each project's
// policy, pauses and stops of dispatch; "核心数据结构", rows 项目的暂停 and
// 停止派发).
type ProjectView struct {
	Project ids.ProjectID
	Policy  Policy
	// Pauses are the user's pauses of the project in the order they began;
	// only the last one may still be open.
	Pauses []Period
	// DispatchStops are the project's stops of dispatch, current and ended.
	DispatchStops []DispatchStopView
	// RunningEngineers is the number of engineer runs that count against the
	// policy's concurrent engineer runs, those of priority units included.
	RunningEngineers int
	// Unmeetable are the dependencies and waits that will never be met, that
	// the engine queued for an architect and on which it has not concluded
	// (design-reconcile "不会满足的依赖怎样对上 architect 的队列").
	Unmeetable []UnmeetableView
}

// Period is a span of time; End is nil while it lasts.
type Period struct {
	Start time.Time
	End   *time.Time
}

// DispatchStopView is one reason why a project stops dispatch and its span
// (design-flow "停下来的办法").
type DispatchStopView struct {
	Reason DispatchStopReason
	Since  time.Time
	// End is nil while the stop lasts.
	End *time.Time
	// RetryAt is when the engine tries to dispatch again, nil when it waits
	// for a report instead.
	RetryAt *time.Time
}

// UnmeetableView is one dependency or wait that will never be met and awaits
// an architect's conclusion; Since is when the engine queued it.
type UnmeetableView struct {
	Ref   DependencyRef
	Since time.Time
}

// Validate returns nil when v is well formed: a project identifier; a policy
// that passes Policy.Validate; pauses that each start, end no earlier than
// they start and start no earlier than the previous one ended, only the last
// one open; dispatch stops of known reasons that each start and end no
// earlier than they start; a running engineer count not below 0; and
// unmeetable dependencies and waits that are well formed, of the project and
// timed. Otherwise it returns ErrInvalidRequest naming the field.
func (v ProjectView) Validate() error {
	if err := validID("project", v.Project); err != nil {
		return err
	}
	if err := v.Policy.Validate(); err != nil {
		return err
	}
	for i, p := range v.Pauses {
		if p.Start.IsZero() {
			return invalid("pauses[%d]: start: required", i)
		}
		if p.End != nil && p.End.Before(p.Start) {
			return invalid("pauses[%d]: end: before the start", i)
		}
		if i == 0 {
			continue
		}
		if prev := v.Pauses[i-1]; prev.End == nil {
			return invalid("pauses[%d]: end: only the last pause may be open", i-1)
		} else if p.Start.Before(*prev.End) {
			return invalid("pauses[%d]: start: before the previous pause ended", i)
		}
	}
	for i, s := range v.DispatchStops {
		switch {
		case !s.Reason.Valid():
			return invalid("dispatch stops[%d]: reason: unknown %q", i, s.Reason)
		case s.Since.IsZero():
			return invalid("dispatch stops[%d]: since: required", i)
		case s.End != nil && s.End.Before(s.Since):
			return invalid("dispatch stops[%d]: end: before the start", i)
		}
	}
	if v.RunningEngineers < 0 {
		return invalid("running engineers: %d is negative", v.RunningEngineers)
	}
	for i, u := range v.Unmeetable {
		if err := u.Ref.Validate(); err != nil {
			return err
		}
		if u.Ref.Project != v.Project {
			return invalid("unmeetable[%d]: project: %s is not the view's", i, u.Ref.Project)
		}
		if u.Since.IsZero() {
			return invalid("unmeetable[%d]: since: required", i)
		}
	}
	return nil
}

// Positions are how far the engine has processed each of its input sources
// (design-flow "核心数据结构", row 处理位置).
type Positions struct {
	// Projects holds each project's position in each source, the external
	// changes included; a project missing from the map has processed nothing.
	Projects map[ids.ProjectID]map[InputSource]uint64
	// Assistant is the service level's position in agent's changes of the
	// assistant sessions.
	Assistant uint64
}

// SessionWait is what one session the engine manages waits for: its run or
// the action starting or resuming it, or else the held-back entries of its
// queue, the project's pause, the stops of dispatch and its stall record
// (design-reconcile "项目一级和会话的队列").
type SessionWait struct {
	Session ids.SessionID
	// Owner is the object the session works for.
	Owner ObjectRef
	Waits []WaitRecord
}

// ItemQuery selects items for StateQueries.Items. Empty Project and Items
// select every project and every item; Open keeps only the items that have
// not ended.
type ItemQuery struct {
	Project ids.ProjectID
	Items   []ids.ItemID
	Open    bool
}

// Validate returns nil when q's Project is empty or an identifier and its
// Items are identifiers, none named twice; otherwise ErrInvalidRequest naming
// the field.
func (q ItemQuery) Validate() error {
	if err := validIDIfSet("project", q.Project); err != nil {
		return err
	}
	for i, item := range q.Items {
		if err := validID("items", item); err != nil {
			return err
		}
		if slices.Contains(q.Items[:i], item) {
			return invalid("items: %s named more than once", item)
		}
	}
	return nil
}

// ActionQuery selects action records for StateQueries.Actions. Empty Project
// and nil Object select every project and every object; Open keeps only the
// actions not yet done.
type ActionQuery struct {
	Project ids.ProjectID
	Object  *ObjectRef
	Open    bool
	// Cursor is the Next of an earlier page of the same query, empty for the
	// first page.
	Cursor string
	// Limit is the page size, positive and below the largest int.
	Limit int
}

// Validate returns nil when q's Project is empty or an identifier, its Object
// is nil or of a known kind and its Limit is positive and below the largest
// int, so that one more than it is a valid int; otherwise ErrInvalidRequest
// naming the field. Only Actions can tell a cursor it did not give out.
func (q ActionQuery) Validate() error {
	if err := validIDIfSet("project", q.Project); err != nil {
		return err
	}
	if q.Object != nil && !q.Object.Kind.Valid() {
		return invalid("object: unknown kind %q", q.Object.Kind)
	}
	if q.Limit < 1 || q.Limit == math.MaxInt {
		return invalid("limit: %d is not between 1 and %d", q.Limit, math.MaxInt-1)
	}
	return nil
}

// StallQuery selects stall records for StateQueries.Stalls. An empty Project
// selects every project; ServiceLevel adds the records of the service level,
// which belong to no project.
type StallQuery struct {
	Project      ids.ProjectID
	ServiceLevel bool
}

// Validate returns nil when q's Project is empty or an identifier; otherwise
// ErrInvalidRequest naming the field.
func (q StallQuery) Validate() error { return validIDIfSet("project", q.Project) }

// StateQueries reads the engine's current state (design-flow "给 `intake`、
// `dashboard` 和 `reconcile` 的查询").
//
// Each method runs in the caller's transaction tx, a write transaction
// included, or in a read-only transaction of its own when tx is nil (package
// dbtx), and fails as a whole. An empty project argument means every project
// and a project that is not registered selects nothing; a malformed project,
// or a query that fails its Validate, is ErrInvalidRequest.
type StateQueries interface {
	// Items returns the state of the tasks and units q selects.
	Items(ctx context.Context, tx *gorm.DB, q ItemQuery) ([]ItemView, error)
	// Actions returns one page of the action records q selects, oldest first;
	// a cursor that no earlier page returned is ErrInvalidRequest.
	Actions(ctx context.Context, tx *gorm.DB, q ActionQuery) (ActionPage, error)
	// Stalls returns the stall records q selects.
	Stalls(ctx context.Context, tx *gorm.DB, q StallQuery) ([]StallRecord, error)
	// Projects returns the state of project, or of every registered project.
	Projects(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ProjectView, error)
	// Positions returns the processing positions of every project and of the
	// service level.
	Positions(ctx context.Context, tx *gorm.DB) (Positions, error)
	// Queues returns the queues and mailboxes of the sessions of project, its
	// dispatcher queue and its plan batches.
	Queues(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (QueueView, error)
	// SessionWaits returns what each session the engine manages in project
	// waits for.
	SessionWaits(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]SessionWait, error)
	// AssistantPolicy returns the assistant policy of project, which must be
	// given: an empty one is ErrInvalidRequest and one not registered
	// ErrUnknownProject. The global assistant's policy is host's setting.
	AssistantPolicy(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (AssistantPolicy, error)
}
