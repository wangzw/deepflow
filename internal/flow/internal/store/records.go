package store

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Object is what an action, a timer or a stall is about, or who owns a queue
// item: one of flow's object kinds (unit, task, project, report, requirement,
// session, target branch, service) and that object's identifier.
type Object struct {
	Kind string
	ID   string
}

// InputRef names one input of one source: a deferred input, or the input a
// queue item came from.
type InputRef struct {
	Source   string        `json:"source"`
	Project  ids.ProjectID `json:"project"`
	Position int64         `json:"position"`
	Identity string        `json:"identity"`
}

// DependencyRef names a dependency or a wait by its parts; dependencies have no
// identifier of their own.
type DependencyRef struct {
	Kind        string     `json:"kind"`
	Waiting     ids.ItemID `json:"waiting"`
	Counterpart ids.ItemID `json:"counterpart"`
	Until       string     `json:"until"`
	Blocks      string     `json:"blocks"`
}

// Requirement is a submitted requirement (design-flow "核心数据结构", row
// 需求). Its content does not change after it is added; whether it is done is
// not stored.
type Requirement struct {
	ID              ids.RequirementID `gorm:"primaryKey"`
	Project         ids.ProjectID     `gorm:"column:project_id"`
	Words           string
	Statement       string
	DesignDoc       string
	TargetBranch    string
	Completion      string
	Conversation    ids.ConversationID `gorm:"column:conversation_id"`
	Control         ids.IdempotencyKey
	SubmittedAt     time.Time
	WithdrawnAt     *time.Time
	WithdrawControl ids.IdempotencyKey
}

// Grant is a grant of a project, kept after it expires or is revoked. No is
// its place in the project's display order.
type Grant struct {
	// ID is the text of the grant's flow.GrantID; it is empty only on a row
	// stored before grants had identifiers.
	ID      string
	Project ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No      int64         `gorm:"primaryKey"`
	Words   string
	Scope   string
	// ExpiresAt is nil for a grant that holds until it is revoked.
	ExpiresAt *time.Time
	// Credentials are credential names, never values.
	Credentials []string `gorm:"serializer:flowjson"`
	// Source says whether the user granted it or it answers a pending item,
	// which Pending then names.
	Source        string
	Pending       ids.PendingID `gorm:"column:pending_id"`
	Control       ids.IdempotencyKey
	GrantedAt     time.Time
	RevokedAt     *time.Time
	RevokeControl ids.IdempotencyKey
}

// Directive is a directive of a project. No is its place in the project's
// display order. A deleted directive keeps its row, so its number is never
// given to another.
type Directive struct {
	// ID is the text of the directive's flow.InstructionID; it is empty only
	// on a row stored before directives had identifiers.
	ID            string
	Project       ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No            int64         `gorm:"primaryKey"`
	Words         string
	Control       ids.IdempotencyKey
	AddedAt       time.Time
	DeletedAt     *time.Time
	DeleteControl ids.IdempotencyKey
}

// Report is a cross-project report as the receiving project keeps it
// (design-flow "跨项目的报告和受理").
type Report struct {
	ID ids.ReportID `gorm:"primaryKey"`
	// Project is the receiving project.
	Project     ids.ProjectID `gorm:"column:project_id"`
	FromProject ids.ProjectID `gorm:"column:from_project_id"`
	FromTask    ids.ItemID    `gorm:"column:from_task_id"`
	// Follows is the earlier unaccepted report this one continues.
	Follows    ids.ReportID `gorm:"column:follows_id"`
	Content    string
	KnownItems json.RawMessage `gorm:"serializer:flowjson"`
	// Basis holds the decisions the report rests on.
	Basis []ids.DecisionID `gorm:"serializer:flowjson"`
	// Progress is the engine's working state of the report.
	Progress   string
	Conclusion json.RawMessage `gorm:"serializer:flowjson"`
	UserAnswer json.RawMessage `gorm:"serializer:flowjson"`
	// Completions is the number of completion notes delivered.
	Completions int
	ReceivedAt  time.Time
	UpdatedAt   time.Time `gorm:"autoUpdateTime:false"`
	WithdrawnAt *time.Time
}

// Policy is a project's policy document, flow's policy type as JSON; the merge
// train's parameters are not in it.
type Policy struct {
	Project   ids.ProjectID   `gorm:"column:project_id;primaryKey"`
	Document  json.RawMessage `gorm:"serializer:flowjson"`
	Control   ids.IdempotencyKey
	UpdatedAt time.Time `gorm:"autoUpdateTime:false"`
}

// Pause is one pause of a project by the user; EndedAt is nil while it lasts.
type Pause struct {
	Project       ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No            int64         `gorm:"primaryKey"`
	StartedAt     time.Time
	EndedAt       *time.Time
	PauseControl  ids.IdempotencyKey
	ResumeControl ids.IdempotencyKey
}

// DispatchStop is one stop of dispatching in a project for one reason
// (design-flow "停下来的办法"); EndedAt is nil while it lasts.
type DispatchStop struct {
	Project   ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No        int64         `gorm:"primaryKey"`
	Reason    string
	StartedAt time.Time
	EndedAt   *time.Time
	NextTryAt *time.Time
	// ResetAt is the reset time a rate-limit error gave.
	ResetAt *time.Time
	Detail  string
	// Trial is the object the latest retry dispatched, the zero Object
	// before the first retry; TrialAt is when it was dispatched.
	Trial   Object `gorm:"embedded;embeddedPrefix:trial_"`
	TrialAt *time.Time
}

// Position is how far a project's line, or the service line with an empty
// Project, has read one source.
type Position struct {
	Project   ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Source    string        `gorm:"primaryKey"`
	Position  int64
	UpdatedAt time.Time `gorm:"autoUpdateTime:false"`
}

// Input is one of the engine's own inputs (design-flow "核心数据结构", row
// 引擎自己的输入). Identity is the input's own identity; Kind and Identity are
// unique in the project.
type Input struct {
	Project  ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Seq      int64         `gorm:"primaryKey"`
	Kind     string
	Identity string
	Payload  json.RawMessage `gorm:"serializer:flowjson"`
	At       time.Time
}

// Stall is a stall record (design-flow "错误与失败语义"). Key is the caller's
// identity of the situation, unique among the project's present stalls; a
// cleared stall has ClearedAt.
type Stall struct {
	Project   ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No        int64         `gorm:"primaryKey"`
	Key       string
	Kind      string
	Object    Object    `gorm:"embedded;embeddedPrefix:object_"`
	Run       ids.RunID `gorm:"column:run_id"`
	Situation string
	// Deferred is the input that waits, for a deferred input; Affected are the
	// items it affects.
	Deferred       *InputRef    `gorm:"serializer:flowjson"`
	Affected       []ids.ItemID `gorm:"serializer:flowjson"`
	StopsDispatch  bool
	DispatchReason string
	Detail         string
	RecordedAt     time.Time
	ClearedAt      *time.Time
}

// ControlResult is one control and its result (design-flow "核心数据结构", row
// 控制的结果).
type ControlResult struct {
	ID           ids.IdempotencyKey `gorm:"primaryKey"`
	Project      ids.ProjectID      `gorm:"column:project_id"`
	Conversation ids.ConversationID `gorm:"column:conversation_id"`
	Words        string
	Kind         string
	Request      json.RawMessage `gorm:"serializer:flowjson"`
	Step         string
	Outcome      string
	Reason       string
	Result       json.RawMessage `gorm:"serializer:flowjson"`
	// Final says the outcome will not change.
	Final     bool
	CreatedAt time.Time `gorm:"autoCreateTime:false"`
	UpdatedAt time.Time `gorm:"autoUpdateTime:false"`
	// Position is the tenant's commit-ordered position of the latest change.
	Position int64
}

// Action is an action record (design-flow "核心数据结构", row 动作记录).
type Action struct {
	Key ids.IdempotencyKey `gorm:"primaryKey"`
	// Seq is the tenant's recording order.
	Seq     int64
	Project ids.ProjectID `gorm:"column:project_id"`
	Kind    string
	Object  Object `gorm:"embedded;embeddedPrefix:object_"`
	// Advancing marks an action that advances its object; an object has at
	// most one unfinished advancing action.
	Advancing bool
	Purpose   string
	Payload   json.RawMessage `gorm:"serializer:flowjson"`
	Status    string
	// Tries counts the recorded outcomes, Failures those that failed,
	// StartedFailures the failures after which something had started, which
	// give the execution key, and Counted those counted toward the retry
	// limit. Attempts counts the executions begun, resends included.
	Tries           int
	Failures        int
	StartedFailures int
	Counted         int
	Attempts        int
	RecordedAt      time.Time
	StartedAt       *time.Time
	NextTryAt       *time.Time
	FirstFailureAt  *time.Time
	FinishedAt      *time.Time
	LastError       string
	// Cause is the shared marker of the failure's cause.
	Cause  string
	Result json.RawMessage `gorm:"serializer:flowjson"`
}

// Timer is an entry of the timer table; Key is unique in the project.
type Timer struct {
	Project   ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Key       string        `gorm:"primaryKey"`
	Kind      string
	Object    Object `gorm:"embedded;embeddedPrefix:object_"`
	DueAt     time.Time
	Payload   json.RawMessage `gorm:"serializer:flowjson"`
	CreatedAt time.Time       `gorm:"autoCreateTime:false"`
}

// QueueItem is one thing for a session (design-flow "提问、答复、队列和信箱").
type QueueItem struct {
	Project ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No      int64         `gorm:"primaryKey"`
	// Owner is the task, unit or session the item belongs to.
	Owner Object `gorm:"embedded;embeddedPrefix:owner_"`
	// Box is the architect's queue, its mailbox, or a handover to an engineer
	// or judging session; Category is the queue class.
	Box      string
	Category string
	Kind     string
	Origin   *InputRef `gorm:"serializer:flowjson"`
	// Units are the units the item concerns.
	Units []ids.ItemID `gorm:"serializer:flowjson"`
	// AwaitQuestions and AwaitPendings are what the architect wrote the item
	// waits for.
	AwaitQuestions []string        `gorm:"serializer:flowjson"`
	AwaitPendings  []ids.PendingID `gorm:"serializer:flowjson"`
	HeldReason     string
	Dependency     *DependencyRef  `gorm:"serializer:flowjson"`
	Payload        json.RawMessage `gorm:"serializer:flowjson"`
	CreatedAt      time.Time       `gorm:"autoCreateTime:false"`
	// TakenRun is the run the item was handed to.
	TakenRun  ids.RunID `gorm:"column:taken_run_id"`
	TakenAt   *time.Time
	SettledAt *time.Time
	// Settled says how the item left: concluded, withdrawn or delivered.
	Settled string
}

// Delivery is the delivery state of one question, answer or user's words
// (design-flow "核心数据结构", row 投递状态).
type Delivery struct {
	Project ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Kind    string        `gorm:"primaryKey"`
	// Ref is agent's question id for a question or an answer, the tell
	// control's id for words.
	Ref     string        `gorm:"primaryKey"`
	Session ids.SessionID `gorm:"column:session_id"`
	Item    ids.ItemID    `gorm:"column:item_id"`
	Status  string
	// HeldFor is the plan change an answer waits for; ReleasedAt is when the
	// answering project's line released it.
	HeldFor      json.RawMessage `gorm:"serializer:flowjson"`
	ReleasedAt   *time.Time
	DeliveredRun ids.RunID `gorm:"column:delivered_run_id"`
	DeliveredAt  *time.Time
	// Reply is the answer to the words, nil until there is one.
	Reply     *Reply    `gorm:"-"`
	CreatedAt time.Time `gorm:"autoCreateTime:false"`
	UpdatedAt time.Time `gorm:"autoUpdateTime:false"`
}

// Reply answers a user's words, by the session or by the engine in its place
// as By says. Position is the tenant's commit-ordered reply position.
type Reply struct {
	Text     string
	By       string
	Run      ids.RunID
	At       time.Time
	Position int64
}

// PlanBatch is a batch of plan versions taking effect (design-flow
// "计划的生效").
type PlanBatch struct {
	Project   ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No        int64         `gorm:"primaryKey"`
	Task      ids.ItemID    `gorm:"column:task_id"`
	Run       ids.RunID     `gorm:"column:run_id"`
	Step      string
	Reasons   json.RawMessage `gorm:"serializer:flowjson"`
	Members   []BatchMember   `gorm:"-"`
	CreatedAt time.Time       `gorm:"autoCreateTime:false"`
	SettledAt *time.Time
}

// BatchMember is one unit's plan version in a batch.
type BatchMember struct {
	Unit       ids.ItemID `gorm:"column:unit_id;primaryKey"`
	Version    int
	Conclusion string
	Detail     json.RawMessage `gorm:"serializer:flowjson"`
}

// DispatchEntry is an entry of the dispatcher queue: waiting without
// StartedAt, running with StartedAt and without SettledAt, then settled. A
// project has at most one running entry.
type DispatchEntry struct {
	Project      ids.ProjectID `gorm:"column:project_id;primaryKey"`
	No           int64         `gorm:"primaryKey"`
	Kind         string
	TargetBranch string
	// Batches are the numbers of the plan batches the entry compares.
	Batches   []int64       `gorm:"serializer:flowjson"`
	Session   ids.SessionID `gorm:"column:session_id"`
	CreatedAt time.Time     `gorm:"autoCreateTime:false"`
	StartedAt *time.Time
	SettledAt *time.Time
	Outcome   string
}

// DispatcherRun is the record of a project's dispatcher runs (design-flow
// "核心数据结构", row 调度的队列): Run, whose start's result the engine has
// processed and whose outcome it has not, and Processed, the last run whose
// outcome it has processed. A project has at most one.
type DispatcherRun struct {
	Project    ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Run        ids.RunID     `gorm:"column:run_id"`
	Processed  ids.RunID     `gorm:"column:processed_run_id"`
	RecordedAt time.Time
}

// BranchFault is the current fault of a target branch (design-flow
// "目标分支故障").
type BranchFault struct {
	Project      ids.ProjectID `gorm:"column:project_id;primaryKey"`
	TargetBranch string        `gorm:"primaryKey"`
	Step         string
	Evidence     json.RawMessage `gorm:"serializer:flowjson"`
	Cause        json.RawMessage `gorm:"serializer:flowjson"`
	CauseAt      *time.Time
	Task         ids.ItemID    `gorm:"column:task_id"`
	RepairUnits  []ids.ItemID  `gorm:"serializer:flowjson"`
	Pending      ids.PendingID `gorm:"column:pending_id"`
	OpenedAt     time.Time
	UpdatedAt    time.Time `gorm:"autoUpdateTime:false"`
}

// TrainUnit is a unit's side of the merge train (design-flow "现状的构成",
// rows 对 `train` 的搁置, 下车, worktree 归谁).
type TrainUnit struct {
	Project  ids.ProjectID  `gorm:"column:project_id"`
	Unit     ids.ItemID     `gorm:"column:unit_id;primaryKey"`
	Approval ids.ApprovalID `gorm:"column:approval_id"`
	HandedAt time.Time
	// HandedPriority, HandedUrgent and HandedDependencies are what the last
	// hand-over or update sent, so a change is seen; each dependency is the
	// ledger's, in all its parts.
	HandedPriority     string
	HandedUrgent       bool
	HandedDependencies []DependencyRef `gorm:"serializer:flowjson"`
	Hold               string
	Unboard            string
	UnboardFor         string
	// UnboardBy is the requester text of each party that asked for the
	// unboarding.
	UnboardBy     []string `gorm:"serializer:flowjson"`
	Rework        bool
	ReworkReport  int64
	WorktreeOwner string
	UpdatedAt     time.Time `gorm:"autoUpdateTime:false"`
}

// TrainReport is a report of the merge train about a unit; No is train's
// report number in the project.
type TrainReport struct {
	Project ids.ProjectID `gorm:"column:project_id;primaryKey"`
	Unit    ids.ItemID    `gorm:"column:unit_id"`
	No      int64         `gorm:"primaryKey"`
	Kind    string
	// Reason is the reason train gave for the report.
	Reason  string
	Segment string
	// Step is how far the engine has handled the report.
	Step string
	// Related says the architect judged the report related to the unit and
	// handed it to the engineer.
	Related      bool
	Payload      json.RawMessage `gorm:"serializer:flowjson"`
	Answer       json.RawMessage `gorm:"serializer:flowjson"`
	AnsweredAt   *time.Time
	Inapplicable []InapplicableAnswer `gorm:"serializer:flowjson"`
	// Counted is false for a report read after an unboarding was asked.
	Counted    bool
	ReceivedAt time.Time
}

// InapplicableAnswer is an answer the merge train found inapplicable.
type InapplicableAnswer struct {
	At     time.Time       `json:"at"`
	Reason string          `json:"reason"`
	Answer json.RawMessage `json:"answer,omitempty"`
}

// Worktree is a unit's worktree (design-flow "核心数据结构", row
// 单元的 worktree; "工作分支的起点").
type Worktree struct {
	Project     ids.ProjectID `gorm:"column:project_id"`
	Unit        ids.ItemID    `gorm:"column:unit_id;primaryKey"`
	Needed      bool
	ChangesCode bool
	RequestedBy string
	Ready       bool
	Rebuild     bool
	Path        string
	Branch      string
	StartCommit string
	// StartSource says whether the branch starts from the target branch or
	// from StartUnit's branch.
	StartSource string
	StartUnit   ids.ItemID `gorm:"column:start_unit_id"`
	PreparedAt  *time.Time
	UpdatedAt   time.Time `gorm:"autoUpdateTime:false"`
}

// UnitRecord is the engine record of a unit, without its hold marks
// (design-flow "核心数据结构", row 单元的引擎记录).
type UnitRecord struct {
	Project ids.ProjectID `gorm:"column:project_id"`
	Unit    ids.ItemID    `gorm:"column:unit_id;primaryKey"`
	// HandedPlanVersion is the plan version the engineer received.
	HandedPlanVersion int
	PendingReturn     *PendingReturn `gorm:"serializer:flowjson"`
	EngineCheck       *EngineCheck   `gorm:"serializer:flowjson"`
	CheckFailures     []CheckFailure `gorm:"serializer:flowjson"`
	// UrgentBranch is the target branch the unit boards urgently on, empty
	// when the unit is not urgent; the record keeps it until the unit ends.
	UrgentBranch string
	// WithheldCredentials are the credentials the architect's mailbox holds
	// as named by the plan and not handed to the engineer, nil for none.
	WithheldCredentials *WithheldCredentials `gorm:"serializer:flowjson"`
	// Revisit is the engineer's last look-at time and the count of
	// scheduled resumes, nil when there is neither.
	Revisit *Revisit `gorm:"serializer:flowjson"`
	// Concluded is the review session whose conclusion the engine processed
	// last, empty when none.
	Concluded ids.SessionID
	UpdatedAt time.Time `gorm:"autoUpdateTime:false"`
}

// WithheldCredentials are credential names of one plan version; names only,
// never values.
type WithheldCredentials struct {
	Version int      `json:"version"`
	Names   []string `json:"names,omitempty"`
}

// Revisit is the look and the count of scheduled resumes of a unit's engine
// record.
type Revisit struct {
	Key        string           `json:"key"`
	At         time.Time        `json:"at"`
	Run        ids.RunID        `json:"run"`
	Submission ids.SubmissionID `json:"submission"`
	Resumes    int              `json:"resumes"`
	First      time.Time        `json:"first"`
	Pending    ids.PendingID    `json:"pending"`
}

// TaskRecord is the engine record of an unfinished task (design-flow
// "核心数据结构", row 任务的引擎记录): its row exists until the task ends.
type TaskRecord struct {
	Project ids.ProjectID `gorm:"column:project_id"`
	Task    ids.ItemID    `gorm:"column:task_id;primaryKey"`
	// ArchitectReturned is whether the architect has returned a result since
	// the task was registered or last reopened.
	ArchitectReturned bool
	// UnconcludedRuns are the runs of the architect that returned a valid
	// result without concluding the matter they were given, oldest first.
	UnconcludedRuns []ids.RunID `gorm:"serializer:flowjson"`
	// UnconcludedMissing is what the conclusion of the last of
	// UnconcludedRuns lacked, empty when no text was written.
	UnconcludedMissing string
	UpdatedAt          time.Time `gorm:"autoUpdateTime:false"`
}

// PendingReturn is a return waiting for its check.
type PendingReturn struct {
	Kind string    `json:"kind"`
	Run  ids.RunID `json:"run"`
	At   time.Time `json:"at"`
}

// EngineCheck is a check the engine started after the architect rejected every
// issue.
type EngineCheck struct {
	Submission ids.SubmissionID `json:"submission"`
	At         time.Time        `json:"at"`
}

// CheckFailure is one failed check of a submission.
type CheckFailure struct {
	At     time.Time `json:"at"`
	Reason string    `json:"reason"`
}

// HoldMark holds the marks of one ledger hold on a unit.
type HoldMark struct {
	Project ids.ProjectID `gorm:"column:project_id"`
	Unit    ids.ItemID    `gorm:"column:unit_id"`
	// Hold is the ledger's hold id.
	Hold string `gorm:"column:hold_id;primaryKey"`
	// Report is the train report the hold was placed for, 0 for none.
	Report int64
	// ReReview says the hold was placed because of a re-review return.
	ReReview bool
	// Loop is the loop of an iteration-limit hold.
	Loop string
	// Credentials are the names of the credentials a hold placed because a
	// credential could not be obtained waits for, never values.
	Credentials []string `gorm:"serializer:flowjson"`
}
