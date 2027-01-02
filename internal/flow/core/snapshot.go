package core

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Snapshot is the current state of the objects one decision of a project's
// processing line reads (design-flow "现状的构成"), loaded inside the line's
// write transaction; the core only reads it. In the snapshot and every type
// it holds, the parenthesis ending a field's comment names where the value
// comes from: a port read, a flow record named as in design-flow
// "核心数据结构", or train's read-only state.
type Snapshot struct {
	// Project is the project whose line decides (the processing line).
	Project ids.ProjectID
	// Now is the time of the decision (the processing line's clock).
	Now time.Time
	// Units holds the units the decision reads: the project's and the
	// counterparts the loader followed in other projects, each with its own
	// project (ledger Units; flow's records of each unit).
	Units map[ids.ItemID]*UnitView
	// Tasks holds the tasks the decision reads, other projects' included
	// (ledger Tasks; flow's records of each task).
	Tasks map[ids.ItemID]*TaskView
	// Reports holds the cross-project reports the project received that the
	// decision reads (跨项目的报告).
	Reports map[ids.ReportID]*ReportView
	// ProjectView is the project's own state (the records named on its
	// fields).
	ProjectView ProjectView
	// Branches is the state of each target branch of the project, by name
	// (train TargetBranches).
	Branches map[string]port.TargetBranchState
	// Sessions holds the sessions of the objects the decision reads, by
	// identifier (agent Runs, grouped by session; InvalidRuns counted from
	// them by CountInvalidRuns).
	Sessions map[ids.SessionID]*SessionView
	// Runs holds the runs of those sessions, by identifier (agent Runs).
	Runs map[ids.RunID]*RunView
	// Actions holds the action records the input names, by idempotency key
	// (动作记录); empty unless the registration stage read them.
	Actions map[ids.IdempotencyKey]*ActionView
}

// ActionView is one recorded action as a decision reads it.
type ActionView struct {
	// Ref is the action's kind, key and object (动作记录).
	Ref ActionRef
	// For is what the action is for, the action's For (动作记录).
	For string
	// Status is the status of the latest recorded outcome, empty before the
	// first (动作记录).
	Status ActionStatus
	// Finished says the action no longer counts as unfinished (动作记录).
	Finished bool
}

// SessionView is one session as a decision reads it.
type SessionView struct {
	// Role is what the session is for (agent Runs).
	Role port.SessionKind
	// Object is the unit, task, report or project the session works on
	// (agent Runs).
	Object ObjectRef
	// Ended says the session has ended (agent Runs).
	Ended bool
	// Latest is the newest run of the session that confirmed its start,
	// running or ended; empty when there is none (agent Runs).
	Latest ids.RunID
	// InvalidRuns is the number of the session's latest runs in a row
	// without a valid result, counted by CountInvalidRuns over its runs
	// ended after the latest clearing of a no-valid-result stall record of
	// one of them, so the user's retry starts it again; a run of a task's
	// architect that the task's record marks as not concluding its matter
	// counts as one without (agent Runs, 停滞记录, 任务的引擎记录).
	InvalidRuns int
	// PlanVersion is the plan version the session was started with, echoed
	// by the result of its latest done start that recorded one
	// (SessionStarted.PlanVersion); 0 when no such start names the session
	// (动作记录).
	PlanVersion int
	// StartingPlanVersion is the plan version the brief of the session's
	// unfinished start or resume hands over once its execution has begun,
	// as the run it began may end before its result is processed; 0 when
	// there is none or the brief carries none (动作记录).
	StartingPlanVersion int
}

// RunView is one run as a decision reads it.
type RunView struct {
	// ID identifies the run; it repeats the key of Snapshot.Runs (agent
	// Runs).
	ID ids.RunID
	// Session is the session the run belongs to (agent Runs).
	Session ids.SessionID
	// StartedAt is when the run started (agent Runs).
	StartedAt time.Time
	// Ended says the run has ended (agent Runs).
	Ended bool
	// StopAsked says a stop-run action has been recorded for the run
	// (动作记录).
	StopAsked bool
	// Outcome is how the run ended, nil while it runs (agent Runs).
	Outcome *port.Outcome
}

// RunRecord is the engine's record of the runs of one role's sessions on a
// unit, task or report (design-flow "核心数据结构", row 条目上的运行).
type RunRecord struct {
	// Current is the run whose start's result has been processed and whose
	// outcome has not, empty when there is none (条目上的运行).
	Current ids.RunID
	// Processed is the last run whose outcome has been processed, empty
	// when there is none (条目上的运行).
	Processed ids.RunID
}

// StallView is one open stall record the rules read.
type StallView struct {
	// Kind is the kind of the record (停滞记录).
	Kind flow.StallKind
	// Object is the object the record is about (停滞记录).
	Object ObjectRef
	// Run is the run the record is about, empty when none (停滞记录).
	Run ids.RunID
	// Session is the session of Run, empty when Run is (停滞记录).
	Session ids.SessionID
	// Since is when the record was written (停滞记录).
	Since time.Time
}

// UnitView is one unit as a decision reads it.
type UnitView struct {
	// Ledger is the ledger's values of the unit (ledger Units).
	Ledger port.UnitValues
	// Flow is flow's records of the unit (the records named on its fields).
	Flow UnitRecords
}

// UnitRecords are flow's records of one unit.
type UnitRecords struct {
	// Advancing is the unit's unfinished advancing action, nil when there is
	// none (动作记录).
	Advancing *ActionRef
	// Advanced is the number of advancing actions ever recorded about the
	// unit (动作记录).
	Advanced int
	// Run is the state of the current runs of the unit's engineer and review
	// sessions: running while one of them is current, stop-requested while
	// one of them is asked to stop (条目上的运行; 动作记录).
	Run flow.RunState
	// RunRecords are the engine's records of the runs of the unit's engineer
	// and review sessions by role, a role without one absent (条目上的运行).
	RunRecords map[port.SessionKind]RunRecord
	// Worktree is the unit's worktree record, nil when it has none
	// (单元的 worktree).
	Worktree *WorktreeRecord
	// Engine is the unit's engine record (单元的引擎记录).
	Engine EngineRecord
	// ForEngineer are the things to hand the unit's engineer or judging
	// session that have not reached it, in the order they were recorded
	// (会话的队列和信箱).
	ForEngineer []EngineerItem
	// NextLook is the look-at time the engineer wrote, nil when there is none
	// or it was cancelled (定时表).
	NextLook *time.Time
	// Deliveries are the delivery states of the questions, answers and
	// user's words of the unit's sessions (投递状态).
	Deliveries []Delivery
	// Train is the unit's side of the merge train, nil until a hand-over
	// took effect: its result was read, or a train event about the unit was
	// read before it (合并列车的报告).
	Train *TrainRecord
}

// WorktreeRecord is a unit's worktree record (design-flow "核心数据结构", row
// 单元的 worktree; "工作分支的起点").
type WorktreeRecord struct {
	// Needed says the unit needs a worktree, as its plan or its engineer's
	// result says (单元的 worktree).
	Needed bool
	// ChangesCode says the unit changes code (单元的 worktree).
	ChangesCode bool
	// Ready says the worktree is prepared (单元的 worktree).
	Ready bool
	// Rebuild says a worktree prepared before the unit started has to be
	// prepared again (单元的 worktree).
	Rebuild bool
	// StartCommit is the commit the work branch starts from, empty before
	// the start is taken (单元的 worktree).
	StartCommit port.Commit
	// StartUnit is the unit whose submission the start lies on, empty when
	// it lies on the target branch (单元的 worktree).
	StartUnit ids.ItemID
	// Path is the worktree's path relative to the project root and Branch
	// the work branch, empty before the worktree is prepared (单元的 worktree).
	Path, Branch string
	// RequestedBy says whether the plan or the engineer asked for the
	// worktree (单元的 worktree).
	RequestedBy WorktreeRequester
	// PreparedAt is when the worktree last became ready, nil before
	// (单元的 worktree).
	PreparedAt *time.Time
}

// EngineRecord is a unit's engine record (design-flow "核心数据结构", row
// 单元的引擎记录).
type EngineRecord struct {
	// HandedPlanVersion is the plan version the engineer received, 0 when
	// none (单元的引擎记录).
	HandedPlanVersion int
	// PendingReturn is the engineer's submission or report not yet checked,
	// nil when there is none (单元的引擎记录).
	PendingReturn *PendingReturn
	// EngineCheck is the submission check the engine owes after the
	// architect rejected every issue, nil when there is none (单元的引擎记录).
	EngineCheck *EngineCheck
	// CheckFailures are the failed submission checks, oldest first
	// (单元的引擎记录).
	CheckFailures []CheckFailure
	// Holds are the marks of the unit's holds by the ledger's hold
	// identifier; a hold without marks may be absent (单元的引擎记录).
	Holds map[port.HoldID]HoldMark
	// UrgentBranch is the target branch an urgent unit boards urgently on,
	// empty for a unit that is not urgent (单元的引擎记录).
	UrgentBranch string
	// Withheld is the credentials the plan names that were not handed to the
	// engineer and that the architect's mailbox already holds (单元的引擎记录).
	Withheld WithheldCredentials
	// Revisit is the look the engineer last wrote and the count of
	// scheduled resumes, nil when there is neither (单元的引擎记录).
	Revisit *Revisit
	// Concluded is the review session whose conclusion the engine processed
	// last, empty when none; a review never resumes it, though its end may
	// not have been done yet (单元的引擎记录).
	Concluded ids.SessionID
}

// WithheldCredentials are the credential names of one plan version that were
// put into the architect's mailbox. Names only; a credential's value is never
// recorded.
type WithheldCredentials struct {
	// Version is the plan version the names come from, 0 when none were put
	// into the mailbox (单元的引擎记录).
	Version int
	// Names are the credential names (单元的引擎记录).
	Names []string
}

// Revisit is the engineer's last look-at time and the count of the scheduled
// resumes that followed one another (单元的引擎记录).
type Revisit struct {
	// Key and At are the key and due time of the revisit timer entry of the
	// look the engineer last wrote; Key is empty once the look was taken or
	// when none is pending.
	Key string
	At  time.Time
	// Run is the engineer run whose result wrote the look.
	Run ids.RunID
	// Submission is the unit's latest submission when the count began, so a
	// later submission starts the count over.
	Submission ids.SubmissionID
	// Resumes is the number of consecutive scheduled resumes counted since
	// then or since the user last answered to go on.
	Resumes int
	// First is when the first of them fell due.
	First time.Time
	// Pending is the pending item raised when Resumes reached the limit,
	// empty otherwise.
	Pending ids.PendingID
}

// PendingReturn is a return of the engineer waiting for its check.
type PendingReturn struct {
	// Kind is kinds.KindEngineerSubmit or kinds.KindEngineerReport
	// (单元的引擎记录).
	Kind kinds.Name
	// Run is the run that returned it (单元的引擎记录).
	Run ids.RunID
	// At is when it was returned (单元的引擎记录).
	At time.Time
}

// EngineCheck is a submission check the engine starts itself, with the tip of
// the unit's last submission as the evidence.
type EngineCheck struct {
	// Submission is the last submission (单元的引擎记录).
	Submission ids.SubmissionID
	// At is when the check was recorded (单元的引擎记录).
	At time.Time
}

// CheckFailure is one failed submission check.
type CheckFailure struct {
	// At is when the check failed (单元的引擎记录).
	At time.Time
	// Reason is why it failed, in words (单元的引擎记录).
	Reason string
}

// HoldMark is what the engine records about one ledger hold on a unit.
type HoldMark struct {
	// Report is the train report the hold was placed for, 0 when none
	// (单元的引擎记录).
	Report int64
	// ReReview says the hold was placed because of a re-review return
	// (单元的引擎记录).
	ReReview bool
	// Loop is the loop of an iteration-limit hold, empty for every other hold
	// (单元的引擎记录).
	Loop LoopKind
	// Credentials are the credentials a hold placed because a credential
	// could not be obtained waits for, by name; empty for every other hold
	// (单元的引擎记录).
	Credentials []string
}

// EngineerItem is one thing to hand a unit's engineer or judging session
// (design-flow "现状的构成", row 要交给 engineer 的事).
type EngineerItem struct {
	// Kind is what the thing is (会话的队列和信箱).
	Kind flow.EngineerItemKind
	// Since is when it was recorded (会话的队列和信箱).
	Since time.Time
	// Text is what the engine wrote for the thing, such as the findings of a
	// submission check, handed over with it; empty when the thing carries no
	// words (会话的队列和信箱).
	Text string
}

// Delivery is the delivery state of one question, answer or user's words
// (design-flow "核心数据结构", row 投递状态).
type Delivery struct {
	// Kind is what is delivered (投递状态).
	Kind DeliveryKind
	// Ref is agent's question identifier for a question or an answer, and the
	// identifier of the tell control for words (投递状态).
	Ref string
	// Session is the session the thing is for (投递状态).
	Session ids.SessionID
	// Held says an answer waits for the plan change it carries: the
	// answering project's line has not released it (投递状态).
	Held bool
	// Delivered says the thing reached the session (投递状态).
	Delivered bool
	// Answered says words have an answer, by the session or by the engine in
	// its place; false for a question or an answer (投递状态).
	Answered bool
	// HeldFor is the plan change text a held answer waits for, a
	// PlanChanges text; empty when the delivery is not held (投递状态).
	HeldFor string
	// DeliveredRun is the run the thing reached, empty when it has not been
	// delivered (投递状态).
	DeliveredRun ids.RunID
}

// TrainRecord is a unit's side of the merge train (design-flow "核心数据结构",
// row 合并列车的报告; "现状的构成", rows 报告处理到哪一步 to worktree 归谁).
type TrainRecord struct {
	// Approval is the approval handed over (合并列车的报告).
	Approval ids.ApprovalID
	// Priority is the priority the hand-over or the last update gave train
	// (合并列车的报告).
	Priority port.Priority
	// Urgent is the urgent marker the hand-over or the last update gave
	// train (合并列车的报告).
	Urgent bool
	// Dependencies are the board dependencies the hand-over or the last
	// update gave train (合并列车的报告).
	Dependencies []port.Dependency
	// Hold is how far the engine's hold of the unit on train has got
	// (合并列车的报告).
	Hold TrainHold
	// Unboard is how far taking the unit off the train has got
	// (合并列车的报告).
	Unboard UnboardStep
	// UnboardFor is why the unit is taken off, empty when Unboard is
	// UnboardNone (合并列车的报告).
	UnboardFor port.UnboardReason
	// UnboardBy lists who asked for the unboarding, empty when the engine
	// decided it alone (合并列车的报告).
	UnboardBy []Requester
	// Rework says the unit is decided for rework (合并列车的报告).
	Rework bool
	// Worktree says who uses the unit's worktree (合并列车的报告).
	Worktree WorktreeOwner
	// Open is the report not yet answered to train, nil when there is none
	// (合并列车的报告).
	Open *TrainReport
	// Answered are the reports answered to train, oldest first
	// (合并列车的报告).
	Answered []TrainReport
}

// TrainReport is one report of the merge train about a unit.
type TrainReport struct {
	// No is train's report number in the project (合并列车的报告).
	No int64
	// Kind is who train asks to act (合并列车的报告).
	Kind port.ReportKind
	// Reason is why train reported (合并列车的报告).
	Reason port.ReportReason
	// Step is how far the engine has handled an open report (合并列车的报告).
	Step ReportStep
	// Related says the architect judged the report related to the unit and
	// handed it to the engineer (合并列车的报告).
	Related bool
	// Answer is the answer given to train, empty while the report is open
	// (合并列车的报告).
	Answer port.AnswerKind
	// Inapplicable are the answers that did not apply to the report, oldest
	// first (合并列车的报告).
	Inapplicable []InapplicableAnswer
	// Counted is false for a report read after the unboarding was asked or
	// recorded, which counts toward no loop (合并列车的报告).
	Counted bool
	// At is when the report was read (合并列车的报告).
	At time.Time
}

// InapplicableAnswer is an answer to a train report that train refused or the
// engine did not accept.
type InapplicableAnswer struct {
	// At is when the answer was refused (合并列车的报告).
	At time.Time
	// Reason is why, in words or as train's reason text (合并列车的报告).
	Reason string
}

// TaskView is one task as a decision reads it.
type TaskView struct {
	// Ledger is the ledger's values of the task (ledger Tasks).
	Ledger port.TaskValues
	// RequirementWithdrawn says the task comes from a requirement that is
	// withdrawn; false for a task from a cross-project report (需求).
	RequirementWithdrawn bool
	// ArchitectReturned says the architect returned a result since the task
	// was registered or last reopened; a result that only replies does not
	// count (任务的引擎记录).
	ArchitectReturned bool
	// Recorded says flow holds the task's engine record; an ended task whose
	// record remains has an unfinished close-out (任务的引擎记录).
	Recorded bool
	// Unconcluded are the runs of the architect that returned a valid result
	// without concluding the matter they were given, oldest first; they
	// count as runs without a valid result until a run concludes
	// (任务的引擎记录).
	Unconcluded []ids.RunID
	// Missing says what the conclusion of the last run of Unconcluded
	// lacked, empty when no text was written (任务的引擎记录).
	Missing string
	// Queue is the architect's queue in the order the entries were queued
	// (会话的队列和信箱).
	Queue []QueueEntry
	// Mailbox is what only the architect needs to know, in the order it was
	// put there (会话的队列和信箱).
	Mailbox []MailboxEntry
	// Run is the state of the architect's current run, as UnitRecords.Run
	// (条目上的运行; 动作记录).
	Run flow.RunState
	// RunRecords holds the engine's record of the architect's runs, absent
	// while there is none (条目上的运行).
	RunRecords map[port.SessionKind]RunRecord
	// Advancing is the task's unfinished advancing action, nil when there is
	// none (动作记录).
	Advancing *ActionRef
	// Advanced is the number of advancing actions ever recorded about the
	// task (动作记录).
	Advanced int
	// Deliveries are the delivery states of the questions, answers and
	// user's words of the architect's session (投递状态).
	Deliveries []Delivery
}

// QueueEntry is one entry of an architect's queue; it leaves the queue when
// the architect concludes it.
type QueueEntry struct {
	// No identifies the entry in the project (会话的队列和信箱).
	No int64
	// Origin is where the entry comes from (会话的队列和信箱).
	Origin flow.QueueOrigin
	// Units are the units the entry concerns (会话的队列和信箱).
	Units []ids.ItemID
	// Since is when the entry was queued (会话的队列和信箱).
	Since time.Time
	// HeldBack is why the engine does not take the entry yet, nil when it
	// may (会话的队列和信箱).
	HeldBack *flow.HeldBack
	// Dependency is the dependency or wait the entry concerns, nil when none
	// (会话的队列和信箱).
	Dependency *port.Dependency
	// Taken is the run the entry was handed to, empty while it waits
	// (会话的队列和信箱).
	Taken ids.RunID
	// Ref is what the entry is about when its origin names a record: the
	// question, the pending item, the tell control or the train report number;
	// empty otherwise (会话的队列和信箱).
	Ref string
}

// MailboxEntry is one thing in an architect's mailbox, written into its next
// resume.
type MailboxEntry struct {
	// Kind is what the thing is (会话的队列和信箱).
	Kind flow.MailboxKind
	// Units are the units it concerns (会话的队列和信箱).
	Units []ids.ItemID
	// Since is when it was put there (会话的队列和信箱).
	Since time.Time
}

// ReportView is one cross-project report the project received, with its
// triage session (design-flow "核心数据结构", row 跨项目的报告).
type ReportView struct {
	// ID identifies the report (跨项目的报告).
	ID ids.ReportID
	// FromProject is the originating project (跨项目的报告).
	FromProject ids.ProjectID
	// FromTask is the originating task (跨项目的报告).
	FromTask ids.ItemID
	// Follows is the earlier unaccepted report this one follows, empty when
	// none (跨项目的报告).
	Follows ids.ReportID
	// Content is what the report asks for and why (跨项目的报告).
	Content string
	// Known are the project's items the originator found (跨项目的报告).
	Known []ids.ItemID
	// Basis are the decisions the report rests on (跨项目的报告).
	Basis []ids.DecisionID
	// Conclusion is the triage session's conclusion, nil before there is
	// one (跨项目的报告).
	Conclusion kinds.Result
	// UserAnswer is the user's answer to a recommendation, nil before there
	// is one (跨项目的报告).
	UserAnswer *flow.AnswerPending
	// Progress is the report's progress (跨项目的报告).
	Progress flow.ReportProgress
	// Tasks are the tasks registered for the report, ended ones included,
	// in ascending order (ledger Tasks, by origin).
	Tasks []ids.ItemID
	// Completions is the number of completion notes delivered (跨项目的报告).
	Completions int
	// Run is the state of the triage session's current run, as
	// UnitRecords.Run (条目上的运行; 动作记录).
	Run flow.RunState
	// RunRecords holds the engine's record of the triage session's runs,
	// absent while there is none (条目上的运行).
	RunRecords map[port.SessionKind]RunRecord
	// Advancing is the report's unfinished advancing action, nil when there
	// is none (动作记录).
	Advancing *ActionRef
	// Advanced is the number of advancing actions ever recorded about the
	// report (动作记录).
	Advanced int
}

// ProjectView is the project's own state.
type ProjectView struct {
	// PausedSince is when the user's pause in force began, nil when the
	// project is not paused (项目的暂停).
	PausedSince *time.Time
	// DispatchStops are the stops of dispatch in force, one per reason
	// (停止派发).
	DispatchStops []DispatchStop
	// Policy is the project's policy parameters (策略参数).
	Policy flow.Policy
	// Advancing is the unfinished start or resume of a dispatcher session,
	// nil when there is none (动作记录).
	Advancing *ActionRef
	// Advanced is the number of advancing actions ever recorded about the
	// project (动作记录).
	Advanced int
	// DispatcherRun is the run of a dispatcher session whose start's result
	// has been processed and whose outcome has not, empty when there is none
	// (调度的队列).
	DispatcherRun ids.RunID
	// ProcessedDispatcherRun is the last dispatcher run whose outcome has
	// been processed, empty before the first (调度的队列).
	ProcessedDispatcherRun ids.RunID
	// DispatcherQueue are the entries of the dispatcher queue not settled,
	// in the order they were queued (调度的队列).
	DispatcherQueue []DispatcherEntry
	// Batches are the plan batches not settled (计划的批).
	Batches []Batch
	// Held are the held deliveries of the project's sessions, each with its
	// owner (投递状态).
	Held []HeldDelivery
	// Faults are the current faults by target branch; a branch without an
	// entry is in FaultNone (目标分支故障).
	Faults map[string]FaultRecord
	// Urgent lists the unfinished urgent units by the target branch they
	// board urgently on (单元的引擎记录).
	Urgent map[string][]ids.ItemID
	// Stalls are the open stall records of the project (停滞记录).
	Stalls []StallView
	// Pendings are the pending items about the project itself, answered and
	// withdrawn ones included (ledger ProjectPendings).
	Pendings []port.PendingValue
	// Grants are the project's grants, revoked and expired ones included, in
	// the order they were stored (授权).
	Grants []GrantRecord
	// Instructions are the project's instructions, deleted ones included, in
	// the order they were added (项目的指示).
	Instructions []InstructionRecord
	// Unfinished are the unfinished actions about the project other than
	// Advancing, in the order they were recorded (动作记录).
	Unfinished []ActionRef
}

// GrantRecord is one grant of the project as a decision reads it.
type GrantRecord struct {
	// ID identifies the grant (授权).
	ID flow.GrantID
	// Until is when the grant ends, nil for one that lasts until it is
	// revoked (授权).
	Until *time.Time
	// Credentials are the names of the credentials the grant carries (授权).
	Credentials []string
	// Revoked says the grant was revoked (授权).
	Revoked bool
}

// InstructionRecord is one instruction of the project as a decision reads
// it.
type InstructionRecord struct {
	// ID identifies the instruction (项目的指示).
	ID flow.InstructionID
	// Deleted says the instruction was deleted (项目的指示).
	Deleted bool
}

// DispatchStop is one reason why dispatch stops in a project.
type DispatchStop struct {
	// Reason is the stop's reason (停止派发).
	Reason flow.DispatchStopReason
	// Since is when the stop began (停止派发).
	Since time.Time
	// RetryAt is when dispatch is tried again, nil when the stop waits for a
	// report instead (停止派发).
	RetryAt *time.Time
	// ResetAt is the time the provider's error said the limit resets, nil
	// when it gave none (停止派发).
	ResetAt *time.Time
	// Detail is the error's class in words, empty when there is none
	// (停止派发).
	Detail string
	// Trial is the object the latest retry dispatched, nil before the first
	// retry (停止派发).
	Trial *ObjectRef
	// TrialAt is when Trial was dispatched, set with Trial (停止派发).
	TrialAt *time.Time
}

// DispatcherEntry is one entry of the dispatcher queue: a fault to
// investigate or batches to collate.
type DispatcherEntry struct {
	// No identifies the entry in the project (调度的队列).
	No int64
	// Kind is what the entry is (调度的队列).
	Kind flow.DispatcherKind
	// Branch is the target branch of a fault investigation, empty for a
	// collation (调度的队列).
	Branch string
	// Batches are the numbers of the batches of a collation, empty for a
	// fault investigation (调度的队列).
	Batches []int64
	// Since is when the entry was queued (调度的队列).
	Since time.Time
	// Session is the dispatcher session working on the entry, empty while it
	// waits (调度的队列).
	Session ids.SessionID
	// Running says the entry's session or run has started working on it
	// (调度的队列).
	Running bool
}

// HeldDelivery is a held delivery and the object whose session it is for.
type HeldDelivery struct {
	Owner    ObjectRef
	Delivery Delivery
}

// Batch is one batch of plan versions taking effect together.
type Batch struct {
	// No identifies the batch in the project (计划的批).
	No int64
	// Task is the task whose architect returned the versions (计划的批).
	Task ids.ItemID
	// Stage is how far validation and collation have got (计划的批).
	Stage flow.BatchStage
	// Members are the units and their versions in the batch (计划的批).
	Members []flow.BatchUnit
	// Failed are the members that did not pass (计划的批).
	Failed []ids.ItemID
	// Since is when the batch was formed (计划的批).
	Since time.Time
	// Run is the architect run that formed the batch (计划的批).
	Run ids.RunID
	// Interfaces is the version of the task's interface list in the batch,
	// 0 when it has none (计划的批).
	Interfaces int
	// Reasons are why the batch, or a member, did not pass validation
	// (计划的批).
	Reasons []string
	// Notes are the dispatcher's conclusions on the members (计划的批).
	Notes []MemberNote
}

// MemberNote is the dispatcher's conclusion on one member of a batch.
type MemberNote struct {
	Unit        ids.ItemID
	Depth       int
	Conclusion  kinds.PlanConclusion
	On          []ids.ItemID
	Explanation string
	Missing     []string
	// Handled says the engine has acted on the conclusion (计划的批).
	Handled bool
}

// FaultRecord is the current fault of one target branch (design-flow
// "目标分支故障").
type FaultRecord struct {
	// Step is the fault's step; never FaultNone (目标分支故障).
	Step FaultStep
	// Evidence is the latest evidence (目标分支故障).
	Evidence port.TargetBrokenPayload
	// InvestigatedAt is when a dispatcher session last named a cause, nil
	// before it has (目标分支故障).
	InvestigatedAt *time.Time
	// Task is the task whose architect was given the repair, empty before
	// one was (目标分支故障).
	Task ids.ItemID
	// RepairUnits are the repair units registered for the fault
	// (目标分支故障).
	RepairUnits []ids.ItemID
	// Pending is the pending item raised for the fault, empty when none
	// (目标分支故障).
	Pending ids.PendingID
	// Since is when the fault was first recorded (目标分支故障).
	Since time.Time
}

// LoopKind is a loop of the table in design-flow "上限和策略参数"; the texts
// are the names of the loop limits of the policy parameters, in the order of
// flow.LoopLimits.
type LoopKind string

// The loops.
const (
	LoopReviewReturns           LoopKind = "review-returns"
	LoopVerificationFailures    LoopKind = "verification-failures"
	LoopPlanRoundTrips          LoopKind = "plan-round-trips"
	LoopSegmentRebuilds         LoopKind = "segment-rebuilds"
	LoopTrainJudgements         LoopKind = "train-judgements"
	LoopEngineerStuck           LoopKind = "engineer-stuck"
	LoopEngineerQuestions       LoopKind = "engineer-questions"
	LoopScheduledResumes        LoopKind = "scheduled-resumes"
	LoopArchitectQuestions      LoopKind = "architect-questions"
	LoopFollowUpReports         LoopKind = "follow-up-reports"
	LoopSubmissionCheckFailures LoopKind = "submission-check-failures"
	LoopEmptyPlanResumes        LoopKind = "empty-plan-resumes"
	LoopFaultRoundTrips         LoopKind = "fault-round-trips"
	LoopInvalidResults          LoopKind = "invalid-results"
	LoopActionRetries           LoopKind = "action-retries"
)

var loopKinds = []LoopKind{
	LoopReviewReturns, LoopVerificationFailures, LoopPlanRoundTrips,
	LoopSegmentRebuilds, LoopTrainJudgements, LoopEngineerStuck,
	LoopEngineerQuestions, LoopScheduledResumes, LoopArchitectQuestions,
	LoopFollowUpReports, LoopSubmissionCheckFailures, LoopEmptyPlanResumes,
	LoopFaultRoundTrips, LoopInvalidResults, LoopActionRetries,
}

// Valid reports whether k is one of the constants.
func (k LoopKind) Valid() bool { return slices.Contains(loopKinds, k) }

// String returns the text of k.
func (k LoopKind) String() string { return string(k) }

// Values returns every loop in declaration order.
func (LoopKind) Values() []LoopKind { return slices.Clone(loopKinds) }

// ParseLoopKind accepts exactly the texts of the constants; any other text is
// ErrInvalid.
func ParseLoopKind(s string) (LoopKind, error) { return parseEnum("loop kind", loopKinds, s) }

// DeliveryKind is what a delivery state is about.
type DeliveryKind string

// The delivery kinds.
const (
	DeliveryQuestion DeliveryKind = "question"
	DeliveryAnswer   DeliveryKind = "answer"
	DeliveryWords    DeliveryKind = "words"
)

var deliveryKinds = []DeliveryKind{DeliveryQuestion, DeliveryAnswer, DeliveryWords}

// Valid reports whether k is one of the constants.
func (k DeliveryKind) Valid() bool { return slices.Contains(deliveryKinds, k) }

// String returns the text of k.
func (k DeliveryKind) String() string { return string(k) }

// Values returns every delivery kind in declaration order.
func (DeliveryKind) Values() []DeliveryKind { return slices.Clone(deliveryKinds) }

// ParseDeliveryKind accepts exactly the texts of the constants; any other
// text is ErrInvalid.
func ParseDeliveryKind(s string) (DeliveryKind, error) {
	return parseEnum("delivery kind", deliveryKinds, s)
}

// TrainHold is how far the engine's hold of a unit on train has got
// (design-flow "现状的构成", row 对 `train` 的搁置).
type TrainHold string

// The hold states: not asked; asked and its yielded event not read; yielded;
// release asked.
const (
	TrainHoldNone         TrainHold = "none"
	TrainHoldAsked        TrainHold = "asked"
	TrainHoldYielded      TrainHold = "yielded"
	TrainHoldReleaseAsked TrainHold = "release-asked"
)

var trainHolds = []TrainHold{TrainHoldNone, TrainHoldAsked, TrainHoldYielded, TrainHoldReleaseAsked}

// Valid reports whether h is one of the constants.
func (h TrainHold) Valid() bool { return slices.Contains(trainHolds, h) }

// String returns the text of h.
func (h TrainHold) String() string { return string(h) }

// Values returns every hold state in declaration order.
func (TrainHold) Values() []TrainHold { return slices.Clone(trainHolds) }

// ParseTrainHold accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseTrainHold(s string) (TrainHold, error) { return parseEnum("train hold", trainHolds, s) }

// UnboardStep is how far taking a unit off the train has got (design-flow
// "现状的构成", row 下车).
type UnboardStep string

// The unboarding steps: none; wanted by the architect or the user, or decided
// for rework or cancellation, and not yet asked of train; asked; the unit is
// landing and train is asked again later; taken effect with its yielded
// event not read yet; taken effect with its yielded event read.
const (
	UnboardNone      UnboardStep = "none"
	UnboardWanted    UnboardStep = "wanted"
	UnboardAsked     UnboardStep = "asked"
	UnboardLanding   UnboardStep = "landing"
	UnboardEffective UnboardStep = "effective"
	UnboardYielded   UnboardStep = "yielded"
)

var unboardSteps = []UnboardStep{UnboardNone, UnboardWanted, UnboardAsked, UnboardLanding, UnboardEffective, UnboardYielded}

// Valid reports whether s is one of the constants.
func (s UnboardStep) Valid() bool { return slices.Contains(unboardSteps, s) }

// String returns the text of s.
func (s UnboardStep) String() string { return string(s) }

// Values returns every unboarding step in declaration order.
func (UnboardStep) Values() []UnboardStep { return slices.Clone(unboardSteps) }

// ParseUnboardStep accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseUnboardStep(s string) (UnboardStep, error) {
	return parseEnum("unboard step", unboardSteps, s)
}

// Requester is who asked for an unboarding.
type Requester string

// The requesters.
const (
	RequesterArchitect Requester = "architect"
	RequesterUser      Requester = "user"
)

var requesters = []Requester{RequesterArchitect, RequesterUser}

// Valid reports whether r is one of the constants.
func (r Requester) Valid() bool { return slices.Contains(requesters, r) }

// String returns the text of r.
func (r Requester) String() string { return string(r) }

// Values returns every requester in declaration order.
func (Requester) Values() []Requester { return slices.Clone(requesters) }

// ParseRequester accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseRequester(s string) (Requester, error) { return parseEnum("requester", requesters, s) }

// WorktreeOwner is who uses a unit's worktree (design-flow "现状的构成", row
// worktree 归谁).
type WorktreeOwner string

// The worktree owners.
const (
	WorktreeWithEngine WorktreeOwner = "engine"
	WorktreeWithTrain  WorktreeOwner = "train"
)

var worktreeOwners = []WorktreeOwner{WorktreeWithEngine, WorktreeWithTrain}

// Valid reports whether o is one of the constants.
func (o WorktreeOwner) Valid() bool { return slices.Contains(worktreeOwners, o) }

// String returns the text of o.
func (o WorktreeOwner) String() string { return string(o) }

// Values returns every worktree owner in declaration order.
func (WorktreeOwner) Values() []WorktreeOwner { return slices.Clone(worktreeOwners) }

// ParseWorktreeOwner accepts exactly the texts of the constants; any other
// text is ErrInvalid.
func ParseWorktreeOwner(s string) (WorktreeOwner, error) {
	return parseEnum("worktree owner", worktreeOwners, s)
}

// WorktreeRequester is who asked for a unit's worktree (design-flow
// "核心数据结构", row 单元的 worktree).
type WorktreeRequester string

// The worktree requesters: the unit's plan, or its engineer's result.
const (
	WorktreeByPlan     WorktreeRequester = "plan"
	WorktreeByEngineer WorktreeRequester = "engineer"
)

var worktreeRequesters = []WorktreeRequester{WorktreeByPlan, WorktreeByEngineer}

// Valid reports whether r is one of the constants.
func (r WorktreeRequester) Valid() bool { return slices.Contains(worktreeRequesters, r) }

// String returns the text of r.
func (r WorktreeRequester) String() string { return string(r) }

// Values returns every worktree requester in declaration order.
func (WorktreeRequester) Values() []WorktreeRequester { return slices.Clone(worktreeRequesters) }

// ParseWorktreeRequester accepts exactly the texts of the constants; any
// other text is ErrInvalid.
func ParseWorktreeRequester(s string) (WorktreeRequester, error) {
	return parseEnum("worktree requester", worktreeRequesters, s)
}

// ReportStep is how far the engine has handled an open train report
// (design-flow "现状的构成", row 报告处理到哪一步).
type ReportStep string

// The report steps: the engineer handles it; the architect judges it; a
// mechanical fix waits for its check; an answer waits to be given to train;
// the unit is decided for rework.
const (
	ReportStepAwaitingEngineer  ReportStep = "awaiting-engineer"
	ReportStepAwaitingArchitect ReportStep = "awaiting-architect"
	ReportStepFixAwaitingCheck  ReportStep = "fix-awaiting-check"
	ReportStepAnswerReady       ReportStep = "answer-ready"
	ReportStepRework            ReportStep = "rework"
)

var reportSteps = []ReportStep{
	ReportStepAwaitingEngineer, ReportStepAwaitingArchitect, ReportStepFixAwaitingCheck,
	ReportStepAnswerReady, ReportStepRework,
}

// Valid reports whether s is one of the constants.
func (s ReportStep) Valid() bool { return slices.Contains(reportSteps, s) }

// String returns the text of s.
func (s ReportStep) String() string { return string(s) }

// Values returns every report step in declaration order.
func (ReportStep) Values() []ReportStep { return slices.Clone(reportSteps) }

// ParseReportStep accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseReportStep(s string) (ReportStep, error) { return parseEnum("report step", reportSteps, s) }

// FaultStep is the step of a target branch's fault, one per column of the
// table in design-flow "目标分支故障".
type FaultStep string

// The fault steps: no fault; investigating; waiting for the architect to
// register repair units; repairing; waiting for the outside.
const (
	FaultNone             FaultStep = "none"
	FaultInvestigating    FaultStep = "investigating"
	FaultAwaitingRepair   FaultStep = "awaiting-repair"
	FaultRepairing        FaultStep = "repairing"
	FaultAwaitingExternal FaultStep = "awaiting-external"
)

var faultSteps = []FaultStep{FaultNone, FaultInvestigating, FaultAwaitingRepair, FaultRepairing, FaultAwaitingExternal}

// Valid reports whether s is one of the constants.
func (s FaultStep) Valid() bool { return slices.Contains(faultSteps, s) }

// String returns the text of s.
func (s FaultStep) String() string { return string(s) }

// Values returns every fault step in declaration order.
func (FaultStep) Values() []FaultStep { return slices.Clone(faultSteps) }

// ParseFaultStep accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseFaultStep(s string) (FaultStep, error) { return parseEnum("fault step", faultSteps, s) }
