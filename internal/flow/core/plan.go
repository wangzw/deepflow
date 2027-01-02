package core

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Verdict is what the registration stage made of its input.
type Verdict string

// The verdicts: apply the plan; discard a late or repeated input (design-flow
// "迟到或重复的输入"); stall on an input that cannot occur, which changes
// nothing and leaves a stall record ("不会出现的输入").
const (
	VerdictApply   Verdict = "apply"
	VerdictDiscard Verdict = "discard"
	VerdictStall   Verdict = "stall"
)

var verdicts = []Verdict{VerdictApply, VerdictDiscard, VerdictStall}

// Valid reports whether v is one of the constants.
func (v Verdict) Valid() bool { return slices.Contains(verdicts, v) }

// String returns the text of v.
func (v Verdict) String() string { return string(v) }

// Values returns every verdict in declaration order.
func (Verdict) Values() []Verdict { return slices.Clone(verdicts) }

// ParseVerdict accepts exactly the texts of the constants; any other text is
// ErrInvalid.
func ParseVerdict(s string) (Verdict, error) { return parseEnum("verdict", verdicts, s) }

// Plan is what the registration stage returns for one input (design-flow
// "处理一条输入").
type Plan struct {
	// Row is the design row the plan applies, written
	// "design-flow#<heading>|<row>".
	Row     string
	Verdict Verdict
	// Stall says why the input cannot occur; set exactly for VerdictStall.
	Stall *StallNote
	// Ledger are the writes to the ledger, in order.
	Ledger []port.LedgerWrite
	// Flow are the changes of flow's own records, in order.
	Flow []FlowWrite
	// Actions are the actions to record. An object gets at most one advancing
	// action (design-flow "算法保持的性质和验证", property 2).
	Actions []Action
	// Bound are the writes that need the results of ledger writes applied
	// before them, in the order the line applies them (BoundWrite).
	Bound []BoundWrite
}

// StallNote is what a plan that stalls gives the stall record the line writes
// about the object the rule decided.
type StallNote struct {
	// Detail says in words why the input cannot occur in the state it met.
	Detail string
}

// Validate returns ErrInvalid, naming the field, when Row is not written
// "design-flow#<heading>|<row>"; when Verdict is not valid; when Stall is
// missing for VerdictStall or set for another verdict; when a discard or
// stall plan carries a write, a bound write or an action; when a write is
// nil; when a TimerWrite's Payload is set and is not one JSON value; when a
// StallWrite fails StallWrite.Validate; when a RequirementWrite registers a
// requirement without Control; when a DispatcherRunWrite names no run; when
// a RunWrite names no run, or a role whose runs on its object the engine
// keeps no record of; when a bound write sets both or neither of its
// functions, names a ledger write the plan does not have or is listed after
// a bound write with a larger After; when an action fails Action.Validate;
// or when two advancing actions are about one object of one project.
func (p Plan) Validate() error {
	if err := validRow(p.Row); err != nil {
		return err
	}
	if !p.Verdict.Valid() {
		return invalid("verdict %q", p.Verdict)
	}
	if (p.Stall != nil) != (p.Verdict == VerdictStall) {
		return invalid("stall note present: %v for verdict %s", p.Stall != nil, p.Verdict)
	}
	if p.Verdict != VerdictApply && len(p.Ledger)+len(p.Flow)+len(p.Bound)+len(p.Actions) > 0 {
		return invalid("%s plan with writes or actions", p.Verdict)
	}
	if err := validWrites(p.Ledger, p.Flow); err != nil {
		return err
	}
	if err := validBound(p.Bound, len(p.Ledger)); err != nil {
		return err
	}
	type target struct {
		project ids.ProjectID
		object  ObjectRef
	}
	advancing := make(map[target]bool)
	for i, a := range p.Actions {
		if err := a.Validate(); err != nil {
			return invalid("action %d: %v", i, err)
		}
		if !a.Kind.Props().Advancing {
			continue
		}
		t := target{a.Project, a.Object}
		if advancing[t] {
			return invalid("second advancing action %s about %s %s", a.Kind, a.Object.Kind, a.Object.ID)
		}
		advancing[t] = true
	}
	return nil
}

func (p Plan) zero() bool {
	return p.Row == "" && p.Verdict == "" && p.Stall == nil &&
		len(p.Ledger)+len(p.Flow)+len(p.Actions)+len(p.Bound) == 0
}

func validWrites(ledger []port.LedgerWrite, flow []FlowWrite) error {
	if slices.Contains(ledger, nil) || slices.Contains(flow, nil) {
		return invalid("nil write")
	}
	for i, w := range flow {
		switch w := w.(type) {
		case TimerWrite:
			if len(w.Payload) > 0 && !json.Valid(w.Payload) {
				return invalid("payload of timer write %d, key %s, is not JSON", i, w.Key)
			}
		case StallWrite:
			if err := w.Validate(); err != nil {
				return err
			}
		case DispatchStopWrite:
			if (w.Stop.Trial == nil) != (w.Stop.TrialAt == nil) {
				return invalid("dispatch stop write %d, reason %s, sets only one of its trial and its time", i, w.Stop.Reason)
			}
		case EngineRecordWrite:
			if wh := w.Record.Withheld; wh.Version <= 0 && len(wh.Names) > 0 {
				return invalid("engine record write %d names withheld credentials of plan version %d", i, wh.Version)
			}
		case RequirementWrite:
			if w.Spec != nil && w.Control == "" {
				return invalid("requirement write %d registers %s without its control", i, w.Requirement)
			}
		case DispatcherRunWrite:
			if w.Run == "" {
				return invalid("dispatcher run write %d names no run", i)
			}
		case RunWrite:
			if w.Run == "" || !keepsRuns(w.Object.Kind, w.Role) {
				return invalid("run write %d: run %q of the %s sessions of %s %s", i, w.Run, w.Role, w.Object.Kind, w.Object.ID)
			}
		}
	}
	return nil
}

func validRow(row string) error {
	rest, prefixed := strings.CutPrefix(row, "design-flow#")
	heading, name, cut := strings.Cut(rest, "|")
	if !prefixed || !cut || heading == "" || name == "" {
		return invalid("row %q is not design-flow#<heading>|<row>", row)
	}
	return nil
}

// FlowWrite is one change of a flow record of design-flow "核心数据结构", one
// type per record; only the types of this package implement it. A write
// belongs to the project of the line that applies it.
type FlowWrite interface{ flowWrite() }

// ControlResultWrite records the result of a control call (row 控制的结果).
type ControlResultWrite struct {
	// Control is the call's identifier.
	Control ids.IdempotencyKey
	Reply   flow.ControlReply
}

// RequirementWrite registers a requirement or marks it withdrawn (row 需求).
type RequirementWrite struct {
	Requirement ids.RequirementID
	// Spec and Words, the submitted requirement and the user's words, are set
	// only when the requirement is registered; its content never changes
	// afterwards.
	Spec  *flow.SubmitRequirement
	Words string
	// Control is the call of the submit control the requirement comes from,
	// whose check registers it, and Conversation the conversation that sent
	// that call; both are set only when the requirement is registered, and
	// Control is required then.
	Control      ids.IdempotencyKey
	Conversation ids.ConversationID
	Withdrawn    bool
}

// ReportWrite puts the record of a cross-project report the project received
// (row 跨项目的报告). Record's Tasks, Run, RunRecords and Advancing come from
// the ledger, the run records and the action records and are not part of
// it.
type ReportWrite struct {
	Record ReportView
}

// GrantWrite stores a grant or marks it revoked (row 授权).
type GrantWrite struct {
	Grant flow.GrantID
	// Terms and Words, the grant's terms and the user's words, are set only
	// when the grant is stored; Pending is then the pending item whose answer
	// gave it, empty for a grant the user gave.
	Terms   *flow.GrantTerms
	Words   string
	Pending ids.PendingID
	Revoked bool
	// Control is the control that gave the grant when Terms is set, or that
	// revoked it when Revoked is.
	Control ids.IdempotencyKey
}

// InstructionWrite stores a project instruction or marks it deleted; a
// deleted one is kept and no longer handed to sessions (row 项目的指示).
type InstructionWrite struct {
	Instruction flow.InstructionID
	// Words is the user's words, set only when the instruction is stored.
	Words   string
	Deleted bool
	// Control is the control that added the instruction, or that deleted it
	// when Deleted is set.
	Control ids.IdempotencyKey
}

// PolicyWrite replaces the project's policy parameters (row 策略参数).
type PolicyWrite struct {
	Policy flow.Policy
	// Control is the control whose handling wrote the parameters.
	Control ids.IdempotencyKey
}

// PauseWrite starts a user's pause of the project at At, or with Resumed ends
// the pause in force at At (row 项目的暂停). Control is the control that asked
// for it, stored with the pause or with its end.
type PauseWrite struct {
	At      time.Time
	Resumed bool
	Control ids.IdempotencyKey
}

// DispatchStopWrite starts the stop of Stop.Reason, or updates an open stop's
// retry time, reset time, detail and trial, or with End set ends it at End
// (row 停止派发). Trial and TrialAt are set together.
type DispatchStopWrite struct {
	Stop DispatchStop
	End  *time.Time
}

// QueueWrite puts the entry Entry.No of the queue of the architect of Task:
// it adds the entry, holds it back with the dependency it concerns or lets it
// go, or records the run it was handed to; Removed withdraws it, or takes it
// out on the architect's conclusion (row 会话的队列和信箱).
type QueueWrite struct {
	Task    ids.ItemID
	Entry   QueueEntry
	Removed bool
}

// MailboxWrite appends Entry to the mailbox of the architect of Task, or with
// Removed takes out the entry of the same kind and time once it went into a
// resume (row 会话的队列和信箱).
type MailboxWrite struct {
	Task    ids.ItemID
	Entry   MailboxEntry
	Removed bool
}

// EngineerItemWrite adds a thing to hand the engineer or a judging session of
// Unit, or with Removed takes out the item of the same kind and time once it
// reached the session (row 会话的队列和信箱).
type EngineerItemWrite struct {
	Unit    ids.ItemID
	Item    EngineerItem
	Removed bool
}

// DeliveryWrite puts the delivery state of the question, answer or user's
// words that State's kind and reference name; releasing a held answer clears
// State.Held (row 投递状态).
type DeliveryWrite struct {
	State Delivery
	// Item is the unit or task the delivery belongs to, empty for the
	// delivery of a report or of the project.
	Item ids.ItemID
	// Answer is the answer to words, set with State.Answered; ByEngine says
	// the engine gave it in the session's place.
	Answer   string
	ByEngine bool
}

// WorktreeWrite puts the worktree record of Unit (row 单元的 worktree).
type WorktreeWrite struct {
	Unit   ids.ItemID
	Record WorktreeRecord
}

// EngineRecordWrite puts the engine record of Unit, or with Ended removes
// every record of Unit once the unit has ended and its close-out is done
// (row 单元的引擎记录).
type EngineRecordWrite struct {
	Unit   ids.ItemID
	Record EngineRecord
	Ended  bool
}

// TaskRecordWrite puts the engine record of Task: whether the architect has
// returned a result since the task was registered or last reopened, the runs
// that returned a valid result without concluding the matter they were
// given, and what the conclusion of the last of them lacked; Ended removes it
// once the task has ended (row 任务的引擎记录). It replaces the whole record,
// so a write that keeps the marks of earlier runs lists them again.
type TaskRecordWrite struct {
	Task              ids.ItemID
	ArchitectReturned bool
	Unconcluded       []ids.RunID
	Missing           string
	Ended             bool
}

// TrainRecordWrite puts Unit's side of the merge train, the board
// dependencies handed with it included (row 合并列车的报告).
type TrainRecordWrite struct {
	Unit   ids.ItemID
	Record TrainRecord
}

// ActionWrite finishes the recorded action Action, or with Restart lets an
// action at its retry limit run again (row 动作记录): the count toward the
// retry limit starts over, while the count of its outcomes, which gives the
// next outcome its Try, keeps rising, so no result after the restart
// repeats the identity of an earlier one.
type ActionWrite struct {
	Action  ActionRef
	Restart bool
}

// RunWrite records Run as the current run of the sessions of Role on
// Object, whose start's result has been processed and whose outcome has
// not, or with Processed records Run as the last of their runs whose
// outcome has been processed and removes it as the current run when it is
// that (row 条目上的运行).
type RunWrite struct {
	Object    ObjectRef
	Role      port.SessionKind
	Run       ids.RunID
	Processed bool
}

// TimerWrite puts the entry Key of the timer table, which falls due At as an
// input of Kind, a timer's input kind, about Object; Cancelled removes it
// (row 定时表).
type TimerWrite struct {
	Key    string
	Kind   InputKind
	Object ObjectRef
	At     time.Time
	// Payload is what the input carries when the entry falls due, such as a
	// deferred input's attempts: empty when there is nothing to carry,
	// otherwise one JSON value.
	Payload   json.RawMessage
	Cancelled bool
}

// StallWrite writes a stall record, or with Cleared removes the record of
// Kind about Object (row 停滞记录).
type StallWrite struct {
	Kind   flow.StallKind
	Object ObjectRef
	// Run is the run the record is about, empty when none. Session stays
	// empty (Validate).
	Run     ids.RunID
	Session ids.SessionID
	// StopsDispatch says the record is a reason why the project stops
	// dispatch, and Reason which one.
	StopsDispatch bool
	Reason        flow.DispatchStopReason
	// Deferred describes the input of a deferred-input record, nil for every
	// other kind; Affected are the items that input concerns.
	Deferred *flow.DeferredInput
	Affected []ObjectRef
	Detail   string
	Cleared  bool
}

// Validate returns ErrInvalid when Session is set. A stall record is told
// apart by its kind, object, run and dispatch-stop reason; the stall of an
// assistant session puts the session in Object, as ObjectSession.
func (w StallWrite) Validate() error {
	if w.Session != "" {
		return invalid("stall write %s names session %s outside its object", w.Kind, w.Session)
	}
	return nil
}

// BatchWrite puts a plan batch, or with Settled removes it (row 计划的批).
type BatchWrite struct {
	Batch   Batch
	Settled bool
}

// DispatcherWrite puts an entry of the dispatcher queue, or with Settled
// removes it (row 调度的队列).
type DispatcherWrite struct {
	Entry   DispatcherEntry
	Settled bool
}

// DispatcherRunWrite records Run as the project's dispatcher run, whose
// start's result has been processed and whose outcome has not, or with
// Processed records Run as the last dispatcher run whose outcome has been
// processed and removes it as the dispatcher run when it is that (row
// 调度的队列).
type DispatcherRunWrite struct {
	Run       ids.RunID
	Processed bool
}

// FaultWrite puts the current fault of Branch, or with Ended removes it once
// the branch has recovered (row 目标分支故障).
type FaultWrite struct {
	Branch string
	Record FaultRecord
	Ended  bool
}

func (ControlResultWrite) flowWrite() {}
func (RequirementWrite) flowWrite()   {}
func (ReportWrite) flowWrite()        {}
func (GrantWrite) flowWrite()         {}
func (InstructionWrite) flowWrite()   {}
func (PolicyWrite) flowWrite()        {}
func (PauseWrite) flowWrite()         {}
func (DispatchStopWrite) flowWrite()  {}
func (QueueWrite) flowWrite()         {}
func (MailboxWrite) flowWrite()       {}
func (EngineerItemWrite) flowWrite()  {}
func (DeliveryWrite) flowWrite()      {}
func (WorktreeWrite) flowWrite()      {}
func (EngineRecordWrite) flowWrite()  {}
func (TaskRecordWrite) flowWrite()    {}
func (TrainRecordWrite) flowWrite()   {}
func (ActionWrite) flowWrite()        {}
func (RunWrite) flowWrite()           {}
func (TimerWrite) flowWrite()         {}
func (StallWrite) flowWrite()         {}
func (BatchWrite) flowWrite()         {}
func (DispatcherWrite) flowWrite()    {}
func (DispatcherRunWrite) flowWrite() {}
func (FaultWrite) flowWrite()         {}

// WaitReason is why an object waits instead of advancing, a stable text
// chosen by the rule that decides the wait.
type WaitReason string

// Next is the next-step stage's result for one object on the state after the
// registration (design-flow "单元的下一步", "任务的判定表"): at most one
// advancing action, or the reason the object waits, and the writes the step
// makes. The line asks the precondition about Action only and applies what
// Applied returns.
type Next struct {
	Object ObjectRef
	// Action is the advancing action to record, nil when there is none.
	Action *Action
	// Actions are the non-advancing actions raised with the step, such as
	// the clean-up of an item the step ends: closing a task's issue and
	// ending its architect's session when the step registers the task's end
	// (design-flow "任务的判定表").
	Actions []Action
	// Wait is why the object waits, empty when Action is set.
	Wait WaitReason
	// Ledger are the ledger writes the engine registers in the step, in
	// order, such as the start registered with ActionStartEngineer, a task's
	// end or cancellation, or a plan version made current without collation.
	Ledger []port.LedgerWrite
	// Flow are the changes of flow's records the step makes, in order, such
	// as an entry of the dispatcher queue.
	Flow []FlowWrite
	// Bound are the writes that need the results of ledger writes applied
	// before them, in the order the line applies them (BoundWrite).
	Bound []BoundWrite
	// Queue are the entries the step queues for an architect or withdraws.
	// Holds, user pauses and an unfinished advancing action do not hold them
	// back (design-flow "单元的下一步"); the rule checks the preconditions
	// that do. Applied(false) keeps Queue, so a QueueWrite that records the
	// run an entry was handed to goes in Flow, not here.
	Queue []QueueWrite
	// Start is the work branch start Action needs, nil when it needs none.
	Start *BranchStart
	// Row is the design row that gave the step, written like Plan.Row.
	Row string
}

// Applied returns what the line applies of n, given whether the precondition
// lets n.Action go ahead: all of n when it does or n has no action, whose
// rule then checks its row's preconditions itself; otherwise only n's queue
// writes, since the other writes, the actions raised with it and the branch
// start go with the action, as a start is registered in the transaction that
// records the engineer's start (design-flow "单元从开工到批准").
func (n Next) Applied(allowed bool) Next {
	if n.Action == nil || allowed {
		return n
	}
	return Next{Object: n.Object, Queue: n.Queue, Row: n.Row}
}

// Validate returns ErrInvalid, naming the field, when Row is not written
// like Plan.Row; when Action fails Action.Validate or does not advance its
// object; when an entry of Actions fails Action.Validate or advances its
// object; when Start is set without Action; when a write is nil; when a
// TimerWrite's Payload is set and is not one JSON value; when a StallWrite
// fails StallWrite.Validate; when a RequirementWrite registers a requirement
// without Control; when a RunWrite names no run, or a role whose runs on its
// object the engine keeps no record of; or when a bound write sets both or
// neither of its functions, names a ledger write n does not have or is listed
// after a bound write with a larger After.
func (n Next) Validate() error {
	if err := validRow(n.Row); err != nil {
		return err
	}
	if n.Action != nil {
		if err := n.Action.Validate(); err != nil {
			return invalid("action: %v", err)
		}
		if !n.Action.Kind.Props().Advancing {
			return invalid("action %s does not advance its object", n.Action.Kind)
		}
	} else if n.Start != nil {
		return invalid("branch start without an action")
	}
	for i, a := range n.Actions {
		if err := a.Validate(); err != nil {
			return invalid("action %d raised with the step: %v", i, err)
		}
		if a.Kind.Props().Advancing {
			return invalid("action %d raised with the step, %s, advances its object", i, a.Kind)
		}
	}
	if err := validWrites(n.Ledger, n.Flow); err != nil {
		return err
	}
	return validBound(n.Bound, len(n.Ledger))
}

// BranchStart is the commit a unit's work branch starts from and whose
// changes it includes (design-flow "工作分支的起点").
type BranchStart struct {
	// Commit is the tip of Source's valid submission; empty for a start on
	// the target branch, which the action resolves when it runs.
	Commit port.Commit
	// Source is the unit whose submission the start lies on, empty for the
	// target branch.
	Source ids.ItemID
	// Included and NotIncluded are the counterparts of the start-limiting
	// dependencies whose changes the start includes and does not include.
	Included, NotIncluded []ids.ItemID
}
