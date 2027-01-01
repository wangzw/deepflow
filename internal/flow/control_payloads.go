package flow

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func validID[T ids.ID](field string, v T) error {
	if _, err := ids.Parse[T](string(v)); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrInvalidRequest, field, err)
	}
	return nil
}

func validIDIfSet[T ids.ID](field string, v T) error {
	if v == "" {
		return nil
	}
	return validID(field, v)
}

func required(field, s string) error {
	if strings.TrimSpace(s) == "" {
		return invalid("%s: required", field)
	}
	return nil
}

func uniqueNames(field string, names []string) error {
	for i, n := range names {
		if n == "" {
			return invalid("%s: empty name", field)
		}
		if slices.Contains(names[:i], n) {
			return invalid("%s: %s named more than once", field, n)
		}
	}
	return nil
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// RegisterProject registers the project in Directory, a directory on the
// host, or updates a registered one (design-flow "登记项目").
type RegisterProject struct {
	Directory string `json:"directory"`
}

// Kind returns ControlRegisterProject.
func (RegisterProject) Kind() ControlKind { return ControlRegisterProject }

// Validate requires Directory.
func (c RegisterProject) Validate() error { return required("directory", c.Directory) }

func (RegisterProject) control() {}

// SubmitRequirement submits a requirement to a project (design-flow "任务的推进").
// Statement is the assistant session's statement; the user's verbatim words
// are the request's Words. DesignDocument, TargetBranch and
// CompletionCriteria may be empty.
type SubmitRequirement struct {
	Project            ids.ProjectID `json:"project"`
	Statement          string        `json:"statement"`
	DesignDocument     string        `json:"design_document,omitempty"`
	TargetBranch       string        `json:"target_branch,omitempty"`
	CompletionCriteria string        `json:"completion_criteria,omitempty"`
}

// Kind returns ControlSubmitRequirement.
func (SubmitRequirement) Kind() ControlKind { return ControlSubmitRequirement }

// Validate requires Project and Statement.
func (c SubmitRequirement) Validate() error {
	return firstError(validID("project", c.Project), required("statement", c.Statement))
}

func (SubmitRequirement) control() {}

// WithdrawRequirement withdraws a requirement (design-flow "停下来的办法").
type WithdrawRequirement struct {
	Requirement ids.RequirementID `json:"requirement"`
}

// Kind returns ControlWithdrawRequirement.
func (WithdrawRequirement) Kind() ControlKind { return ControlWithdrawRequirement }

// Validate requires Requirement.
func (c WithdrawRequirement) Validate() error { return validID("requirement", c.Requirement) }

func (WithdrawRequirement) control() {}

// AnswerPending answers a pending item. Choice is the option the user chose,
// which flow reads against the item's options, the fixed answers of the items
// the engine raises included; Content is what the user said. Grant, when set,
// also stores the answer as a grant with these terms (design-flow
// "给 `intake` 的控制", row 答复待定事项).
type AnswerPending struct {
	Pending ids.PendingID `json:"pending"`
	Choice  string        `json:"choice,omitempty"`
	Content string        `json:"content,omitempty"`
	Grant   *GrantTerms   `json:"grant,omitempty"`
}

// Kind returns ControlAnswerPending.
func (AnswerPending) Kind() ControlKind { return ControlAnswerPending }

// Validate requires Pending, a Choice or a Content, and valid Grant terms
// when Grant is set.
func (c AnswerPending) Validate() error {
	if err := validID("pending", c.Pending); err != nil {
		return err
	}
	if strings.TrimSpace(c.Choice) == "" && strings.TrimSpace(c.Content) == "" {
		return invalid("choice: a choice or a content is required")
	}
	if c.Grant != nil {
		return c.Grant.Validate()
	}
	return nil
}

func (AnswerPending) control() {}

// GrantTerms are the terms of a grant (design-flow "授权和对外动作"): its scope;
// its end, the instant Until or UntilRevoked for a grant that lasts until it
// is revoked; and the names of the credentials it carries.
type GrantTerms struct {
	Scope        string     `json:"scope"`
	Until        *time.Time `json:"until,omitempty"`
	UntilRevoked bool       `json:"until_revoked,omitempty"`
	Credentials  []string   `json:"credentials"`
}

// Validate requires Scope, exactly one of a non-zero Until and UntilRevoked,
// and credential names that are non-empty and unique; otherwise it returns
// ErrInvalidRequest naming the field. Whether Until is in the future and
// whether a name is usable are checked when flow executes the control.
func (t GrantTerms) Validate() error {
	if err := required("scope", t.Scope); err != nil {
		return err
	}
	if (t.Until != nil) == t.UntilRevoked || (t.Until != nil && t.Until.IsZero()) {
		return invalid("until: exactly one of a non-zero until and until revoked is required")
	}
	return uniqueNames("credentials", t.Credentials)
}

// GiveGrant stores a grant for a project (design-flow "授权和对外动作"); the
// user's words of the grant are the request's Words.
type GiveGrant struct {
	Project ids.ProjectID `json:"project"`
	Terms   GrantTerms    `json:"terms"`
}

// Kind returns ControlGiveGrant.
func (GiveGrant) Kind() ControlKind { return ControlGiveGrant }

// Validate requires Project and valid Terms.
func (c GiveGrant) Validate() error {
	return firstError(validID("project", c.Project), c.Terms.Validate())
}

func (GiveGrant) control() {}

// RevokeGrant ends a grant.
type RevokeGrant struct {
	Grant GrantID `json:"grant"`
}

// Kind returns ControlRevokeGrant.
func (RevokeGrant) Kind() ControlKind { return ControlRevokeGrant }

// Validate requires Grant.
func (c RevokeGrant) Validate() error {
	_, err := ParseGrantID(string(c.Grant))
	return err
}

func (RevokeGrant) control() {}

// AddInstruction stores Words as an instruction of a project, kept in the
// user's own words (design-flow "项目的指示"). intake fills Words with the
// user's words it takes from the conversation, never with the assistant
// session's rewording (design-intake "调用控制和发话").
type AddInstruction struct {
	Project ids.ProjectID `json:"project"`
	Words   string        `json:"words"`
}

// Kind returns ControlAddInstruction.
func (AddInstruction) Kind() ControlKind { return ControlAddInstruction }

// Validate requires Project and Words.
func (c AddInstruction) Validate() error {
	return firstError(validID("project", c.Project), required("words", c.Words))
}

func (AddInstruction) control() {}

// DeleteInstruction deletes a project instruction.
type DeleteInstruction struct {
	Instruction InstructionID `json:"instruction"`
}

// Kind returns ControlDeleteInstruction.
func (DeleteInstruction) Kind() ControlKind { return ControlDeleteInstruction }

// Validate requires Instruction.
func (c DeleteInstruction) Validate() error {
	_, err := ParseInstructionID(string(c.Instruction))
	return err
}

func (DeleteInstruction) control() {}

// TellSession hands Text to a session; the session's answer comes on the
// reply stream (design-flow "提问、答复、队列和信箱").
type TellSession struct {
	Session ids.SessionID `json:"session"`
	Text    string        `json:"text"`
}

// Kind returns ControlTellSession.
func (TellSession) Kind() ControlKind { return ControlTellSession }

// Validate requires Session and Text.
func (c TellSession) Validate() error {
	return firstError(validID("session", c.Session), required("text", c.Text))
}

func (TellSession) control() {}

// HoldItem places a hold of reason user pause on a task or unit.
type HoldItem struct {
	Item ids.ItemID `json:"item"`
}

// Kind returns ControlHoldItem.
func (HoldItem) Kind() ControlKind { return ControlHoldItem }

// Validate requires Item.
func (c HoldItem) Validate() error { return validID("item", c.Item) }

func (HoldItem) control() {}

// ReleaseHold releases the hold of reason user pause on a task or unit.
type ReleaseHold struct {
	Item ids.ItemID `json:"item"`
}

// Kind returns ControlReleaseHold.
func (ReleaseHold) Kind() ControlKind { return ControlReleaseHold }

// Validate requires Item.
func (c ReleaseHold) Validate() error { return validID("item", c.Item) }

func (ReleaseHold) control() {}

// PauseProject pauses a project.
type PauseProject struct {
	Project ids.ProjectID `json:"project"`
}

// Kind returns ControlPauseProject.
func (PauseProject) Kind() ControlKind { return ControlPauseProject }

// Validate requires Project.
func (c PauseProject) Validate() error { return validID("project", c.Project) }

func (PauseProject) control() {}

// ResumeProject resumes a paused project.
type ResumeProject struct {
	Project ids.ProjectID `json:"project"`
}

// Kind returns ControlResumeProject.
func (ResumeProject) Kind() ControlKind { return ControlResumeProject }

// Validate requires Project.
func (c ResumeProject) Validate() error { return validID("project", c.Project) }

func (ResumeProject) control() {}

// HaltUnit halts a unit until its architect returns a new plan or continues
// as planned.
type HaltUnit struct {
	Unit ids.ItemID `json:"unit"`
}

// Kind returns ControlHaltUnit.
func (HaltUnit) Kind() ControlKind { return ControlHaltUnit }

// Validate requires Unit.
func (c HaltUnit) Validate() error { return validID("unit", c.Unit) }

func (HaltUnit) control() {}

// AlightUnit takes a held unit off the merge train.
type AlightUnit struct {
	Unit ids.ItemID `json:"unit"`
}

// Kind returns ControlAlightUnit.
func (AlightUnit) Kind() ControlKind { return ControlAlightUnit }

// Validate requires Unit.
func (c AlightUnit) Validate() error { return validID("unit", c.Unit) }

func (AlightUnit) control() {}

// SetPriority sets the priority of a unit.
type SetPriority struct {
	Unit     ids.ItemID `json:"unit"`
	Priority Priority   `json:"priority"`
}

// Kind returns ControlSetPriority.
func (SetPriority) Kind() ControlKind { return ControlSetPriority }

// Validate requires Unit and a known Priority.
func (c SetPriority) Validate() error {
	if err := validID("unit", c.Unit); err != nil {
		return err
	}
	if !c.Priority.Valid() {
		return invalid("priority: unknown %q", c.Priority)
	}
	return nil
}

func (SetPriority) control() {}

// DependencySpec is one dependency of a unit in the ledger's writing
// (design-ledger "依赖的写法"): the item waited for, its step waited for, the
// waiting unit's step it limits, and why.
type DependencySpec struct {
	On     ids.ItemID `json:"on"`
	Until  string     `json:"until"`
	Blocks string     `json:"blocks"`
	Reason string     `json:"reason,omitempty"`
}

func (d DependencySpec) validate(adding bool) error {
	if err := validID("dependency: on", d.On); err != nil {
		return err
	}
	if !slices.Contains(untilSteps, d.Until) {
		return invalid("dependency: until: unknown step %q", d.Until)
	}
	if !slices.Contains(blocksSteps, d.Blocks) {
		return invalid("dependency: blocks: unknown step %q", d.Blocks)
	}
	if adding {
		return required("dependency: reason", d.Reason)
	}
	return nil
}

// ChangeDependency adds dependencies to a unit and removes others in one
// call; a dependency removed is named by On, Until and Blocks.
type ChangeDependency struct {
	Unit   ids.ItemID       `json:"unit"`
	Add    []DependencySpec `json:"add"`
	Remove []DependencySpec `json:"remove"`
}

// Kind returns ControlChangeDependency.
func (ChangeDependency) Kind() ControlKind { return ControlChangeDependency }

// Validate requires Unit and at least one dependency; each has an item other
// than Unit and the ledger's texts of Until, among "started", "submitted",
// "approved", "boarded", "landed" and "completed", and of Blocks, among
// "plan", "start" and "board"; each one added has a Reason.
func (c ChangeDependency) Validate() error {
	if err := validID("unit", c.Unit); err != nil {
		return err
	}
	if len(c.Add) == 0 && len(c.Remove) == 0 {
		return invalid("dependency: nothing to add or remove")
	}
	for i, d := range slices.Concat(c.Add, c.Remove) {
		if d.On == c.Unit {
			return invalid("dependency: on: the unit itself")
		}
		if err := d.validate(i < len(c.Add)); err != nil {
			return err
		}
	}
	return nil
}

func (ChangeDependency) control() {}

// CancelUnit cancels a unit (design-flow "停下来的办法").
type CancelUnit struct {
	Unit ids.ItemID `json:"unit"`
}

// Kind returns ControlCancelUnit.
func (CancelUnit) Kind() ControlKind { return ControlCancelUnit }

// Validate requires Unit.
func (c CancelUnit) Validate() error { return validID("unit", c.Unit) }

func (CancelUnit) control() {}

// ReopenTask reopens an ended task.
type ReopenTask struct {
	Task ids.ItemID `json:"task"`
}

// Kind returns ControlReopenTask.
func (ReopenTask) Kind() ControlKind { return ControlReopenTask }

// Validate requires Task.
func (c ReopenTask) Validate() error { return validID("task", c.Task) }

func (ReopenTask) control() {}

// RetryTarget names what a retry acts on, exactly one of: the stalled action
// by its idempotency key, a session stopped at its limit, or the dispatch of a
// project that stopped dispatch (design-flow "各状态通用的规定", row
// 重试、丢弃会话、中断和终止运行).
type RetryTarget struct {
	Action   ids.IdempotencyKey `json:"action,omitempty"`
	Session  ids.SessionID      `json:"session,omitempty"`
	Dispatch ids.ProjectID      `json:"dispatch,omitempty"`
}

// Retry retries a stalled action, session or dispatch.
type Retry struct {
	Target RetryTarget `json:"target"`
}

// Kind returns ControlRetry.
func (Retry) Kind() ControlKind { return ControlRetry }

// Validate requires exactly one member of Target, well formed.
func (c Retry) Validate() error {
	t := c.Target
	switch {
	case t.Action != "" && t.Session == "" && t.Dispatch == "":
		if _, err := ids.ParseKey(string(t.Action)); err != nil {
			return fmt.Errorf("%w: target: action: %w", ErrInvalidRequest, err)
		}
		return nil
	case t.Action == "" && t.Session != "" && t.Dispatch == "":
		return validID("target: session", t.Session)
	case t.Action == "" && t.Session == "" && t.Dispatch != "":
		return validID("target: dispatch", t.Dispatch)
	}
	return invalid("target: exactly one of action, session and dispatch is required")
}

func (Retry) control() {}

// DiscardSession discards a session that is not running, for a new one to
// redo its work.
type DiscardSession struct {
	Session ids.SessionID `json:"session"`
}

// Kind returns ControlDiscardSession.
func (DiscardSession) Kind() ControlKind { return ControlDiscardSession }

// Validate requires Session.
func (c DiscardSession) Validate() error { return validID("session", c.Session) }

func (DiscardSession) control() {}

// InterruptRun interrupts a run's current turn.
type InterruptRun struct {
	Run ids.RunID `json:"run"`
}

// Kind returns ControlInterruptRun.
func (InterruptRun) Kind() ControlKind { return ControlInterruptRun }

// Validate requires Run.
func (c InterruptRun) Validate() error { return validID("run", c.Run) }

func (InterruptRun) control() {}

// TerminateRun ends a run's process.
type TerminateRun struct {
	Run ids.RunID `json:"run"`
}

// Kind returns ControlTerminateRun.
func (TerminateRun) Kind() ControlKind { return ControlTerminateRun }

// Validate requires Run.
func (c TerminateRun) Validate() error { return validID("run", c.Run) }

func (TerminateRun) control() {}

// DiscardConversation ends the assistant session of a conversation the user
// discarded on the Dashboard page (design-flow "停下来的办法"); the request's ID
// is the conversation's discard key.
type DiscardConversation struct {
	Conversation ids.ConversationID `json:"conversation"`
	Session      ids.SessionID      `json:"session"`
}

// Kind returns ControlDiscardConversation.
func (DiscardConversation) Kind() ControlKind { return ControlDiscardConversation }

// Validate requires Conversation and Session.
func (c DiscardConversation) Validate() error {
	return firstError(validID("conversation", c.Conversation), validID("session", c.Session))
}

func (DiscardConversation) control() {}

// SetPolicy changes a project's policy parameters with Parameters, the
// parameters object DecodePolicyParameters reads.
type SetPolicy struct {
	Project    ids.ProjectID   `json:"project"`
	Parameters json.RawMessage `json:"parameters,omitempty"`
}

// Kind returns ControlSetPolicy.
func (SetPolicy) Kind() ControlKind { return ControlSetPolicy }

// Validate requires Project and Parameters that DecodePolicyParameters
// accepts.
func (c SetPolicy) Validate() error {
	if err := validID("project", c.Project); err != nil {
		return err
	}
	_, err := DecodePolicyParameters(c.Parameters)
	return err
}

func (SetPolicy) control() {}

// EventCause is the cause of a ledger event: at most one member is set, and
// the zero value means none. TrainReport is a merge-train report number.
type EventCause struct {
	Event       ids.EventID        `json:"event,omitempty"`
	Decision    ids.DecisionID     `json:"decision,omitempty"`
	Pending     ids.PendingID      `json:"pending,omitempty"`
	Run         ids.RunID          `json:"run,omitempty"`
	TrainReport int64              `json:"train_report,omitempty"`
	Control     ids.IdempotencyKey `json:"control,omitempty"`
}

func (c EventCause) validate() error {
	set := 0
	for _, s := range []string{string(c.Event), string(c.Decision), string(c.Pending), string(c.Run), string(c.Control)} {
		if s != "" {
			set++
		}
	}
	if c.TrainReport != 0 {
		set++
	}
	if set > 1 || c.TrainReport < 0 {
		return invalid("cause: at most one member, and a positive train report")
	}
	if c.Control != "" {
		if _, err := ids.ParseKey(string(c.Control)); err != nil {
			return fmt.Errorf("%w: cause: control: %w", ErrInvalidRequest, err)
		}
	}
	return firstError(validIDIfSet("cause: event", c.Event), validIDIfSet("cause: decision", c.Decision),
		validIDIfSet("cause: pending", c.Pending), validIDIfSet("cause: run", c.Run))
}

// EventFix holds the correctable fields of an event (design-ledger "更正和删除"):
// its reason, its cause, and the texts of returned issues keyed by issue id.
// A nil member is unchanged. A non-nil Cause sets exactly one member, because
// a correction changes an event's cause and never clears it.
type EventFix struct {
	Reason     *string           `json:"reason"`
	Cause      *EventCause       `json:"cause"`
	IssueTexts map[string]string `json:"issue_texts"`
}

func (f EventFix) validate() error {
	if f.Reason == nil && f.Cause == nil && len(f.IssueTexts) == 0 {
		return invalid("event fix: changes nothing")
	}
	for id, text := range f.IssueTexts {
		if id == "" || strings.TrimSpace(text) == "" {
			return invalid("event fix: issue texts: an issue id and a text are required")
		}
	}
	if f.Cause != nil {
		if *f.Cause == (EventCause{}) {
			return invalid("cause: exactly one member is required to change the cause")
		}
		return f.Cause.validate()
	}
	return nil
}

// DecisionBasis is what an irreversible external action rests on, exactly
// one of a grant and a user's answer to a pending item.
type DecisionBasis struct {
	Grant   GrantID       `json:"grant,omitempty"`
	Pending ids.PendingID `json:"pending,omitempty"`
}

// DecisionFix holds the correctable fields of a decision, its texts
// (design-ledger "更正和删除"). A nil member is unchanged.
type DecisionFix struct {
	Question  *string        `json:"question"`
	Options   []string       `json:"options"`
	Choice    *string        `json:"choice"`
	Rationale *string        `json:"rationale"`
	Undo      *string        `json:"undo"`
	Basis     *DecisionBasis `json:"basis"`
}

func (f DecisionFix) validate() error {
	if f.Question == nil && f.Options == nil && f.Choice == nil && f.Rationale == nil && f.Undo == nil && f.Basis == nil {
		return invalid("decision fix: changes nothing")
	}
	if b := f.Basis; b != nil {
		switch {
		case b.Grant != "" && b.Pending == "":
			_, err := ParseGrantID(string(b.Grant))
			return err
		case b.Grant == "" && b.Pending != "":
			return validID("decision fix: basis: pending", b.Pending)
		}
		return invalid("decision fix: basis: exactly one of grant and pending is required")
	}
	return nil
}

// CorrectLedger corrects an event or a decision in place, exactly one of
// Event with EventFix and Decision with DecisionFix, for Reason
// (design-ledger "更正和删除").
type CorrectLedger struct {
	Event       ids.EventID    `json:"event,omitempty"`
	Decision    ids.DecisionID `json:"decision,omitempty"`
	Reason      string         `json:"reason"`
	EventFix    *EventFix      `json:"event_fix,omitempty"`
	DecisionFix *DecisionFix   `json:"decision_fix,omitempty"`
}

// Kind returns ControlCorrectLedger.
func (CorrectLedger) Kind() ControlKind { return ControlCorrectLedger }

// Validate requires Reason and exactly one target with its fix, which
// changes at least one field; a cause has at most one member and a basis
// exactly one.
func (c CorrectLedger) Validate() error {
	if err := required("reason", c.Reason); err != nil {
		return err
	}
	switch {
	case c.Event != "" && c.EventFix != nil && c.Decision == "" && c.DecisionFix == nil:
		return firstError(validID("event", c.Event), c.EventFix.validate())
	case c.Decision != "" && c.DecisionFix != nil && c.Event == "" && c.EventFix == nil:
		return firstError(validID("decision", c.Decision), c.DecisionFix.validate())
	}
	return invalid("event: exactly one of an event with its fix and a decision with its fix is required")
}

func (CorrectLedger) control() {}

// DeleteEvent marks a ledger event deleted, for Reason (design-flow
// "输入的清单").
type DeleteEvent struct {
	Event  ids.EventID `json:"event"`
	Reason string      `json:"reason"`
}

// Kind returns ControlDeleteEvent.
func (DeleteEvent) Kind() ControlKind { return ControlDeleteEvent }

// Validate requires Event and Reason.
func (c DeleteEvent) Validate() error {
	return firstError(validID("event", c.Event), required("reason", c.Reason))
}

func (DeleteEvent) control() {}
