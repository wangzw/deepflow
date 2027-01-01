package intake

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// FlowItemControls is intake's port to flow's controls of items, units,
// tasks, sessions, runs and the ledger. The adapter belongs to the assembly.
//
// Every method takes the tenant from ctx and is called outside any
// transaction. The same o.Key returns the first reply and does not take effect
// again. A refusal is a reply with ControlNotApplied and a reason; an error
// means flow did not record the control, and the caller retries with the same
// key. ControlPending means flow accepted the control and its result follows
// on the control-result stream under o.Key. The user's words of every control
// are o.Words. The adapter validates and maps flow's replies and
// ErrInvalidRequest as for FlowControls.
type FlowItemControls interface {
	// HoldItem places the user's hold on item, a unit or a task.
	HoldItem(ctx context.Context, o ControlOrigin, item ids.ItemID) (ControlReply, error)
	// ReleaseHold removes the user's hold from item and no other hold.
	ReleaseHold(ctx context.Context, o ControlOrigin, item ids.ItemID) (ControlReply, error)
	PauseProject(ctx context.Context, o ControlOrigin, project ids.ProjectID) (ControlReply, error)
	ResumeProject(ctx context.Context, o ControlOrigin, project ids.ProjectID) (ControlReply, error)
	HaltUnit(ctx context.Context, o ControlOrigin, unit ids.ItemID) (ControlReply, error)
	AlightUnit(ctx context.Context, o ControlOrigin, unit ids.ItemID) (ControlReply, error)
	// SetPriority sets unit's priority to "high" or "normal".
	SetPriority(ctx context.Context, o ControlOrigin, unit ids.ItemID, priority string) (ControlReply, error)
	ChangeDependency(ctx context.Context, o ControlOrigin, c ControlDependencyChange) (ControlReply, error)
	CancelUnit(ctx context.Context, o ControlOrigin, unit ids.ItemID) (ControlCancelReply, error)
	ReopenTask(ctx context.Context, o ControlOrigin, task ids.ItemID) (ControlReply, error)
	Retry(ctx context.Context, o ControlOrigin, t ControlRetryTarget) (ControlReply, error)
	DiscardSession(ctx context.Context, o ControlOrigin, session ids.SessionID) (ControlReply, error)
	InterruptRun(ctx context.Context, o ControlOrigin, run ids.RunID) (ControlReply, error)
	TerminateRun(ctx context.Context, o ControlOrigin, run ids.RunID) (ControlReply, error)
	CorrectLedger(ctx context.Context, o ControlOrigin, c ControlLedgerCorrection) (ControlReply, error)
	// DeleteEvent marks event deleted for reason.
	DeleteEvent(ctx context.Context, o ControlOrigin, event ids.EventID, reason string) (ControlReply, error)
}

// ControlDependencyChange adds the dependencies Add to Unit and removes the
// dependencies Remove in one control; at least one of them is non-empty.
type ControlDependencyChange struct {
	Unit   ids.ItemID
	Add    []ControlDependency
	Remove []ControlDependency
}

// ControlDependency is one dependency of a unit in the ledger's notation: the
// item On it waits for, the step Until of On it waits for, the step Blocks of
// the unit it holds back, and Reason. A removed dependency is named by On,
// Until and Blocks; an added one carries a Reason.
type ControlDependency struct {
	On     ids.ItemID
	Until  string
	Blocks string
	Reason string
}

// ControlCancelReply is the reply to CancelUnit. Landed is true when the unit
// landed instead, so the cancel did not apply.
type ControlCancelReply struct {
	ControlReply
	Landed bool
}

// ControlRetryTarget names what a retry acts on, exactly one of: the stalled
// action by its key, a session stopped at its limit, or the project whose
// dispatch stopped.
type ControlRetryTarget struct {
	Action   ids.IdempotencyKey
	Session  ids.SessionID
	Dispatch ids.ProjectID
}

// ControlLedgerCorrection corrects, for Reason, exactly one of the event
// Event with EventFix and the decision Decision with DecisionFix.
type ControlLedgerCorrection struct {
	Reason      string
	Event       ids.EventID
	EventFix    *ControlEventFix
	Decision    ids.DecisionID
	DecisionFix *ControlDecisionFix
}

// ControlEventFix is what a correction changes of an event: its reason, its
// cause, and the texts of returned issues keyed by issue id. A nil member is
// unchanged; at least one member is set.
type ControlEventFix struct {
	Reason     *string
	Cause      *ControlEventCause
	IssueTexts map[string]string
}

// ControlEventCause is the new cause of an event: exactly one member is set.
// TrainReport is a positive merge-train report number.
type ControlEventCause struct {
	Event       ids.EventID
	Decision    ids.DecisionID
	Pending     ids.PendingID
	Run         ids.RunID
	TrainReport int64
	Control     ids.IdempotencyKey
}

// ControlDecisionFix is what a correction changes of a decision: its texts
// and its basis. A nil member is unchanged; at least one member is set.
type ControlDecisionFix struct {
	Question  *string
	Options   []string
	Choice    *string
	Rationale *string
	Undo      *string
	Basis     *ControlDecisionBasis
}

// ControlDecisionBasis is what an irreversible external action rests on,
// exactly one of a grant, by its identifier, and the user's answer to a
// pending item.
type ControlDecisionBasis struct {
	Grant   string
	Pending ids.PendingID
}

// ReconcileControls is intake's port to reconcile's control of marking an
// anomaly as known. The adapter belongs to the assembly.
type ReconcileControls interface {
	// MarkKnown marks the present anomaly whose key, as the query tools show
	// it, is anomaly as known for reason, passed as given; an anomaly already
	// known gets reason instead of its earlier one. It takes the tenant from
	// ctx, is called outside any transaction and takes no key. The reply is
	// ControlApplied, or ControlNotApplied with a fixed reason when no such
	// anomaly is present or the key does not parse, never ControlPending. A
	// reason reconcile refuses is an error wrapping ErrInvalidRequest; any
	// other error is a failure.
	MarkKnown(ctx context.Context, anomaly string, reason string) (ControlReply, error)
}
