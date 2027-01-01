package intake

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DigestLedger is the digest's read of ledger's pending-item changes,
// implemented by the assembly over ledger. Both methods read in tx with the
// tenant of ctx. Change numbers are allocated in ledger's writing
// transaction, so their order is commit order. Any error is a failure of
// ledger.
type DigestLedger interface {
	// PendingTail returns the number of the last committed pending-item
	// change, 0 when there is none.
	PendingTail(ctx context.Context, tx *gorm.DB) (uint64, error)

	// PendingChanges returns the changes of kinds pending-raised and
	// pending-withdrawn numbered in (after, upTo], ascending, at most limit
	// (positive). An empty project means every project.
	PendingChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, project ids.ProjectID, limit int) ([]PendingChange, error)
}

// PendingChangeKind is what happened to a pending item; the assembly maps
// ledger's change kinds to it.
type PendingChangeKind string

const (
	// PendingRaised is a pending item raised.
	PendingRaised PendingChangeKind = "raised"
	// PendingWithdrawn is a pending item withdrawn.
	PendingWithdrawn PendingChangeKind = "withdrawn"
)

// PendingChange is one pending-item change, filled by the assembly from
// ledger.
type PendingChange struct {
	// Pos is the change number.
	Pos uint64
	// Kind is what happened.
	Kind PendingChangeKind
	// Pending identifies the pending item.
	Pending string
	// Item is the ledger item the pending item is on, empty when it is on a
	// project.
	Item ids.ItemID
	// Project is the project of the pending item.
	Project ids.ProjectID
	// Title is the pending item's question.
	Title string
	// Open is whether the pending item is open now, not at the change.
	Open bool
}

// DigestAnomalies is the digest's read of reconcile's anomaly record
// changes, implemented by the assembly over reconcile. Both methods read in
// tx with the tenant of ctx. Positions are allocated in reconcile's writing
// transaction, so their order is commit order. Any error is a failure of
// reconcile.
type DigestAnomalies interface {
	// AnomalyTail returns the position of the last committed record change,
	// 0 when there is none.
	AnomalyTail(ctx context.Context, tx *gorm.DB) (uint64, error)

	// AnomalyChanges returns the record changes positioned in (after, upTo],
	// ascending, at most limit (positive).
	AnomalyChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]AnomalyChange, error)
}

// AnomalyChangeKind is what happened to an anomaly; the assembly maps
// reconcile's record changes to it.
type AnomalyChangeKind string

const (
	// AnomalyAppeared is an anomaly that appeared.
	AnomalyAppeared AnomalyChangeKind = "appeared"
	// AnomalyCleared is an anomaly that cleared.
	AnomalyCleared AnomalyChangeKind = "cleared"
)

// AnomalyChange is one anomaly record change, filled by the assembly from
// reconcile.
type AnomalyChange struct {
	// Pos is the record change's position.
	Pos uint64
	// Kind is what happened.
	Kind AnomalyChangeKind
	// Key is the anomaly's cause key.
	Key string
	// Projects are the distinct projects of the affected objects, empty for
	// an anomaly of the service.
	Projects []ids.ProjectID
	// Title describes the anomaly.
	Title string
	// Present is whether the anomaly is present now, not at the change.
	Present bool
}

// DigestControls is the digest's read of flow's control records,
// implemented by the assembly over flow. Both methods read in tx with the
// tenant of ctx. Positions are allocated in flow's writing transaction, so
// their order is commit order. Any error is a failure of flow.
type DigestControls interface {
	// ControlTail returns the position of the last committed control record
	// change, 0 when there is none.
	ControlTail(ctx context.Context, tx *gorm.DB) (uint64, error)

	// ControlChanges returns the control record changes positioned in
	// (after, upTo], ascending, at most limit (positive), of every
	// conversation and project, leaving out the records of tells and of
	// conversation discards.
	ControlChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]ControlChange, error)
}

// ControlChangeKind says whether a control change is the record made at the
// call or a later result; the assembly maps flow's records to it.
type ControlChangeKind string

const (
	// ControlRecorded is the record made at the call, with the outcome it
	// had when the call returned.
	ControlRecorded ControlChangeKind = "recorded"
	// ControlResulted is a result that arrived after the call returned.
	ControlResulted ControlChangeKind = "resulted"
)

// ControlChange is one control record change, filled by the assembly from
// flow.
type ControlChange struct {
	// Pos is the change's position.
	Pos uint64
	// Kind says whether this is the record or a later result.
	Kind ControlChangeKind
	// Key is the control's key as intake passed it to flow,
	// "<conversation>:<caller key>".
	Key string
	// Conversation is the conversation the control was made from, empty
	// when it was not made from a conversation.
	Conversation ids.ConversationID
	// Project is the project the control acts on, empty when none.
	Project ids.ProjectID
	// Control names the control.
	Control string
	// Target names what the control acts on.
	Target string
	// Outcome is the control's outcome at this change.
	Outcome ControlOutcome
	// Reason explains the outcome, empty when there is nothing to explain.
	Reason string
}
