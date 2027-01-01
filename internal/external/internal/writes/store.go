// Package writes records every forge write of flow and train, keeps it from
// taking effect twice under one idempotency key, and reads conclusions,
// heads, containment and capacity on the spot for train.
//
// Its Store port is the part of external's tables the write path needs; the
// SQL store implements it, and writestest provides a fake and the contract
// suite both satisfy.
package writes

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// State is the state of a write record.
type State string

// The record states.
const (
	// StateSent means the intent was committed and no definite result is
	// known.
	StateSent State = "sent"
	// StateSucceeded means the operation took effect; it is final.
	StateSucceeded State = "succeeded"
	// StateFailed means the operation is known not to have taken effect.
	StateFailed State = "failed"
)

// Valid reports whether s is one of the listed states.
func (s State) Valid() bool {
	switch s {
	case StateSent, StateSucceeded, StateFailed:
		return true
	}
	return false
}

// Record is the record of one write under an idempotency key.
type Record struct {
	// Key is the idempotency key.
	Key ids.IdempotencyKey
	// Project is the project written to.
	Project ids.ProjectID
	// Op is the operation.
	Op forge.Op
	// Digest covers the project and the operation.
	Digest string
	// State is the record's state.
	State State
	// Sent is when the intent was committed and, for retry-check, the re-run
	// count read before the send. Sent.At is zero for a record that was never
	// sent.
	Sent forge.Sent
	// Outcome is set for StateSucceeded.
	Outcome forge.Outcome
	// Failure and Text describe a StateFailed record; Text contains no token.
	Failure external.Cause
	Text    string
}

// Store is what the write path needs from external's tables. Every method's
// context carries the tenant; a context without one returns an error that
// matches none of external's sentinels.
type Store interface {
	// Record returns the record under key and whether there is one.
	Record(ctx context.Context, key ids.IdempotencyKey) (Record, bool, error)

	// Put inserts or replaces the record of r.Key in one transaction. A
	// record already in StateSucceeded is final: Put returns an error and
	// changes nothing. A non-nil issue, for a succeeded open-issue, maps
	// issue.Item of r.Project to issue.Issue with issue.Open in the same
	// transaction; an item already mapped keeps its issue. A failing Put
	// writes nothing. An empty key or an invalid state gives
	// external.ErrInvalid.
	Put(ctx context.Context, r Record, issue *external.IssueState) error

	// IssueOf returns the issue recorded for the item in the project.
	IssueOf(ctx context.Context, project ids.ProjectID, item ids.ItemID) (external.IssueRef, bool, error)

	// PendingOpens returns the open-issue records of the item in the project
	// in StateSent, earliest Sent.At first.
	PendingOpens(ctx context.Context, project ids.ProjectID, item ids.ItemID) ([]Record, error)

	// ClosedByService reports whether a close-check-request record for req
	// (compared by Ref) in the project is in StateSent or StateSucceeded.
	ClosedByService(ctx context.Context, project ids.ProjectID, req external.CheckRequestRef) (bool, error)

	// AddTargetBranch records branch as a target branch of the project;
	// recording it again returns nil.
	AddTargetBranch(ctx context.Context, project ids.ProjectID, branch string) error
}
