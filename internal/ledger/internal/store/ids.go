package store

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// IDs gives new identifiers of the types the ledger assigns, each from ids.New.
// The Runner builds model.Env with it.
type IDs struct{}

var _ model.IDSource = IDs{}

// ItemID returns a new item identifier.
func (IDs) ItemID() ids.ItemID { return ids.New[ids.ItemID]() }

// EventID returns a new event identifier.
func (IDs) EventID() ids.EventID { return ids.New[ids.EventID]() }

// HoldID returns a new hold identifier.
func (IDs) HoldID() ids.HoldID { return ids.New[ids.HoldID]() }

// SubmissionID returns a new submission identifier.
func (IDs) SubmissionID() ids.SubmissionID { return ids.New[ids.SubmissionID]() }

// ApprovalID returns a new approval identifier.
func (IDs) ApprovalID() ids.ApprovalID { return ids.New[ids.ApprovalID]() }

// DecisionID returns a new decision identifier.
func (IDs) DecisionID() ids.DecisionID { return ids.New[ids.DecisionID]() }

// PendingID returns a new pending item identifier.
func (IDs) PendingID() ids.PendingID { return ids.New[ids.PendingID]() }
