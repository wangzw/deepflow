package port

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Ledger is agent's view of ledger. Its writes happen in agent's own
// transaction.
type Ledger interface {
	// Item returns what agent needs to know about an item; it returns
	// ErrUnknownItem when there is none. A nil tx reads in a read-only
	// transaction of its own.
	Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (ItemInfo, error)

	// RecordWorkItem records a work item's started or completed event and
	// reports whether it was a duplicate.
	RecordWorkItem(ctx context.Context, tx *gorm.DB, r WorkItemReport) (duplicate bool, err error)

	// RecordDecision records a decision. The bool is true for a duplicate by
	// content within SessionRuns. It returns *TextFormatError when ledger
	// refuses the text.
	RecordDecision(ctx context.Context, tx *gorm.DB, d DecisionInput) (ids.DecisionID, bool, error)

	// Decision returns how a decision was recorded; it returns
	// ErrUnknownDecision when there is none.
	Decision(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (DecisionRecord, error)

	// CorrectDecision corrects a decision. It returns *TextFormatError when
	// ledger refuses the text.
	CorrectDecision(ctx context.Context, tx *gorm.DB, c DecisionCorrection) error
}

// ItemInfo is an item as agent needs it.
type ItemInfo struct {
	ID      ids.ItemID
	Kind    ItemKind
	Project ids.ProjectID
	// Task is the task itself for a task, the owning task otherwise.
	Task ids.ItemID
	// Unit is the unit itself for a unit, the parent unit for a work item
	// and empty for a task.
	Unit ids.ItemID
}

// ItemKind is the kind of a ledger item.
type ItemKind string

// Item kinds.
const (
	ItemTask     ItemKind = "task"
	ItemUnit     ItemKind = "unit"
	ItemWorkItem ItemKind = "work_item"
)

var itemKinds = []ItemKind{ItemTask, ItemUnit, ItemWorkItem}

// Valid reports whether k is one of the constants.
func (k ItemKind) Valid() bool { return slices.Contains(itemKinds, k) }

// ParseItemKind accepts exactly the constants' text.
func ParseItemKind(s string) (ItemKind, error) {
	return parseEnum("item kind", s, itemKinds)
}

// WorkItemReport is a work item event reported by a run.
type WorkItemReport struct {
	Item  ids.ItemID
	Event WorkItemEvent
	Run   ids.RunID
}

// WorkItemEvent is the event a run reports on a work item.
type WorkItemEvent string

// Work item events.
const (
	WorkItemStarted   WorkItemEvent = "started"
	WorkItemCompleted WorkItemEvent = "completed"
)

var workItemEvents = []WorkItemEvent{WorkItemStarted, WorkItemCompleted}

// Valid reports whether e is one of the constants.
func (e WorkItemEvent) Valid() bool { return slices.Contains(workItemEvents, e) }

// ParseWorkItemEvent accepts exactly the constants' text.
func ParseWorkItemEvent(s string) (WorkItemEvent, error) {
	return parseEnum("work item event", s, workItemEvents)
}

// DecisionContent is the session-sourced part of a decision. A nil Basis
// means the decision rests on neither a grant nor a pending item.
type DecisionContent struct {
	Question       string
	Options        []string
	Choice         string
	Rationale      string
	Undo           string
	Basis          *DecisionBasis
	RejectedIssues []string
}

// DecisionBasis is what a decision rests on: a grant recorded by flow or the
// user's answer to a pending item, exactly one of the two. It has the shape
// of kinds.Basis in a result and of ledger.Basis.
type DecisionBasis struct {
	Grant   string
	Pending ids.PendingID
}

// DecisionInput is a decision to record.
type DecisionInput struct {
	Project     ids.ProjectID
	Item        ids.ItemID
	Run         ids.RunID
	SessionRuns []ids.RunID
	DecisionContent
}

// DecisionRecord is how a decision was recorded.
type DecisionRecord struct {
	// Run is the run that recorded the decision.
	Run ids.RunID
	// RegisteredByTool is true when a session recorded the decision through
	// agent's decision tool, that is through RecordDecision, and false for
	// any other decision, such as one in a run's result.
	RegisteredByTool bool
}

// DecisionCorrection corrects a recorded decision.
type DecisionCorrection struct {
	Decision ids.DecisionID
	Run      ids.RunID
	Content  DecisionContent
	Reason   string
}
