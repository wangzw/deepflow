package decisions

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Config holds what New needs.
type Config struct {
	// Runner runs every mutation; it is required.
	Runner model.Runner
}

// Writer implements the decision, pending item, correction and deletion
// methods of ledger.Writer.
type Writer struct {
	runner model.Runner
}

// writer is the part of ledger.Writer that Writer implements.
type writer interface {
	RecordDecision(ctx context.Context, tx *gorm.DB, in ledger.DecisionInput) (ledger.DecisionResult, error)
	RaisePending(ctx context.Context, tx *gorm.DB, in ledger.PendingInput) (ledger.PendingResult, error)
	NotePending(ctx context.Context, tx *gorm.DB, in ledger.PendingNoteInput) (ledger.Outcome, error)
	AnswerPending(ctx context.Context, tx *gorm.DB, in ledger.PendingAnswerInput) (ledger.Outcome, error)
	WithdrawPending(ctx context.Context, tx *gorm.DB, in ledger.PendingWithdrawInput) (ledger.Outcome, error)
	Correct(ctx context.Context, tx *gorm.DB, in ledger.CorrectionInput) (ledger.Outcome, error)
	DeleteEvent(ctx context.Context, tx *gorm.DB, in ledger.DeleteInput) (ledger.Outcome, error)
}

var _ writer = (*Writer)(nil)

// New returns a Writer that runs its mutations with cfg.Runner.
func New(cfg Config) (*Writer, error) {
	if cfg.Runner == nil {
		return nil, errors.New("decisions: Config.Runner is required")
	}
	return &Writer{runner: cfg.Runner}, nil
}

// RecordDecision registers a decision. A repeat of a session's decision
// returns the earlier identifier with Duplicate set.
func (w *Writer) RecordDecision(ctx context.Context, tx *gorm.DB, in ledger.DecisionInput) (ledger.DecisionResult, error) {
	a, err := w.runner.Run(ctx, tx, recordDecision{in})
	if err != nil {
		return ledger.DecisionResult{}, err
	}
	if d := a.Writes.Duplicate; d.Kind == ledger.RecordKindDecision {
		return ledger.DecisionResult{Decision: ids.DecisionID(d.ID), Duplicate: true, Changed: a.Changed}, nil
	}
	if len(a.Writes.Decisions) == 0 {
		return ledger.DecisionResult{Changed: a.Changed}, nil
	}
	return ledger.DecisionResult{Decision: a.Writes.Decisions[0].ID, Changed: a.Changed}, nil
}

// RaisePending raises a pending item and returns its identifier.
func (w *Writer) RaisePending(ctx context.Context, tx *gorm.DB, in ledger.PendingInput) (ledger.PendingResult, error) {
	a, err := w.runner.Run(ctx, tx, raisePending{in})
	if err != nil {
		return ledger.PendingResult{}, err
	}
	if len(a.Writes.Pendings) == 0 {
		return ledger.PendingResult{Changed: a.Changed}, nil
	}
	return ledger.PendingResult{Pending: a.Writes.Pendings[0].ID, Changed: a.Changed}, nil
}

// NotePending adds the engine's note to a pending item.
func (w *Writer) NotePending(ctx context.Context, tx *gorm.DB, in ledger.PendingNoteInput) (ledger.Outcome, error) {
	return w.outcome(ctx, tx, notePending{in})
}

// AnswerPending records the answer to a pending item. The same answer again
// changes nothing; a different one fails with *ledger.AnsweredError.
func (w *Writer) AnswerPending(ctx context.Context, tx *gorm.DB, in ledger.PendingAnswerInput) (ledger.Outcome, error) {
	return w.outcome(ctx, tx, answerPending{in})
}

// WithdrawPending withdraws a pending item. Withdrawing it again changes
// nothing.
func (w *Writer) WithdrawPending(ctx context.Context, tx *gorm.DB, in ledger.PendingWithdrawInput) (ledger.Outcome, error) {
	return w.outcome(ctx, tx, withdrawPending{in})
}

// Correct corrects one event or one decision. Values equal to the current
// ones change nothing.
func (w *Writer) Correct(ctx context.Context, tx *gorm.DB, in ledger.CorrectionInput) (ledger.Outcome, error) {
	return w.outcome(ctx, tx, correct{in})
}

// DeleteEvent marks an event deleted. Deleting it again changes nothing.
func (w *Writer) DeleteEvent(ctx context.Context, tx *gorm.DB, in ledger.DeleteInput) (ledger.Outcome, error) {
	return w.outcome(ctx, tx, deleteEvent{in})
}

// outcome runs m and reports whether it changed anything and the items whose
// records it changed.
func (w *Writer) outcome(ctx context.Context, tx *gorm.DB, m model.Mutation) (ledger.Outcome, error) {
	a, err := w.runner.Run(ctx, tx, m)
	if err != nil {
		return ledger.Outcome{}, err
	}
	return ledger.Outcome{Applied: len(a.Changes) > 0, Changed: a.Changed}, nil
}
