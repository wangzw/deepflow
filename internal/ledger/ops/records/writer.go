package records

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Config is what New needs; every member is required.
type Config struct {
	Runner     model.Runner
	Derivation Derivation
	Cycles     Cycles
}

// Writer implements the wait, hold, plan version, submission and change size
// methods of ledger.Writer. It does not validate the tenant or the
// transaction; the Runner does.
type Writer struct {
	runner     model.Runner
	derivation Derivation
	cycles     Cycles
}

// New returns a Writer, or an error when a member of cfg is nil.
func New(cfg Config) (*Writer, error) {
	switch {
	case cfg.Runner == nil:
		return nil, errors.New("records: Config.Runner is nil")
	case cfg.Derivation == nil:
		return nil, errors.New("records: Config.Derivation is nil")
	case cfg.Cycles == nil:
		return nil, errors.New("records: Config.Cycles is nil")
	}
	return &Writer{runner: cfg.Runner, derivation: cfg.Derivation, cycles: cfg.Cycles}, nil
}

// errNoWrite is returned when a mutation that must write a record returned
// none, which is a defect of the mutation or the Runner.
var errNoWrite = errors.New("records: the write lacks the record the result needs")

// run runs m and returns what the Runner applied; its error, and the error
// of the mutation, come back unchanged.
func (w *Writer) run(ctx context.Context, tx *gorm.DB, m model.Mutation) (model.Applied, error) {
	return w.runner.Run(ctx, tx, m)
}

// outcome maps what the Runner applied to an Outcome.
func outcome(a model.Applied, err error) (ledger.Outcome, error) {
	if err != nil {
		return ledger.Outcome{}, err
	}
	return ledger.Outcome{Applied: len(a.Changes) > 0, Changed: a.Changed}, nil
}

// StartWait registers a unit's wait on another unit. It fails with ErrForm
// for a malformed By, a blank reason, a waiting item or a counterpart that is
// not a unit, with ErrEnded when the unit has ended, with *NotFoundError or
// *TargetNotFoundError for a missing item or cause, with *TextError for a
// text that does not fit its field, and with *CycleError when the wait closes
// a cycle.
func (w *Writer) StartWait(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &startWait{in: in, derivation: w.derivation, cycles: w.cycles}))
}

// CancelWait cancels a unit's wait. It fails with ErrForm for a malformed By
// or a blank reason, with *NotFoundError when the unit or any wait record of
// the pair is missing, with *TargetNotFoundError for a missing cause and with
// *TextError for a text that does not fit its field.
func (w *Writer) CancelWait(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &cancelWait{in: in}))
}

// PlaceHold places a hold on a unit or task. It fails with ErrForm for a
// malformed By, a blank reason, an awaiting that names both a pending item
// and a change, or an item that is a work item, with ErrEnded when the item
// has ended, with *NotFoundError or *TargetNotFoundError for a missing item,
// counterpart, awaited pending item or cause, and with *TextError.
func (w *Writer) PlaceHold(ctx context.Context, tx *gorm.DB, in ledger.HoldInput) (ledger.HoldResult, error) {
	a, err := w.run(ctx, tx, &placeHold{in: in, derivation: w.derivation})
	if err != nil {
		return ledger.HoldResult{}, err
	}
	if len(a.Writes.Holds) == 0 {
		return ledger.HoldResult{}, errNoWrite
	}
	return ledger.HoldResult{Hold: a.Writes.Holds[0].ID, Changed: a.Changed}, nil
}

// UpdateHold changes what a hold waits for. It fails with ErrForm for a
// malformed By or awaiting, or a released hold, with *NotFoundError for a
// missing hold or awaited pending item, with *TargetNotFoundError for a
// missing cause and with *TextError.
func (w *Writer) UpdateHold(ctx context.Context, tx *gorm.DB, in ledger.HoldUpdateInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &updateHold{in: in}))
}

// ReleaseHold releases a hold. It fails with ErrForm for a malformed By or a
// blank reason, with *NotFoundError for a missing hold, with
// *TargetNotFoundError for a missing cause and with *TextError.
func (w *Writer) ReleaseHold(ctx context.Context, tx *gorm.DB, in ledger.HoldReleaseInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &releaseHold{in: in}))
}

// RegisterPlanVersion registers the next version of a unit's plan or of a
// task's interface list. It fails with ErrForm for a malformed By, a blank
// field or an item that is a work item, with ErrEnded when the item has
// ended, with *NotFoundError or *TargetNotFoundError for a missing item or
// cause and with *TextError.
func (w *Writer) RegisterPlanVersion(ctx context.Context, tx *gorm.DB, in ledger.PlanVersionInput) (ledger.PlanVersionResult, error) {
	a, err := w.run(ctx, tx, &registerPlanVersion{in: in, derivation: w.derivation})
	if err != nil {
		return ledger.PlanVersionResult{}, err
	}
	if len(a.Writes.PlanVersions) == 0 || len(a.Writes.Events) == 0 {
		return ledger.PlanVersionResult{}, errNoWrite
	}
	return ledger.PlanVersionResult{
		Version: a.Writes.PlanVersions[0].Version, Event: a.Writes.Events[0].ID, Changed: a.Changed,
	}, nil
}

// RegisterSubmission registers a submission of a unit. It fails with ErrForm
// for a malformed By, a unit that is not a unit, a blank field or a size that
// does not fit its commits, with ErrEnded when the unit has ended, with
// *NotFoundError when the unit or the plan version is missing, with
// *TargetNotFoundError for a missing cause and with *TextError.
func (w *Writer) RegisterSubmission(ctx context.Context, tx *gorm.DB, in ledger.SubmissionInput) (ledger.SubmissionResult, error) {
	a, err := w.run(ctx, tx, &registerSubmission{in: in, derivation: w.derivation})
	if err != nil {
		return ledger.SubmissionResult{}, err
	}
	if len(a.Writes.Submissions) == 0 || len(a.Writes.Events) == 0 {
		return ledger.SubmissionResult{}, errNoWrite
	}
	return ledger.SubmissionResult{
		Submission: a.Writes.Submissions[0].ID, Event: a.Writes.Events[0].ID, Changed: a.Changed,
	}, nil
}

// RepointSubmission points a submission at another plan version of its unit.
// It fails with ErrForm for a malformed By, with *NotFoundError when the
// submission or the plan version is missing, with *TargetNotFoundError for a
// missing cause and with *TextError.
func (w *Writer) RepointSubmission(ctx context.Context, tx *gorm.DB, in ledger.RepointInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &repointSubmission{in: in, derivation: w.derivation}))
}

// RecordSize records the change size of a landed event. It fails with
// ErrForm for a malformed By, an event that is not a landed event, a
// negative count or a size that differs from the recorded one, with
// *NotFoundError for a missing or deleted event, with *TargetNotFoundError for a missing
// cause and with *TextError.
func (w *Writer) RecordSize(ctx context.Context, tx *gorm.DB, in ledger.SizeInput) (ledger.Outcome, error) {
	return outcome(w.run(ctx, tx, &recordSize{in: in}))
}
