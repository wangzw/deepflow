package porttest

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Train is a programmable port.Train. ValidateParams is called without a
// tenant check.
type Train struct {
	ChangeSeqFunc      func() uint64
	WaitChangeFunc     func(ctx context.Context, seen uint64) (uint64, error)
	SetParamsFunc      func(ctx context.Context, project ids.ProjectID, p port.TrainParams) error
	ValidateParamsFunc func(p port.TrainParams) error
	SubmitFunc         func(ctx context.Context, req port.SubmitRequest) (port.SubmitResult, error)
	UpdateFunc         func(ctx context.Context, req port.UpdateRequest) (port.TrainOutcome, error)
	AnswerFunc         func(ctx context.Context, req port.AnswerRequest) (port.TrainOutcome, error)
	AlightFunc         func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error)
	HoldFunc           func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error)
	ReleaseFunc        func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error)
	PauseFunc          func(ctx context.Context, project ids.ProjectID) error
	ResumeFunc         func(ctx context.Context, project ids.ProjectID) error
	EventsFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.TrainEvent, error)
	TargetBranchesFunc func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.TargetBranchState, error)
	EntryFunc          func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (port.TrainEntry, error)
	ParamsFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.TrainParams, error)

	rec recorder
}

var _ port.Train = (*Train)(nil)

// Calls returns every call so far in order, failed ones included.
func (t *Train) Calls() []Call { return t.rec.snapshot() }

// ChangeSeq implements port.Train.
func (t *Train) ChangeSeq() uint64 { return changeSeq(&t.rec, t.ChangeSeqFunc) }

// WaitChange implements port.Train.
func (t *Train) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return waitChange(ctx, &t.rec, t.WaitChangeFunc, seen)
}

// SetParams implements port.Train.
func (t *Train) SetParams(ctx context.Context, project ids.ProjectID, p port.TrainParams) error {
	f := t.SetParamsFunc
	if err := t.rec.enter(ctx, "SetParams", nil, f != nil, project, p); err != nil {
		return err
	}
	return f(ctx, project, p)
}

// Submit implements port.Train.
func (t *Train) Submit(ctx context.Context, req port.SubmitRequest) (port.SubmitResult, error) {
	f := t.SubmitFunc
	if err := t.rec.enter(ctx, "Submit", nil, f != nil, req); err != nil {
		return port.SubmitResult{}, err
	}
	return f(ctx, req)
}

// Update implements port.Train.
func (t *Train) Update(ctx context.Context, req port.UpdateRequest) (port.TrainOutcome, error) {
	f := t.UpdateFunc
	if err := t.rec.enter(ctx, "Update", nil, f != nil, req); err != nil {
		return "", err
	}
	return f(ctx, req)
}

// Answer implements port.Train.
func (t *Train) Answer(ctx context.Context, req port.AnswerRequest) (port.TrainOutcome, error) {
	f := t.AnswerFunc
	if err := t.rec.enter(ctx, "Answer", nil, f != nil, req); err != nil {
		return "", err
	}
	return f(ctx, req)
}

// Alight implements port.Train.
func (t *Train) Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	f := t.AlightFunc
	if err := t.rec.enter(ctx, "Alight", nil, f != nil, project, unit); err != nil {
		return "", err
	}
	return f(ctx, project, unit)
}

// Hold implements port.Train.
func (t *Train) Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	f := t.HoldFunc
	if err := t.rec.enter(ctx, "Hold", nil, f != nil, project, unit); err != nil {
		return "", err
	}
	return f(ctx, project, unit)
}

// Release implements port.Train.
func (t *Train) Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	f := t.ReleaseFunc
	if err := t.rec.enter(ctx, "Release", nil, f != nil, project, unit); err != nil {
		return "", err
	}
	return f(ctx, project, unit)
}

// Pause implements port.Train.
func (t *Train) Pause(ctx context.Context, project ids.ProjectID) error {
	f := t.PauseFunc
	if err := t.rec.enter(ctx, "Pause", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// Resume implements port.Train.
func (t *Train) Resume(ctx context.Context, project ids.ProjectID) error {
	f := t.ResumeFunc
	if err := t.rec.enter(ctx, "Resume", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// Events implements port.Train.
func (t *Train) Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.TrainEvent, error) {
	f := t.EventsFunc
	if err := t.rec.enter(ctx, "Events", tx, f != nil, project, after, limit); err != nil {
		return nil, err
	}
	return f(ctx, tx, project, after, limit)
}

// TargetBranches implements port.Train.
func (t *Train) TargetBranches(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.TargetBranchState, error) {
	f := t.TargetBranchesFunc
	if err := t.rec.enter(ctx, "TargetBranches", tx, f != nil, project); err != nil {
		return nil, err
	}
	return f(ctx, tx, project)
}

// Entry implements port.Train.
func (t *Train) Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (port.TrainEntry, error) {
	f := t.EntryFunc
	if err := t.rec.enter(ctx, "Entry", tx, f != nil, project, unit); err != nil {
		return port.TrainEntry{}, err
	}
	return f(ctx, tx, project, unit)
}

// ValidateParams implements port.Train.
func (t *Train) ValidateParams(p port.TrainParams) error {
	f := t.ValidateParamsFunc
	if err := t.rec.enterAnyTenant("ValidateParams", f != nil, p); err != nil {
		return err
	}
	return f(p)
}

// Params implements port.Train.
func (t *Train) Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.TrainParams, error) {
	f := t.ParamsFunc
	if err := t.rec.enter(ctx, "Params", tx, f != nil, project); err != nil {
		return port.TrainParams{}, err
	}
	return f(ctx, tx, project)
}
