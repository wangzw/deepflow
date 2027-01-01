// Package traintest provides a programmable double of the train's public
// interface. It has one function field per method; a method whose field is
// unset returns zero values and an error wrapping ErrNotScripted. Every call
// is recorded. It models no train rule.
package traintest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// ErrNotScripted is returned, wrapped, by a method whose function field is
// unset.
var ErrNotScripted = errors.New("traintest: method not scripted")

// Call is one recorded call; Args are the arguments after ctx and, for
// queries, after tx.
type Call struct {
	Method string
	Args   []any
}

// Fake is a double of train.Operations and train.Reader. It is safe for
// concurrent use.
type Fake struct {
	SetParamsFunc func(ctx context.Context, project ids.ProjectID, p train.Params) error
	SubmitFunc    func(ctx context.Context, req train.SubmitRequest) (train.SubmitResult, error)
	UpdateFunc    func(ctx context.Context, req train.UpdateRequest) (train.Outcome, error)
	AnswerFunc    func(ctx context.Context, req train.AnswerRequest) (train.Outcome, error)
	AlightFunc    func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error)
	HoldFunc      func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error)
	ReleaseFunc   func(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error)
	PauseFunc     func(ctx context.Context, project ids.ProjectID) error
	ResumeFunc    func(ctx context.Context, project ids.ProjectID) error

	ReadEventsFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error)
	TrainViewFunc          func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.TrainView, error)
	EntryFunc              func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (train.EntryDetail, error)
	ParamsFunc             func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.Params, error)
	SegmentHistoryFunc     func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) ([]train.SegmentView, error)
	BuildDurationsFunc     func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.BuildDuration, error)
	CheckDurationsFunc     func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.CheckDuration, error)
	UnavailablePeriodsFunc func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.UnavailablePeriod, error)
	BlockedActionsFunc     func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]train.BlockedAction, error)
	RecentEntriesFunc      func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, endedSince time.Time) ([]train.EntryView, error)
	EntriesByIDFunc        func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries []train.EntryID) ([]train.EntryView, error)
	SegmentsFunc           func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, segments []train.SegmentID) ([]train.SegmentView, error)

	ChangeSeqFunc  func() uint64
	WaitChangeFunc func(ctx context.Context, seen uint64) (uint64, error)

	mu    sync.Mutex
	calls []Call
}

var (
	_ train.Operations = (*Fake)(nil)
	_ train.Reader     = (*Fake)(nil)
)

// Calls returns every call so far, in order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

func (f *Fake) record(method string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, Call{Method: method, Args: args})
}

func notScripted(method string) error {
	return fmt.Errorf("%w: %s", ErrNotScripted, method)
}

// SetParams implements train.Operations.
func (f *Fake) SetParams(ctx context.Context, project ids.ProjectID, p train.Params) error {
	f.record("SetParams", project, p)
	if f.SetParamsFunc == nil {
		return notScripted("SetParams")
	}
	return f.SetParamsFunc(ctx, project, p)
}

// Submit implements train.Operations.
func (f *Fake) Submit(ctx context.Context, req train.SubmitRequest) (train.SubmitResult, error) {
	f.record("Submit", req)
	if f.SubmitFunc == nil {
		return train.SubmitResult{}, notScripted("Submit")
	}
	return f.SubmitFunc(ctx, req)
}

// Update implements train.Operations.
func (f *Fake) Update(ctx context.Context, req train.UpdateRequest) (train.Outcome, error) {
	f.record("Update", req)
	if f.UpdateFunc == nil {
		return "", notScripted("Update")
	}
	return f.UpdateFunc(ctx, req)
}

// Answer implements train.Operations.
func (f *Fake) Answer(ctx context.Context, req train.AnswerRequest) (train.Outcome, error) {
	f.record("Answer", req)
	if f.AnswerFunc == nil {
		return "", notScripted("Answer")
	}
	return f.AnswerFunc(ctx, req)
}

// Alight implements train.Operations.
func (f *Fake) Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	f.record("Alight", project, unit)
	if f.AlightFunc == nil {
		return "", notScripted("Alight")
	}
	return f.AlightFunc(ctx, project, unit)
}

// Hold implements train.Operations.
func (f *Fake) Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	f.record("Hold", project, unit)
	if f.HoldFunc == nil {
		return "", notScripted("Hold")
	}
	return f.HoldFunc(ctx, project, unit)
}

// Release implements train.Operations.
func (f *Fake) Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	f.record("Release", project, unit)
	if f.ReleaseFunc == nil {
		return "", notScripted("Release")
	}
	return f.ReleaseFunc(ctx, project, unit)
}

// Pause implements train.Operations.
func (f *Fake) Pause(ctx context.Context, project ids.ProjectID) error {
	f.record("Pause", project)
	if f.PauseFunc == nil {
		return notScripted("Pause")
	}
	return f.PauseFunc(ctx, project)
}

// Resume implements train.Operations.
func (f *Fake) Resume(ctx context.Context, project ids.ProjectID) error {
	f.record("Resume", project)
	if f.ResumeFunc == nil {
		return notScripted("Resume")
	}
	return f.ResumeFunc(ctx, project)
}

// ReadEvents implements train.Reader.
func (f *Fake) ReadEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error) {
	f.record("ReadEvents", project, after, limit)
	if f.ReadEventsFunc == nil {
		return nil, notScripted("ReadEvents")
	}
	return f.ReadEventsFunc(ctx, tx, project, after, limit)
}

// TrainView implements train.Reader.
func (f *Fake) TrainView(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.TrainView, error) {
	f.record("TrainView", project)
	if f.TrainViewFunc == nil {
		return train.TrainView{}, notScripted("TrainView")
	}
	return f.TrainViewFunc(ctx, tx, project)
}

// Entry implements train.Reader.
func (f *Fake) Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (train.EntryDetail, error) {
	f.record("Entry", project, unit)
	if f.EntryFunc == nil {
		return train.EntryDetail{}, notScripted("Entry")
	}
	return f.EntryFunc(ctx, tx, project, unit)
}

// Params implements train.Reader.
func (f *Fake) Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.Params, error) {
	f.record("Params", project)
	if f.ParamsFunc == nil {
		return train.Params{}, notScripted("Params")
	}
	return f.ParamsFunc(ctx, tx, project)
}

// SegmentHistory implements train.Reader.
func (f *Fake) SegmentHistory(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) ([]train.SegmentView, error) {
	f.record("SegmentHistory", project, unit)
	if f.SegmentHistoryFunc == nil {
		return nil, notScripted("SegmentHistory")
	}
	return f.SegmentHistoryFunc(ctx, tx, project, unit)
}

// BuildDurations implements train.Reader.
func (f *Fake) BuildDurations(ctx context.Context, tx *gorm.DB, flt train.Filter) ([]train.BuildDuration, error) {
	f.record("BuildDurations", flt)
	if f.BuildDurationsFunc == nil {
		return nil, notScripted("BuildDurations")
	}
	return f.BuildDurationsFunc(ctx, tx, flt)
}

// CheckDurations implements train.Reader.
func (f *Fake) CheckDurations(ctx context.Context, tx *gorm.DB, flt train.Filter) ([]train.CheckDuration, error) {
	f.record("CheckDurations", flt)
	if f.CheckDurationsFunc == nil {
		return nil, notScripted("CheckDurations")
	}
	return f.CheckDurationsFunc(ctx, tx, flt)
}

// UnavailablePeriods implements train.Reader.
func (f *Fake) UnavailablePeriods(ctx context.Context, tx *gorm.DB, flt train.Filter) ([]train.UnavailablePeriod, error) {
	f.record("UnavailablePeriods", flt)
	if f.UnavailablePeriodsFunc == nil {
		return nil, notScripted("UnavailablePeriods")
	}
	return f.UnavailablePeriodsFunc(ctx, tx, flt)
}

// BlockedActions implements train.Reader.
func (f *Fake) BlockedActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]train.BlockedAction, error) {
	f.record("BlockedActions", project)
	if f.BlockedActionsFunc == nil {
		return nil, notScripted("BlockedActions")
	}
	return f.BlockedActionsFunc(ctx, tx, project)
}

// RecentEntries implements train.Reader.
func (f *Fake) RecentEntries(ctx context.Context, tx *gorm.DB, project ids.ProjectID, endedSince time.Time) ([]train.EntryView, error) {
	f.record("RecentEntries", project, endedSince)
	if f.RecentEntriesFunc == nil {
		return nil, notScripted("RecentEntries")
	}
	return f.RecentEntriesFunc(ctx, tx, project, endedSince)
}

// EntriesByID implements train.Reader.
func (f *Fake) EntriesByID(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries []train.EntryID) ([]train.EntryView, error) {
	f.record("EntriesByID", project, entries)
	if f.EntriesByIDFunc == nil {
		return nil, notScripted("EntriesByID")
	}
	return f.EntriesByIDFunc(ctx, tx, project, entries)
}

// Segments implements train.Reader.
func (f *Fake) Segments(ctx context.Context, tx *gorm.DB, project ids.ProjectID, segments []train.SegmentID) ([]train.SegmentView, error) {
	f.record("Segments", project, segments)
	if f.SegmentsFunc == nil {
		return nil, notScripted("Segments")
	}
	return f.SegmentsFunc(ctx, tx, project, segments)
}

// ChangeSeq implements changeseq.Waiter; unscripted it returns 0.
func (f *Fake) ChangeSeq() uint64 {
	f.record("ChangeSeq")
	if f.ChangeSeqFunc == nil {
		return 0
	}
	return f.ChangeSeqFunc()
}

// WaitChange implements changeseq.Waiter; unscripted it blocks until ctx
// ends and returns ctx.Err().
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	f.record("WaitChange", seen)
	if f.WaitChangeFunc == nil {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return f.WaitChangeFunc(ctx, seen)
}
