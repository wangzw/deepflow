// Package ledgertest provides a test double of ledger.Ledger for the tests of
// its callers.
//
// Every call is recorded first. A call whose ctx carries no tenant then returns
// zero values and an error wrapping tenant.ErrNoTenantInContext without running
// the field; ChangeSeq and WaitChange check no tenant. A call whose field is
// unset returns zero values and an error wrapping ErrNotScripted, except that
// ChangeSeq returns 0 and WaitChange blocks until ctx ends and returns
// ctx.Err().
package ledgertest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ErrNotScripted is wrapped by the error of a method whose function field is
// unset.
var ErrNotScripted = errors.New("ledgertest: method not scripted")

// Call is one recorded call. Args are the arguments after ctx and tx; Tx is the
// pointer passed, nil included.
type Call struct {
	Method string
	Tx     *gorm.DB
	Args   []any
}

// Fake is a ledger.Ledger whose every method runs the function field of its
// name, with the recording, tenant check and unset results of the package
// comment. It models no ledger rule. The zero value is ready to use and it is
// safe for concurrent use; set the fields before the first call.
type Fake struct {
	CreateItemsFunc         func(ctx context.Context, tx *gorm.DB, in ledger.CreateInput) (ledger.CreateResult, error)
	RecordEventFunc         func(ctx context.Context, tx *gorm.DB, in ledger.EventInput) (ledger.EventResult, error)
	ReportWorkItemFunc      func(ctx context.Context, tx *gorm.DB, in ledger.WorkItemInput) (ledger.EventResult, error)
	UpdateItemFunc          func(ctx context.Context, tx *gorm.DB, in ledger.UpdateInput) (ledger.Outcome, error)
	StartWaitFunc           func(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error)
	CancelWaitFunc          func(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error)
	PlaceHoldFunc           func(ctx context.Context, tx *gorm.DB, in ledger.HoldInput) (ledger.HoldResult, error)
	UpdateHoldFunc          func(ctx context.Context, tx *gorm.DB, in ledger.HoldUpdateInput) (ledger.Outcome, error)
	ReleaseHoldFunc         func(ctx context.Context, tx *gorm.DB, in ledger.HoldReleaseInput) (ledger.Outcome, error)
	RegisterPlanVersionFunc func(ctx context.Context, tx *gorm.DB, in ledger.PlanVersionInput) (ledger.PlanVersionResult, error)
	RegisterSubmissionFunc  func(ctx context.Context, tx *gorm.DB, in ledger.SubmissionInput) (ledger.SubmissionResult, error)
	RepointSubmissionFunc   func(ctx context.Context, tx *gorm.DB, in ledger.RepointInput) (ledger.Outcome, error)
	RecordSizeFunc          func(ctx context.Context, tx *gorm.DB, in ledger.SizeInput) (ledger.Outcome, error)
	RecordDecisionFunc      func(ctx context.Context, tx *gorm.DB, in ledger.DecisionInput) (ledger.DecisionResult, error)
	RaisePendingFunc        func(ctx context.Context, tx *gorm.DB, in ledger.PendingInput) (ledger.PendingResult, error)
	NotePendingFunc         func(ctx context.Context, tx *gorm.DB, in ledger.PendingNoteInput) (ledger.Outcome, error)
	AnswerPendingFunc       func(ctx context.Context, tx *gorm.DB, in ledger.PendingAnswerInput) (ledger.Outcome, error)
	WithdrawPendingFunc     func(ctx context.Context, tx *gorm.DB, in ledger.PendingWithdrawInput) (ledger.Outcome, error)
	CorrectFunc             func(ctx context.Context, tx *gorm.DB, in ledger.CorrectionInput) (ledger.Outcome, error)
	DeleteEventFunc         func(ctx context.Context, tx *gorm.DB, in ledger.DeleteInput) (ledger.Outcome, error)

	ItemsFunc         func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.Item, error)
	ListItemsFunc     func(ctx context.Context, tx *gorm.DB, in ledger.ItemFilter) (ledger.ItemPage, error)
	PlansFunc         func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.ItemPlans, error)
	StartableAtFunc   func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID]time.Time, error)
	TaskVerdictsFunc  func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.TaskVerdict, error)
	ConstraintsFunc   func(ctx context.Context, tx *gorm.DB, in ledger.ConstraintFilter) ([]ledger.Constraint, error)
	WaitersFunc       func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)
	HoldsFunc         func(ctx context.Context, tx *gorm.DB, in ledger.HoldFilter) ([]ledger.HoldRecord, error)
	HoldsNamingFunc   func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error)
	DecisionsFunc     func(ctx context.Context, tx *gorm.DB, in ledger.DecisionFilter) (ledger.DecisionPage, error)
	PendingsFunc      func(ctx context.Context, tx *gorm.DB, in ledger.PendingFilter) (ledger.PendingPage, error)
	EventsFunc        func(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.EventRecord, error)
	EventFunc         func(ctx context.Context, tx *gorm.DB, in ids.EventID) (ledger.EventRecord, error)
	CheckCycleFunc    func(ctx context.Context, tx *gorm.DB, in ledger.CycleProposal) (ledger.CycleResult, error)
	ChangesFunc       func(ctx context.Context, tx *gorm.DB, in ledger.ChangeQuery) (ledger.ChangePage, error)
	ChangeFunc        func(ctx context.Context, tx *gorm.DB, in int64) (ledger.Change, error)
	RecentChangesFunc func(ctx context.Context, tx *gorm.DB, in ledger.RecentQuery) ([]ledger.Change, error)
	LatestChangeFunc  func(ctx context.Context, tx *gorm.DB, in ids.ProjectID) (int64, error)

	// ChangeSeqFunc and WaitChangeFunc stand for the embedded changeseq.Waiter.
	ChangeSeqFunc  func() uint64
	WaitChangeFunc func(ctx context.Context, seen uint64) (uint64, error)

	mu    sync.Mutex
	calls []Call
}

var (
	_ ledger.Ledger        = (*Fake)(nil)
	_ ledger.SessionWriter = (*Fake)(nil)
)

// Calls returns the calls so far in order, one entry per call whatever it
// returned.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

func (f *Fake) record(method string, tx *gorm.DB, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, Call{Method: method, Tx: tx, Args: args})
}

func invoke[A, R any](f *Fake, ctx context.Context, method string, tx *gorm.DB, fn func(context.Context, *gorm.DB, A) (R, error), arg A) (R, error) {
	var zero R
	f.record(method, tx, arg)
	if _, ok := tenant.FromContext(ctx); !ok {
		return zero, fmt.Errorf("ledgertest: %s: %w", method, tenant.ErrNoTenantInContext)
	}
	if fn == nil {
		return zero, fmt.Errorf("%w: %s", ErrNotScripted, method)
	}
	return fn(ctx, tx, arg)
}

// ChangeSeq runs ChangeSeqFunc, or returns 0 when it is unset.
func (f *Fake) ChangeSeq() uint64 {
	f.record("ChangeSeq", nil)
	if f.ChangeSeqFunc == nil {
		return 0
	}
	return f.ChangeSeqFunc()
}

// WaitChange runs WaitChangeFunc, or blocks until ctx ends and returns
// ctx.Err() when it is unset.
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	f.record("WaitChange", nil, seen)
	if f.WaitChangeFunc == nil {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return f.WaitChangeFunc(ctx, seen)
}

// CreateItems runs CreateItemsFunc.
func (f *Fake) CreateItems(ctx context.Context, tx *gorm.DB, in ledger.CreateInput) (ledger.CreateResult, error) {
	return invoke(f, ctx, "CreateItems", tx, f.CreateItemsFunc, in)
}

// RecordEvent runs RecordEventFunc.
func (f *Fake) RecordEvent(ctx context.Context, tx *gorm.DB, in ledger.EventInput) (ledger.EventResult, error) {
	return invoke(f, ctx, "RecordEvent", tx, f.RecordEventFunc, in)
}

// ReportWorkItem runs ReportWorkItemFunc.
func (f *Fake) ReportWorkItem(ctx context.Context, tx *gorm.DB, in ledger.WorkItemInput) (ledger.EventResult, error) {
	return invoke(f, ctx, "ReportWorkItem", tx, f.ReportWorkItemFunc, in)
}

// UpdateItem runs UpdateItemFunc.
func (f *Fake) UpdateItem(ctx context.Context, tx *gorm.DB, in ledger.UpdateInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "UpdateItem", tx, f.UpdateItemFunc, in)
}

// StartWait runs StartWaitFunc.
func (f *Fake) StartWait(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "StartWait", tx, f.StartWaitFunc, in)
}

// CancelWait runs CancelWaitFunc.
func (f *Fake) CancelWait(ctx context.Context, tx *gorm.DB, in ledger.WaitInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "CancelWait", tx, f.CancelWaitFunc, in)
}

// PlaceHold runs PlaceHoldFunc.
func (f *Fake) PlaceHold(ctx context.Context, tx *gorm.DB, in ledger.HoldInput) (ledger.HoldResult, error) {
	return invoke(f, ctx, "PlaceHold", tx, f.PlaceHoldFunc, in)
}

// UpdateHold runs UpdateHoldFunc.
func (f *Fake) UpdateHold(ctx context.Context, tx *gorm.DB, in ledger.HoldUpdateInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "UpdateHold", tx, f.UpdateHoldFunc, in)
}

// ReleaseHold runs ReleaseHoldFunc.
func (f *Fake) ReleaseHold(ctx context.Context, tx *gorm.DB, in ledger.HoldReleaseInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "ReleaseHold", tx, f.ReleaseHoldFunc, in)
}

// RegisterPlanVersion runs RegisterPlanVersionFunc.
func (f *Fake) RegisterPlanVersion(ctx context.Context, tx *gorm.DB, in ledger.PlanVersionInput) (ledger.PlanVersionResult, error) {
	return invoke(f, ctx, "RegisterPlanVersion", tx, f.RegisterPlanVersionFunc, in)
}

// RegisterSubmission runs RegisterSubmissionFunc.
func (f *Fake) RegisterSubmission(ctx context.Context, tx *gorm.DB, in ledger.SubmissionInput) (ledger.SubmissionResult, error) {
	return invoke(f, ctx, "RegisterSubmission", tx, f.RegisterSubmissionFunc, in)
}

// RepointSubmission runs RepointSubmissionFunc.
func (f *Fake) RepointSubmission(ctx context.Context, tx *gorm.DB, in ledger.RepointInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "RepointSubmission", tx, f.RepointSubmissionFunc, in)
}

// RecordSize runs RecordSizeFunc.
func (f *Fake) RecordSize(ctx context.Context, tx *gorm.DB, in ledger.SizeInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "RecordSize", tx, f.RecordSizeFunc, in)
}

// RecordDecision runs RecordDecisionFunc.
func (f *Fake) RecordDecision(ctx context.Context, tx *gorm.DB, in ledger.DecisionInput) (ledger.DecisionResult, error) {
	return invoke(f, ctx, "RecordDecision", tx, f.RecordDecisionFunc, in)
}

// RaisePending runs RaisePendingFunc.
func (f *Fake) RaisePending(ctx context.Context, tx *gorm.DB, in ledger.PendingInput) (ledger.PendingResult, error) {
	return invoke(f, ctx, "RaisePending", tx, f.RaisePendingFunc, in)
}

// NotePending runs NotePendingFunc.
func (f *Fake) NotePending(ctx context.Context, tx *gorm.DB, in ledger.PendingNoteInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "NotePending", tx, f.NotePendingFunc, in)
}

// AnswerPending runs AnswerPendingFunc.
func (f *Fake) AnswerPending(ctx context.Context, tx *gorm.DB, in ledger.PendingAnswerInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "AnswerPending", tx, f.AnswerPendingFunc, in)
}

// WithdrawPending runs WithdrawPendingFunc.
func (f *Fake) WithdrawPending(ctx context.Context, tx *gorm.DB, in ledger.PendingWithdrawInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "WithdrawPending", tx, f.WithdrawPendingFunc, in)
}

// Correct runs CorrectFunc.
func (f *Fake) Correct(ctx context.Context, tx *gorm.DB, in ledger.CorrectionInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "Correct", tx, f.CorrectFunc, in)
}

// DeleteEvent runs DeleteEventFunc.
func (f *Fake) DeleteEvent(ctx context.Context, tx *gorm.DB, in ledger.DeleteInput) (ledger.Outcome, error) {
	return invoke(f, ctx, "DeleteEvent", tx, f.DeleteEventFunc, in)
}

// Items runs ItemsFunc.
func (f *Fake) Items(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
	return invoke(f, ctx, "Items", tx, f.ItemsFunc, in)
}

// ListItems runs ListItemsFunc.
func (f *Fake) ListItems(ctx context.Context, tx *gorm.DB, in ledger.ItemFilter) (ledger.ItemPage, error) {
	return invoke(f, ctx, "ListItems", tx, f.ListItemsFunc, in)
}

// Plans runs PlansFunc.
func (f *Fake) Plans(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.ItemPlans, error) {
	return invoke(f, ctx, "Plans", tx, f.PlansFunc, in)
}

// StartableAt runs StartableAtFunc.
func (f *Fake) StartableAt(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID]time.Time, error) {
	return invoke(f, ctx, "StartableAt", tx, f.StartableAtFunc, in)
}

// TaskVerdicts runs TaskVerdictsFunc.
func (f *Fake) TaskVerdicts(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.TaskVerdict, error) {
	return invoke(f, ctx, "TaskVerdicts", tx, f.TaskVerdictsFunc, in)
}

// Constraints runs ConstraintsFunc.
func (f *Fake) Constraints(ctx context.Context, tx *gorm.DB, in ledger.ConstraintFilter) ([]ledger.Constraint, error) {
	return invoke(f, ctx, "Constraints", tx, f.ConstraintsFunc, in)
}

// Waiters runs WaitersFunc.
func (f *Fake) Waiters(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	return invoke(f, ctx, "Waiters", tx, f.WaitersFunc, in)
}

// Holds runs HoldsFunc.
func (f *Fake) Holds(ctx context.Context, tx *gorm.DB, in ledger.HoldFilter) ([]ledger.HoldRecord, error) {
	return invoke(f, ctx, "Holds", tx, f.HoldsFunc, in)
}

// HoldsNaming runs HoldsNamingFunc.
func (f *Fake) HoldsNaming(ctx context.Context, tx *gorm.DB, in []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
	return invoke(f, ctx, "HoldsNaming", tx, f.HoldsNamingFunc, in)
}

// Decisions runs DecisionsFunc.
func (f *Fake) Decisions(ctx context.Context, tx *gorm.DB, in ledger.DecisionFilter) (ledger.DecisionPage, error) {
	return invoke(f, ctx, "Decisions", tx, f.DecisionsFunc, in)
}

// Pendings runs PendingsFunc.
func (f *Fake) Pendings(ctx context.Context, tx *gorm.DB, in ledger.PendingFilter) (ledger.PendingPage, error) {
	return invoke(f, ctx, "Pendings", tx, f.PendingsFunc, in)
}

// Events runs EventsFunc.
func (f *Fake) Events(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.EventRecord, error) {
	return invoke(f, ctx, "Events", tx, f.EventsFunc, in)
}

// Event runs EventFunc.
func (f *Fake) Event(ctx context.Context, tx *gorm.DB, in ids.EventID) (ledger.EventRecord, error) {
	return invoke(f, ctx, "Event", tx, f.EventFunc, in)
}

// CheckCycle runs CheckCycleFunc.
func (f *Fake) CheckCycle(ctx context.Context, tx *gorm.DB, in ledger.CycleProposal) (ledger.CycleResult, error) {
	return invoke(f, ctx, "CheckCycle", tx, f.CheckCycleFunc, in)
}

// Changes runs ChangesFunc.
func (f *Fake) Changes(ctx context.Context, tx *gorm.DB, in ledger.ChangeQuery) (ledger.ChangePage, error) {
	return invoke(f, ctx, "Changes", tx, f.ChangesFunc, in)
}

// Change runs ChangeFunc.
func (f *Fake) Change(ctx context.Context, tx *gorm.DB, in int64) (ledger.Change, error) {
	return invoke(f, ctx, "Change", tx, f.ChangeFunc, in)
}

// RecentChanges runs RecentChangesFunc.
func (f *Fake) RecentChanges(ctx context.Context, tx *gorm.DB, in ledger.RecentQuery) ([]ledger.Change, error) {
	return invoke(f, ctx, "RecentChanges", tx, f.RecentChangesFunc, in)
}

// LatestChange runs LatestChangeFunc.
func (f *Fake) LatestChange(ctx context.Context, tx *gorm.DB, in ids.ProjectID) (int64, error) {
	return invoke(f, ctx, "LatestChange", tx, f.LatestChangeFunc, in)
}
