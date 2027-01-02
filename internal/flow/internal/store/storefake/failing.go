// Package storefake holds the failure injector for tests of the packages that
// use flow's store. The store's test double is the real store on
// storetest.Open; Failing makes chosen calls of it fail.
package storefake

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

var _ store.Repository = (*Failing)(nil)

// Failing is a store.Repository that delegates every call to another and
// returns a chosen error from chosen methods. It is safe for concurrent use.
type Failing struct {
	next store.Repository

	mu    sync.Mutex
	rules map[string]*rule
	calls map[string]int
}

// rule is one method's injected failure: left is how many more calls fail, or
// negative for every call.
type rule struct {
	err  error
	left int
}

// NewFailing returns a Failing that delegates to next.
func NewFailing(next store.Repository) *Failing {
	return &Failing{next: next, rules: map[string]*rule{}, calls: map[string]int{}}
}

// Fail makes the next times calls of method return err without reaching the
// delegate; times 0 means every call from now on. A later Fail of the same
// method replaces the earlier one, and a nil err removes it. method is the Go
// name of a method of store.Repository that returns an error; Fail panics on
// any other name.
func (w *Failing) Fail(method string, err error, times int) {
	m, ok := reflect.TypeFor[store.Repository]().MethodByName(method)
	if !ok {
		panic(fmt.Sprintf("storefake: %q is not a method of store.Repository", method))
	}
	if out := m.Type; out.NumOut() == 0 || out.Out(out.NumOut()-1) != reflect.TypeFor[error]() {
		panic(fmt.Sprintf("storefake: %q returns no error to inject", method))
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err == nil {
		delete(w.rules, method)
		return
	}
	left := times
	if times <= 0 {
		left = -1
	}
	w.rules[method] = &rule{err: err, left: left}
}

// Calls returns how many times method has been called, failed calls included.
func (w *Failing) Calls(method string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls[method]
}

// hit counts a call of method and returns the error it must fail with, if any.
func (w *Failing) hit(method string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls[method]++
	r := w.rules[method]
	if r == nil {
		return nil
	}
	if r.left > 0 {
		r.left--
		if r.left == 0 {
			delete(w.rules, method)
		}
	}
	return r.err
}

// ChangeSeq delegates; it returns no error, so it cannot be made to fail.
func (w *Failing) ChangeSeq() uint64 {
	_ = w.hit("ChangeSeq")
	return w.next.ChangeSeq()
}

// WaitChange delegates unless WaitChange was made to fail.
func (w *Failing) WaitChange(ctx context.Context, seen uint64) (seq uint64, err error) {
	if err = w.hit("WaitChange"); err != nil {
		return
	}
	return w.next.WaitChange(ctx, seen)
}

func (w *Failing) Requirements(ctx context.Context, tx *gorm.DB, f store.RequirementFilter) (r0 []store.Requirement, err error) {
	if err = w.hit("Requirements"); err != nil {
		return
	}
	return w.next.Requirements(ctx, tx, f)
}

func (w *Failing) Grants(ctx context.Context, tx *gorm.DB, f store.GrantFilter) (r0 []store.Grant, err error) {
	if err = w.hit("Grants"); err != nil {
		return
	}
	return w.next.Grants(ctx, tx, f)
}

func (w *Failing) Directives(ctx context.Context, tx *gorm.DB, f store.DirectiveFilter) (r0 []store.Directive, err error) {
	if err = w.hit("Directives"); err != nil {
		return
	}
	return w.next.Directives(ctx, tx, f)
}

func (w *Failing) Reports(ctx context.Context, tx *gorm.DB, f store.ReportFilter) (r0 []store.Report, err error) {
	if err = w.hit("Reports"); err != nil {
		return
	}
	return w.next.Reports(ctx, tx, f)
}

func (w *Failing) Policies(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) (r0 []store.Policy, err error) {
	if err = w.hit("Policies"); err != nil {
		return
	}
	return w.next.Policies(ctx, tx, projects)
}

func (w *Failing) Pauses(ctx context.Context, tx *gorm.DB, f store.PeriodFilter) (r0 []store.Pause, err error) {
	if err = w.hit("Pauses"); err != nil {
		return
	}
	return w.next.Pauses(ctx, tx, f)
}

func (w *Failing) DispatchStops(ctx context.Context, tx *gorm.DB, f store.PeriodFilter) (r0 []store.DispatchStop, err error) {
	if err = w.hit("DispatchStops"); err != nil {
		return
	}
	return w.next.DispatchStops(ctx, tx, f)
}

func (w *Failing) AddRequirement(ctx context.Context, tx *gorm.DB, r store.Requirement) (r0 store.Requirement, r1 bool, err error) {
	if err = w.hit("AddRequirement"); err != nil {
		return
	}
	return w.next.AddRequirement(ctx, tx, r)
}

func (w *Failing) WithdrawRequirement(ctx context.Context, tx *gorm.DB, id ids.RequirementID, at time.Time, control ids.IdempotencyKey) (r0 store.Requirement, err error) {
	if err = w.hit("WithdrawRequirement"); err != nil {
		return
	}
	return w.next.WithdrawRequirement(ctx, tx, id, at, control)
}

func (w *Failing) AddGrant(ctx context.Context, tx *gorm.DB, g store.Grant) (r0 store.Grant, r1 bool, err error) {
	if err = w.hit("AddGrant"); err != nil {
		return
	}
	return w.next.AddGrant(ctx, tx, g)
}

func (w *Failing) RevokeGrant(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time, control ids.IdempotencyKey) (r0 store.Grant, err error) {
	if err = w.hit("RevokeGrant"); err != nil {
		return
	}
	return w.next.RevokeGrant(ctx, tx, project, id, at, control)
}

func (w *Failing) AddDirective(ctx context.Context, tx *gorm.DB, d store.Directive) (r0 store.Directive, r1 bool, err error) {
	if err = w.hit("AddDirective"); err != nil {
		return
	}
	return w.next.AddDirective(ctx, tx, d)
}

func (w *Failing) DeleteDirective(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time, control ids.IdempotencyKey) (r0 store.Directive, err error) {
	if err = w.hit("DeleteDirective"); err != nil {
		return
	}
	return w.next.DeleteDirective(ctx, tx, project, id, at, control)
}

func (w *Failing) PutReport(ctx context.Context, tx *gorm.DB, r store.Report) (err error) {
	if err = w.hit("PutReport"); err != nil {
		return
	}
	return w.next.PutReport(ctx, tx, r)
}

func (w *Failing) PutPolicy(ctx context.Context, tx *gorm.DB, p store.Policy) (err error) {
	if err = w.hit("PutPolicy"); err != nil {
		return
	}
	return w.next.PutPolicy(ctx, tx, p)
}

func (w *Failing) StartPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time, control ids.IdempotencyKey) (r0 store.Pause, err error) {
	if err = w.hit("StartPause"); err != nil {
		return
	}
	return w.next.StartPause(ctx, tx, project, at, control)
}

func (w *Failing) EndPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time, control ids.IdempotencyKey) (r0 store.Pause, err error) {
	if err = w.hit("EndPause"); err != nil {
		return
	}
	return w.next.EndPause(ctx, tx, project, at, control)
}

func (w *Failing) StartDispatchStop(ctx context.Context, tx *gorm.DB, d store.DispatchStop) (r0 store.DispatchStop, err error) {
	if err = w.hit("StartDispatchStop"); err != nil {
		return
	}
	return w.next.StartDispatchStop(ctx, tx, d)
}

func (w *Failing) PutDispatchStop(ctx context.Context, tx *gorm.DB, d store.DispatchStop) (err error) {
	if err = w.hit("PutDispatchStop"); err != nil {
		return
	}
	return w.next.PutDispatchStop(ctx, tx, d)
}

func (w *Failing) Positions(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) (r0 []store.Position, err error) {
	if err = w.hit("Positions"); err != nil {
		return
	}
	return w.next.Positions(ctx, tx, projects)
}

func (w *Failing) Inputs(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) (r0 []store.Input, err error) {
	if err = w.hit("Inputs"); err != nil {
		return
	}
	return w.next.Inputs(ctx, tx, project, after, limit)
}

func (w *Failing) Input(ctx context.Context, tx *gorm.DB, project ids.ProjectID, seq int64) (r0 store.Input, err error) {
	if err = w.hit("Input"); err != nil {
		return
	}
	return w.next.Input(ctx, tx, project, seq)
}

func (w *Failing) Stalls(ctx context.Context, tx *gorm.DB, f store.StallFilter) (r0 []store.Stall, err error) {
	if err = w.hit("Stalls"); err != nil {
		return
	}
	return w.next.Stalls(ctx, tx, f)
}

func (w *Failing) ControlResult(ctx context.Context, tx *gorm.DB, id ids.IdempotencyKey) (r0 store.ControlResult, err error) {
	if err = w.hit("ControlResult"); err != nil {
		return
	}
	return w.next.ControlResult(ctx, tx, id)
}

func (w *Failing) ControlResultsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) (r0 []store.ControlResult, r1 int64, err error) {
	if err = w.hit("ControlResultsAfter"); err != nil {
		return
	}
	return w.next.ControlResultsAfter(ctx, tx, after, limit)
}

func (w *Failing) ControlPosition(ctx context.Context, tx *gorm.DB) (r0 int64, err error) {
	if err = w.hit("ControlPosition"); err != nil {
		return
	}
	return w.next.ControlPosition(ctx, tx)
}

func (w *Failing) SetPosition(ctx context.Context, tx *gorm.DB, p store.Position) (err error) {
	if err = w.hit("SetPosition"); err != nil {
		return
	}
	return w.next.SetPosition(ctx, tx, p)
}

func (w *Failing) AddInput(ctx context.Context, tx *gorm.DB, in store.Input) (r0 store.Input, r1 bool, err error) {
	if err = w.hit("AddInput"); err != nil {
		return
	}
	return w.next.AddInput(ctx, tx, in)
}

func (w *Failing) AddStall(ctx context.Context, tx *gorm.DB, st store.Stall) (r0 store.Stall, r1 bool, err error) {
	if err = w.hit("AddStall"); err != nil {
		return
	}
	return w.next.AddStall(ctx, tx, st)
}

func (w *Failing) ClearStall(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string, at time.Time) (r0 bool, err error) {
	if err = w.hit("ClearStall"); err != nil {
		return
	}
	return w.next.ClearStall(ctx, tx, project, key, at)
}

func (w *Failing) ControlResults(ctx context.Context, tx *gorm.DB, f store.ControlResultFilter) (r0 []store.ControlResult, err error) {
	if err = w.hit("ControlResults"); err != nil {
		return
	}
	return w.next.ControlResults(ctx, tx, f)
}

func (w *Failing) AddControlResult(ctx context.Context, tx *gorm.DB, c store.ControlResult) (r0 store.ControlResult, r1 bool, err error) {
	if err = w.hit("AddControlResult"); err != nil {
		return
	}
	return w.next.AddControlResult(ctx, tx, c)
}

func (w *Failing) PutControlResult(ctx context.Context, tx *gorm.DB, c store.ControlResult) (r0 store.ControlResult, err error) {
	if err = w.hit("PutControlResult"); err != nil {
		return
	}
	return w.next.PutControlResult(ctx, tx, c)
}

func (w *Failing) PruneControlResults(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (r0 int, err error) {
	if err = w.hit("PruneControlResults"); err != nil {
		return
	}
	return w.next.PruneControlResults(ctx, tx, project, before)
}

func (w *Failing) AddControlRecord(ctx context.Context, tx *gorm.DB, r store.ControlRecord) (r0 store.ControlRecord, err error) {
	if err = w.hit("AddControlRecord"); err != nil {
		return
	}
	return w.next.AddControlRecord(ctx, tx, r)
}

func (w *Failing) ControlRecordsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) (r0 []store.ControlRecord, r1 int64, err error) {
	if err = w.hit("ControlRecordsAfter"); err != nil {
		return
	}
	return w.next.ControlRecordsAfter(ctx, tx, after, limit)
}

func (w *Failing) ControlRecordTail(ctx context.Context, tx *gorm.DB) (r0 int64, err error) {
	if err = w.hit("ControlRecordTail"); err != nil {
		return
	}
	return w.next.ControlRecordTail(ctx, tx)
}

func (w *Failing) LastControlRecord(ctx context.Context, tx *gorm.DB, control ids.IdempotencyKey) (r0 store.ControlRecord, r1 bool, err error) {
	if err = w.hit("LastControlRecord"); err != nil {
		return
	}
	return w.next.LastControlRecord(ctx, tx, control)
}

func (w *Failing) Action(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) (r0 store.Action, err error) {
	if err = w.hit("Action"); err != nil {
		return
	}
	return w.next.Action(ctx, tx, key)
}

func (w *Failing) Actions(ctx context.Context, tx *gorm.DB, f store.ActionFilter) (r0 []store.Action, err error) {
	if err = w.hit("Actions"); err != nil {
		return
	}
	return w.next.Actions(ctx, tx, f)
}

func (w *Failing) ActionSequences(ctx context.Context, tx *gorm.DB, f store.SequenceFilter) (r0 []store.ActionSequence, err error) {
	if err = w.hit("ActionSequences"); err != nil {
		return
	}
	return w.next.ActionSequences(ctx, tx, f)
}

func (w *Failing) RunRecords(ctx context.Context, tx *gorm.DB, f store.RunRecordFilter) (r0 []store.RunRecord, err error) {
	if err = w.hit("RunRecords"); err != nil {
		return
	}
	return w.next.RunRecords(ctx, tx, f)
}

func (w *Failing) Timers(ctx context.Context, tx *gorm.DB, f store.TimerFilter) (r0 []store.Timer, err error) {
	if err = w.hit("Timers"); err != nil {
		return
	}
	return w.next.Timers(ctx, tx, f)
}

func (w *Failing) NextTimer(ctx context.Context, tx *gorm.DB) (r0 store.Timer, r1 bool, err error) {
	if err = w.hit("NextTimer"); err != nil {
		return
	}
	return w.next.NextTimer(ctx, tx)
}

func (w *Failing) AddAction(ctx context.Context, tx *gorm.DB, a store.Action) (r0 store.Action, r1 bool, err error) {
	if err = w.hit("AddAction"); err != nil {
		return
	}
	return w.next.AddAction(ctx, tx, a)
}

func (w *Failing) PutAction(ctx context.Context, tx *gorm.DB, a store.Action) (r0 store.Action, err error) {
	if err = w.hit("PutAction"); err != nil {
		return
	}
	return w.next.PutAction(ctx, tx, a)
}

func (w *Failing) PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (r0 int, err error) {
	if err = w.hit("PruneActions"); err != nil {
		return
	}
	return w.next.PruneActions(ctx, tx, project, before)
}

func (w *Failing) BumpActionSequence(ctx context.Context, tx *gorm.DB, project ids.ProjectID, o store.Object) (r0 int, err error) {
	if err = w.hit("BumpActionSequence"); err != nil {
		return
	}
	return w.next.BumpActionSequence(ctx, tx, project, o)
}

func (w *Failing) PutRunRecord(ctx context.Context, tx *gorm.DB, r store.RunRecord) (err error) {
	if err = w.hit("PutRunRecord"); err != nil {
		return
	}
	return w.next.PutRunRecord(ctx, tx, r)
}

func (w *Failing) PutTimer(ctx context.Context, tx *gorm.DB, t store.Timer) (err error) {
	if err = w.hit("PutTimer"); err != nil {
		return
	}
	return w.next.PutTimer(ctx, tx, t)
}

func (w *Failing) DeleteTimer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string) (r0 bool, err error) {
	if err = w.hit("DeleteTimer"); err != nil {
		return
	}
	return w.next.DeleteTimer(ctx, tx, project, key)
}

func (w *Failing) QueueItems(ctx context.Context, tx *gorm.DB, f store.QueueFilter) (r0 []store.QueueItem, err error) {
	if err = w.hit("QueueItems"); err != nil {
		return
	}
	return w.next.QueueItems(ctx, tx, f)
}

func (w *Failing) Deliveries(ctx context.Context, tx *gorm.DB, f store.DeliveryFilter) (r0 []store.Delivery, err error) {
	if err = w.hit("Deliveries"); err != nil {
		return
	}
	return w.next.Deliveries(ctx, tx, f)
}

func (w *Failing) RepliesAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) (r0 []store.Delivery, r1 int64, err error) {
	if err = w.hit("RepliesAfter"); err != nil {
		return
	}
	return w.next.RepliesAfter(ctx, tx, after, limit)
}

func (w *Failing) ReplyPosition(ctx context.Context, tx *gorm.DB) (r0 int64, err error) {
	if err = w.hit("ReplyPosition"); err != nil {
		return
	}
	return w.next.ReplyPosition(ctx, tx)
}

func (w *Failing) AddQueueItem(ctx context.Context, tx *gorm.DB, q store.QueueItem) (r0 store.QueueItem, err error) {
	if err = w.hit("AddQueueItem"); err != nil {
		return
	}
	return w.next.AddQueueItem(ctx, tx, q)
}

func (w *Failing) PutQueueItem(ctx context.Context, tx *gorm.DB, q store.QueueItem) (err error) {
	if err = w.hit("PutQueueItem"); err != nil {
		return
	}
	return w.next.PutQueueItem(ctx, tx, q)
}

func (w *Failing) PutDelivery(ctx context.Context, tx *gorm.DB, d store.Delivery) (r0 store.Delivery, err error) {
	if err = w.hit("PutDelivery"); err != nil {
		return
	}
	return w.next.PutDelivery(ctx, tx, d)
}

func (w *Failing) PlanBatches(ctx context.Context, tx *gorm.DB, f store.BatchFilter) (r0 []store.PlanBatch, err error) {
	if err = w.hit("PlanBatches"); err != nil {
		return
	}
	return w.next.PlanBatches(ctx, tx, f)
}

func (w *Failing) DispatchEntries(ctx context.Context, tx *gorm.DB, f store.DispatchFilter) (r0 []store.DispatchEntry, err error) {
	if err = w.hit("DispatchEntries"); err != nil {
		return
	}
	return w.next.DispatchEntries(ctx, tx, f)
}

func (w *Failing) DispatcherRuns(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) (r0 []store.DispatcherRun, err error) {
	if err = w.hit("DispatcherRuns"); err != nil {
		return
	}
	return w.next.DispatcherRuns(ctx, tx, projects)
}

func (w *Failing) BranchFaults(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) (r0 []store.BranchFault, err error) {
	if err = w.hit("BranchFaults"); err != nil {
		return
	}
	return w.next.BranchFaults(ctx, tx, projects)
}

func (w *Failing) TrainUnits(ctx context.Context, tx *gorm.DB, f store.UnitFilter) (r0 []store.TrainUnit, err error) {
	if err = w.hit("TrainUnits"); err != nil {
		return
	}
	return w.next.TrainUnits(ctx, tx, f)
}

func (w *Failing) TrainReports(ctx context.Context, tx *gorm.DB, f store.UnitFilter) (r0 []store.TrainReport, err error) {
	if err = w.hit("TrainReports"); err != nil {
		return
	}
	return w.next.TrainReports(ctx, tx, f)
}

func (w *Failing) Worktrees(ctx context.Context, tx *gorm.DB, f store.UnitFilter) (r0 []store.Worktree, err error) {
	if err = w.hit("Worktrees"); err != nil {
		return
	}
	return w.next.Worktrees(ctx, tx, f)
}

func (w *Failing) UnitRecords(ctx context.Context, tx *gorm.DB, f store.UnitFilter) (r0 []store.UnitRecord, err error) {
	if err = w.hit("UnitRecords"); err != nil {
		return
	}
	return w.next.UnitRecords(ctx, tx, f)
}

func (w *Failing) HoldMarks(ctx context.Context, tx *gorm.DB, f store.HoldMarkFilter) (r0 []store.HoldMark, err error) {
	if err = w.hit("HoldMarks"); err != nil {
		return
	}
	return w.next.HoldMarks(ctx, tx, f)
}

func (w *Failing) AddPlanBatch(ctx context.Context, tx *gorm.DB, b store.PlanBatch) (r0 store.PlanBatch, err error) {
	if err = w.hit("AddPlanBatch"); err != nil {
		return
	}
	return w.next.AddPlanBatch(ctx, tx, b)
}

func (w *Failing) PutPlanBatch(ctx context.Context, tx *gorm.DB, b store.PlanBatch) (err error) {
	if err = w.hit("PutPlanBatch"); err != nil {
		return
	}
	return w.next.PutPlanBatch(ctx, tx, b)
}

func (w *Failing) AddDispatchEntry(ctx context.Context, tx *gorm.DB, e store.DispatchEntry) (r0 store.DispatchEntry, err error) {
	if err = w.hit("AddDispatchEntry"); err != nil {
		return
	}
	return w.next.AddDispatchEntry(ctx, tx, e)
}

func (w *Failing) PutDispatchEntry(ctx context.Context, tx *gorm.DB, e store.DispatchEntry) (err error) {
	if err = w.hit("PutDispatchEntry"); err != nil {
		return
	}
	return w.next.PutDispatchEntry(ctx, tx, e)
}

func (w *Failing) PutDispatcherRun(ctx context.Context, tx *gorm.DB, r store.DispatcherRun) (err error) {
	if err = w.hit("PutDispatcherRun"); err != nil {
		return
	}
	return w.next.PutDispatcherRun(ctx, tx, r)
}

func (w *Failing) PutBranchFault(ctx context.Context, tx *gorm.DB, f store.BranchFault) (err error) {
	if err = w.hit("PutBranchFault"); err != nil {
		return
	}
	return w.next.PutBranchFault(ctx, tx, f)
}

func (w *Failing) PutTrainUnit(ctx context.Context, tx *gorm.DB, u store.TrainUnit) (err error) {
	if err = w.hit("PutTrainUnit"); err != nil {
		return
	}
	return w.next.PutTrainUnit(ctx, tx, u)
}

func (w *Failing) PutTrainReport(ctx context.Context, tx *gorm.DB, r store.TrainReport) (err error) {
	if err = w.hit("PutTrainReport"); err != nil {
		return
	}
	return w.next.PutTrainReport(ctx, tx, r)
}

func (w *Failing) PutWorktree(ctx context.Context, tx *gorm.DB, wt store.Worktree) (err error) {
	if err = w.hit("PutWorktree"); err != nil {
		return
	}
	return w.next.PutWorktree(ctx, tx, wt)
}

func (w *Failing) PutUnitRecord(ctx context.Context, tx *gorm.DB, r store.UnitRecord) (err error) {
	if err = w.hit("PutUnitRecord"); err != nil {
		return
	}
	return w.next.PutUnitRecord(ctx, tx, r)
}

func (w *Failing) PutHoldMark(ctx context.Context, tx *gorm.DB, m store.HoldMark) (err error) {
	if err = w.hit("PutHoldMark"); err != nil {
		return
	}
	return w.next.PutHoldMark(ctx, tx, m)
}

func (w *Failing) DeleteUnitRecords(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (err error) {
	if err = w.hit("DeleteUnitRecords"); err != nil {
		return
	}
	return w.next.DeleteUnitRecords(ctx, tx, project, unit)
}

func (w *Failing) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) (err error) {
	if err = w.hit("Transact"); err != nil {
		return
	}
	return w.next.Transact(ctx, fn)
}

func (w *Failing) TaskRecords(ctx context.Context, tx *gorm.DB, f store.TaskFilter) (r0 []store.TaskRecord, err error) {
	if err = w.hit("TaskRecords"); err != nil {
		return
	}
	return w.next.TaskRecords(ctx, tx, f)
}

func (w *Failing) PutTaskRecord(ctx context.Context, tx *gorm.DB, r store.TaskRecord) (err error) {
	if err = w.hit("PutTaskRecord"); err != nil {
		return
	}
	return w.next.PutTaskRecord(ctx, tx, r)
}

func (w *Failing) DeleteTaskRecord(ctx context.Context, tx *gorm.DB, project ids.ProjectID, task ids.ItemID) (err error) {
	if err = w.hit("DeleteTaskRecord"); err != nil {
		return
	}
	return w.next.DeleteTaskRecord(ctx, tx, project, task)
}

func (w *Failing) UrgentUnits(ctx context.Context, tx *gorm.DB, f store.UrgentFilter) (r0 []store.UrgentUnit, err error) {
	if err = w.hit("UrgentUnits"); err != nil {
		return
	}
	return w.next.UrgentUnits(ctx, tx, f)
}

func (w *Failing) DeleteHoldMark(ctx context.Context, tx *gorm.DB, project ids.ProjectID, hold string) (err error) {
	if err = w.hit("DeleteHoldMark"); err != nil {
		return
	}
	return w.next.DeleteHoldMark(ctx, tx, project, hold)
}

func (w *Failing) DeleteBranchFault(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (err error) {
	if err = w.hit("DeleteBranchFault"); err != nil {
		return
	}
	return w.next.DeleteBranchFault(ctx, tx, project, branch)
}
