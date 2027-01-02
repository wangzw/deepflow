package store

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ Repository = (*Store)(nil)

// Repository is what the processing line, the executor and flow's public
// interface use of the store. *Store implements it; the store's test double is
// a *Store on storetest.Open, with storefake.Failing for injected failures.
type Repository interface {
	Demand
	Processing
	ActionRecords
	Queues
	UnitSide
	TaskSide

	// Transact opens the write transaction in which every write of the
	// interfaces above runs.
	Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
	changeseq.Waiter
}

// Demand covers the requirements, grants, directives, reports, policies, pauses and dispatch stops (IF-0088-3).
type Demand interface {
	Requirements(ctx context.Context, tx *gorm.DB, f RequirementFilter) ([]Requirement, error)
	Grants(ctx context.Context, tx *gorm.DB, f GrantFilter) ([]Grant, error)
	Directives(ctx context.Context, tx *gorm.DB, f DirectiveFilter) ([]Directive, error)
	Reports(ctx context.Context, tx *gorm.DB, f ReportFilter) ([]Report, error)
	Policies(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]Policy, error)
	Pauses(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]Pause, error)
	DispatchStops(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]DispatchStop, error)
	AddRequirement(ctx context.Context, tx *gorm.DB, r Requirement) (Requirement, bool, error)
	WithdrawRequirement(ctx context.Context, tx *gorm.DB, id ids.RequirementID, at time.Time, control ids.IdempotencyKey) (Requirement, error)
	AddGrant(ctx context.Context, tx *gorm.DB, g Grant) (Grant, bool, error)
	RevokeGrant(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time, control ids.IdempotencyKey) (Grant, error)
	AddDirective(ctx context.Context, tx *gorm.DB, d Directive) (Directive, bool, error)
	DeleteDirective(ctx context.Context, tx *gorm.DB, project ids.ProjectID, id string, at time.Time, control ids.IdempotencyKey) (Directive, error)
	PutReport(ctx context.Context, tx *gorm.DB, r Report) error
	PutPolicy(ctx context.Context, tx *gorm.DB, p Policy) error
	StartPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time, control ids.IdempotencyKey) (Pause, error)
	EndPause(ctx context.Context, tx *gorm.DB, project ids.ProjectID, at time.Time, control ids.IdempotencyKey) (Pause, error)
	StartDispatchStop(ctx context.Context, tx *gorm.DB, d DispatchStop) (DispatchStop, error)
	PutDispatchStop(ctx context.Context, tx *gorm.DB, d DispatchStop) error
}

// Processing covers positions, inputs, stalls, control results and the log of
// control records (IF-0088-4, IF-0106-2).
type Processing interface {
	Positions(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]Position, error)
	Inputs(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]Input, error)
	Input(ctx context.Context, tx *gorm.DB, project ids.ProjectID, seq int64) (Input, error)
	Stalls(ctx context.Context, tx *gorm.DB, f StallFilter) ([]Stall, error)
	ControlResult(ctx context.Context, tx *gorm.DB, id ids.IdempotencyKey) (ControlResult, error)
	ControlResultsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]ControlResult, int64, error)
	ControlResults(ctx context.Context, tx *gorm.DB, f ControlResultFilter) ([]ControlResult, error)
	ControlPosition(ctx context.Context, tx *gorm.DB) (int64, error)
	SetPosition(ctx context.Context, tx *gorm.DB, p Position) error
	AddInput(ctx context.Context, tx *gorm.DB, in Input) (Input, bool, error)
	AddStall(ctx context.Context, tx *gorm.DB, st Stall) (Stall, bool, error)
	ClearStall(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string, at time.Time) (bool, error)
	AddControlResult(ctx context.Context, tx *gorm.DB, c ControlResult) (ControlResult, bool, error)
	PutControlResult(ctx context.Context, tx *gorm.DB, c ControlResult) (ControlResult, error)
	PruneControlResults(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error)
	AddControlRecord(ctx context.Context, tx *gorm.DB, r ControlRecord) (ControlRecord, error)
	ControlRecordsAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]ControlRecord, int64, error)
	ControlRecordTail(ctx context.Context, tx *gorm.DB) (int64, error)
	LastControlRecord(ctx context.Context, tx *gorm.DB, control ids.IdempotencyKey) (ControlRecord, bool, error)
}

// ActionRecords covers actions, the sequences of advancing actions, the run
// records and timers (IF-0088-5).
type ActionRecords interface {
	Action(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) (Action, error)
	Actions(ctx context.Context, tx *gorm.DB, f ActionFilter) ([]Action, error)
	ActionSequences(ctx context.Context, tx *gorm.DB, f SequenceFilter) ([]ActionSequence, error)
	RunRecords(ctx context.Context, tx *gorm.DB, f RunRecordFilter) ([]RunRecord, error)
	Timers(ctx context.Context, tx *gorm.DB, f TimerFilter) ([]Timer, error)
	NextTimer(ctx context.Context, tx *gorm.DB) (Timer, bool, error)
	AddAction(ctx context.Context, tx *gorm.DB, a Action) (Action, bool, error)
	PutAction(ctx context.Context, tx *gorm.DB, a Action) (Action, error)
	PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error)
	BumpActionSequence(ctx context.Context, tx *gorm.DB, project ids.ProjectID, o Object) (int, error)
	PutRunRecord(ctx context.Context, tx *gorm.DB, r RunRecord) error
	PutTimer(ctx context.Context, tx *gorm.DB, t Timer) error
	DeleteTimer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string) (bool, error)
}

// Queues covers queue items and deliveries (IF-0088-6).
type Queues interface {
	QueueItems(ctx context.Context, tx *gorm.DB, f QueueFilter) ([]QueueItem, error)
	Deliveries(ctx context.Context, tx *gorm.DB, f DeliveryFilter) ([]Delivery, error)
	RepliesAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]Delivery, int64, error)
	ReplyPosition(ctx context.Context, tx *gorm.DB) (int64, error)
	AddQueueItem(ctx context.Context, tx *gorm.DB, q QueueItem) (QueueItem, error)
	PutQueueItem(ctx context.Context, tx *gorm.DB, q QueueItem) error
	PutDelivery(ctx context.Context, tx *gorm.DB, d Delivery) (Delivery, error)
}

// UnitSide covers plan batches, dispatcher entries and runs, branch faults
// and the records kept per unit (IF-0088-7).
type UnitSide interface {
	PlanBatches(ctx context.Context, tx *gorm.DB, f BatchFilter) ([]PlanBatch, error)
	DispatchEntries(ctx context.Context, tx *gorm.DB, f DispatchFilter) ([]DispatchEntry, error)
	DispatcherRuns(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]DispatcherRun, error)
	BranchFaults(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]BranchFault, error)
	TrainUnits(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]TrainUnit, error)
	TrainReports(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]TrainReport, error)
	Worktrees(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]Worktree, error)
	UnitRecords(ctx context.Context, tx *gorm.DB, f UnitFilter) ([]UnitRecord, error)
	HoldMarks(ctx context.Context, tx *gorm.DB, f HoldMarkFilter) ([]HoldMark, error)
	UrgentUnits(ctx context.Context, tx *gorm.DB, f UrgentFilter) ([]UrgentUnit, error)
	AddPlanBatch(ctx context.Context, tx *gorm.DB, b PlanBatch) (PlanBatch, error)
	PutPlanBatch(ctx context.Context, tx *gorm.DB, b PlanBatch) error
	AddDispatchEntry(ctx context.Context, tx *gorm.DB, e DispatchEntry) (DispatchEntry, error)
	PutDispatchEntry(ctx context.Context, tx *gorm.DB, e DispatchEntry) error
	PutDispatcherRun(ctx context.Context, tx *gorm.DB, r DispatcherRun) error
	PutBranchFault(ctx context.Context, tx *gorm.DB, f BranchFault) error
	PutTrainUnit(ctx context.Context, tx *gorm.DB, u TrainUnit) error
	PutTrainReport(ctx context.Context, tx *gorm.DB, r TrainReport) error
	PutWorktree(ctx context.Context, tx *gorm.DB, w Worktree) error
	PutUnitRecord(ctx context.Context, tx *gorm.DB, r UnitRecord) error
	PutHoldMark(ctx context.Context, tx *gorm.DB, m HoldMark) error
	DeleteUnitRecords(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) error
	DeleteHoldMark(ctx context.Context, tx *gorm.DB, project ids.ProjectID, hold string) error
	DeleteBranchFault(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) error
}

// TaskSide covers the engine's record of each unfinished task.
type TaskSide interface {
	TaskRecords(ctx context.Context, tx *gorm.DB, f TaskFilter) ([]TaskRecord, error)
	PutTaskRecord(ctx context.Context, tx *gorm.DB, r TaskRecord) error
	DeleteTaskRecord(ctx context.Context, tx *gorm.DB, project ids.ProjectID, task ids.ItemID) error
}
